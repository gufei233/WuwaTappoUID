"""python -m unittest discover -s tests 仅需 pydantic、aiohttp，不启动 GS 或联网。"""

import asyncio
import sys
import tempfile
import time
import unittest
from pathlib import Path
from types import ModuleType, SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch


def load_modules():
    # 不导入插件入口，避免注册服务、访问 GS 配置或生产库。
    package = ModuleType("isolated_wt")
    package.__path__ = [str(Path(__file__).resolve().parents[1] / "WuwaTappoUID" / "utils")]
    modules = {
        "isolated_wt": package,
        "gsuid_core.sv": SimpleNamespace(get_plugin_available_prefix=lambda _: "wt"),
        "gsuid_core.logger": SimpleNamespace(logger=Mock()),
        "gsuid_core.models": SimpleNamespace(Event=SimpleNamespace),
        "isolated_wt.database": SimpleNamespace(
            ChestTask=SimpleNamespace,
            Notice=SimpleNamespace,
            RecoverySchedule=SimpleNamespace,
            Store=Mock(),
            new_id=Mock(),
        ),
    }
    with patch.dict(sys.modules, modules):
        from isolated_wt import api, devices, nightly, schema

        return api, devices, nightly, schema


api, devices, nightly, schema = load_modules()


class DeviceTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        root = tempfile.TemporaryDirectory()
        self.addCleanup(root.cleanup)
        self.root = Path(root.name)
        self.api = api.WuwaAPI(self.root)
        self.api.fetch = AsyncMock(side_effect=AssertionError("禁止联网"))
        self.device = await self.api.device.for_account("123456")
        self.active = SimpleNamespace(cuid="123456", is_domestic=1, active_device_id=self.device)
        self.deadline = int(time.time()) + 3600
        self.response = dict(
            device_id=self.device,
            active_device_id=self.device,
            is_active=1,
            token="test",
            expire_time=self.deadline * 1000,
        )
        self.api.me = AsyncMock(side_effect=[schema.ApiError(12002), self.active])
        self.api.request = AsyncMock(return_value=self.response)

    async def recover(self):
        return await devices.recover_device(self.api, "test", "123456", 1)

    async def test_login_identity(self):
        login = schema.SdkLogin(cuid="123456", sdk_openid="test", username="test", token="test")
        await self.api.exchange_sdk_token(login, None, None)
        kwargs = self.api.request.await_args.kwargs
        self.assertFalse(kwargs["retry"])
        self.assertEqual(kwargs["payload"]["device_id"], self.device)
        self.assertEqual(len(self.device), 32)
        self.assertEqual(await devices.DeviceIdentity(self.root).for_account(login.cuid), self.device)
        self.assertNotEqual(await self.api.device.for_account("654321"), self.device)

    async def test_sleep(self):
        self.assertFalse(schema.ApiError(12002, http_status=403).is_auth)
        self.assertEqual(await self.recover(), (self.active, self.deadline, True))
        self.api.request.assert_awaited_once_with(devices.DEVICES + "/activate", payload={}, token="test", retry=False)
        self.assertEqual(self.api.me.await_count, 2)

    async def test_healthy(self):
        self.api.me.side_effect = [self.active]
        self.assertEqual(await self.recover(), (self.active, 0, False))
        self.api.request.assert_not_awaited()

    async def test_legacy(self):
        old = SimpleNamespace(cuid="123456", is_domestic=1, active_device_id="legacy")
        self.api.me.side_effect = [old, self.active]
        await self.recover()
        self.api.request.assert_awaited_once_with(
            devices.DEVICES + "/update",
            payload={"device_id": self.device, "device_name": devices.DEVICE_NAME},
            token="test",
            retry=False,
        )

    async def test_concurrent_activation(self):
        self.api.request.side_effect = [schema.ApiError(12004), {"active_device_id": self.device}]
        self.assertEqual(await self.recover(), (self.active, 0, True))
        self.api.request.assert_awaited_with(devices.DEVICES, "GET", token="test")

    async def test_reject_invalid_activation(self):
        for field, value in (("token", "other"), ("active_device_id", "other"), ("expire_time", 1), ("is_active", 0)):
            with self.subTest(field=field):
                self.api.me.side_effect = [schema.ApiError(12002)]
                self.api.request.return_value = dict(self.response, **{field: value})
                with self.assertRaises(schema.DataError):
                    await self.recover()

    async def test_no_retry_or_removal(self):
        for error in (schema.ApiError(12001), schema.NetworkError("offline")):
            self.api.me.side_effect = [schema.ApiError(12002)]
            self.api.request = AsyncMock(side_effect=error)
            with self.assertRaises(type(error)):
                await self.recover()
            self.api.request.assert_awaited_once_with(
                devices.DEVICES + "/activate", payload={}, token="test", retry=False
            )


class ScheduleTests(unittest.IsolatedAsyncioTestCase):
    def test_eligibility(self):
        task = SimpleNamespace(remaining=lambda: 60, paused_at=None, status="paused")
        for reason in ("auth", "device", "manual", "clicks", "failure", "route"):
            task.pause_reason = reason
            self.assertEqual(nightly.eligible(task), reason in ("auth", "device"))
        task.status, task.pause_reason = "active", ""
        self.assertTrue(nightly.eligible(task))
        task.remaining = lambda: 0
        self.assertFalse(nightly.eligible(task))
        self.assertEqual(nightly.HOURS["00"], 0)
        self.assertEqual(nightly.HOURS["关闭"], -1)
        self.assertNotIn("24", nightly.HOURS)

    async def test_daily_lock_and_link(self):
        tick = nightly.datetime(2027, 1, 1, tzinfo=nightly.ZONE)
        rule = SimpleNamespace(hour=0, last_day="")
        task = SimpleNamespace(
            remaining=lambda: 60,
            paused_at=None,
            status="paused",
            pause_reason="device",
            run_id="run",
            owner_id="owner",
            account_id="original",
            subscription_id=1,
        )
        sub = SimpleNamespace(
            bot_id="bot", user_id="user", bot_self_id="", user_type="direct", group_id="", WS_BOT_ID="ws"
        )
        binding = SimpleNamespace(id="owner", platform="bot", user_id="user", account_id="selected")
        account = SimpleNamespace(token_state="ready", can_recover=lambda _: True)
        task.xw_login_notice = ""
        store = SimpleNamespace(
            task=AsyncMock(return_value=task),
            subscription=AsyncMock(return_value=sub),
            recovery_rule=AsyncMock(return_value=rule),
            binding=AsyncMock(return_value=binding),
            account_owners=AsyncMock(return_value=[]),
            account=AsyncMock(return_value=account),
            save=AsyncMock(),
        )
        user_lock, account_lock = asyncio.Lock(), asyncio.Lock()
        service = SimpleNamespace(
            user_lock=lambda _: user_lock,
            account_lock=lambda _: account_lock,
            closing=False,
            database_ready=True,
            _recover_locked=AsyncMock(return_value=""),
            wake_notices=Mock(),
        )
        identity = SimpleNamespace(identity=lambda *_: "owner")
        with patch.dict(sys.modules, {"isolated_wt.service": identity}), patch.object(nightly, "Store", store):
            await nightly.check_task(service, task, tick)
            service._recover_locked.assert_not_awaited()
            store.account_owners.return_value = ["owner"]
            await asyncio.gather(*(nightly.check_task(service, task, tick) for _ in range(2)))
        service._recover_locked.assert_awaited_once()
        self.assertEqual(binding.account_id, "selected")
        self.assertEqual(rule.last_day, "2027-01-01")
