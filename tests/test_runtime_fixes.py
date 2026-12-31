"""验证失效通知降级、70003 刷新单调性、启动恢复排期与批量归档清理。"""

import asyncio
import json
import sys
import tempfile
import time
import unittest
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from functools import wraps
from pathlib import Path
from types import ModuleType, SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlmodel import SQLModel, select


def _noop_decorator(fn):
    return fn


def _load_isolated_modules():
    pkg = ModuleType("isolated_wt_fixes")
    pkg.__path__ = [str(Path(__file__).resolve().parents[1] / "WuwaTappoUID" / "utils")]

    session_factory: dict[str, async_sessionmaker[AsyncSession]] = {}

    def with_session(fn):
        @wraps(fn)
        async def wrapper(cls, *args, **kwargs):
            async with session_factory["maker"]() as session:
                result = await fn(cls, session, *args, **kwargs)
                await session.commit()
                return result

        return wrapper

    def with_read_session(fn):
        @wraps(fn)
        async def wrapper(cls, *args, **kwargs):
            async with session_factory["maker"]() as session:
                return await fn(cls, session, *args, **kwargs)

        return wrapper

    class DummyEvent(SimpleNamespace):
        pass

    mock_logger = Mock()
    mock_gss = SimpleNamespace(active_bot={"ws1": SimpleNamespace(bot_id="onebot")})
    mock_scheduler = Mock()

    class _DummyError(Exception):
        pass

    class _DummySegment:
        @staticmethod
        def text(val):
            return SimpleNamespace(type="text", data=val)

        @staticmethod
        def image(val):
            return SimpleNamespace(type="image", data=val)

        @staticmethod
        def node(val):
            return SimpleNamespace(type="node", data=val)

        @staticmethod
        def at(val):
            return SimpleNamespace(type="at", data=val)

    modules = {
        "isolated_wt_fixes": pkg,
        "gsuid_core": ModuleType("gsuid_core"),
        "gsuid_core.aps": SimpleNamespace(scheduler=mock_scheduler),
        "gsuid_core.gss": SimpleNamespace(gss=mock_gss),
        "gsuid_core.logger": SimpleNamespace(logger=mock_logger),
        "gsuid_core.models": SimpleNamespace(Event=DummyEvent, Message=SimpleNamespace),
        "gsuid_core.segment": SimpleNamespace(MessageSegment=_DummySegment),
        "gsuid_core.subscribe": SimpleNamespace(gs_subscribe=Mock()),
        "gsuid_core.sv": SimpleNamespace(get_plugin_available_prefix=lambda _: "wt"),
        "gsuid_core.utils": ModuleType("gsuid_core.utils"),
        "gsuid_core.utils.database": ModuleType("gsuid_core.utils.database"),
        "gsuid_core.utils.database.base_models": SimpleNamespace(
            DatabaseWriteTimeout=_DummyError,
            with_session=with_session,
            with_read_session=with_read_session,
        ),
        "gsuid_core.utils.database.models": SimpleNamespace(CoreUser=SimpleNamespace, Subscribe=SimpleNamespace),
        "gsuid_core.utils.database.startup": SimpleNamespace(exec_list=[]),
        "gsuid_core.utils.database.write_gate": SimpleNamespace(WriteGateTimeout=_DummyError),
        "gsuid_core.utils.plugins_config": ModuleType("gsuid_core.utils.plugins_config"),
        "gsuid_core.utils.plugins_config.gs_config": SimpleNamespace(StringConfig=Mock()),
        "gsuid_core.utils.plugins_config.models": SimpleNamespace(
            GsBoolConfig=Mock(), GsIntConfig=Mock(), GsStrConfig=Mock()
        ),
        "isolated_wt_fixes.cards": SimpleNamespace(Cards=Mock(), ResultContext=SimpleNamespace),
        "isolated_wt_fixes.failures": SimpleNamespace(Failures=Mock()),
        "isolated_wt_fixes.lifecycle": SimpleNamespace(tracked_method=_noop_decorator),
        "isolated_wt_fixes.render_common": SimpleNamespace(Progress=SimpleNamespace),
        "isolated_wt_fixes.resources": SimpleNamespace(Resources=Mock()),
        "isolated_wt_fixes.settings": SimpleNamespace(
            bot_name=lambda: "test",
            chest_task_hours=lambda: 24,
            max_click_increment=lambda: 1_000_000,
            record_retention_days=lambda: 7,
            retry_limit=lambda: 3,
            settings=Mock(),
        ),
    }
    with patch.dict(sys.modules, modules):
        from isolated_wt_fixes import api, database, history, notifications, schema, service, statistics

        return SimpleNamespace(
            api=api,
            database=database,
            history=history,
            notifications=notifications,
            schema=schema,
            service=service,
            statistics=statistics,
            logger=mock_logger,
            gss=mock_gss,
            session_factory=session_factory,
        )


MOD = _load_isolated_modules()


def _make_info(**overrides):
    base = {
        "id": 1,
        "cuid": "123456",
        "player_id": "10001",
        "server_id": "1",
        "total_click_count": 5000,
        "total_click_consume": 2000,
        "left_treasure_chest": 1_800_000_000_000,
        "right_treasure_chest": 1_800_000_000_000,
    }
    base.update(overrides)
    return MOD.schema.UserInfo(**base)


class ApiAndMergeTests(unittest.IsolatedAsyncioTestCase):
    async def test_70003_is_expected_and_logs_debug(self):
        self.assertIn(70003, MOD.api.EXPECTED_API_CODES)
        root = tempfile.TemporaryDirectory()
        self.addCleanup(root.cleanup)
        client = MOD.api.WuwaAPI(Path(root.name))
        client.fetch = AsyncMock(
            side_effect=MOD.schema.ApiError(70003, http_status=200, path="/api/frontend/chests/open")
        )
        MOD.logger.reset_mock()
        with self.assertRaises(MOD.schema.ApiError):
            await client.request("/api/frontend/chests/open", payload={}, token="tok", retry=False)
        MOD.logger.debug.assert_called()
        MOD.logger.warning.assert_not_called()

    def test_merge_monotonic_trust_clicks(self):
        local = _make_info(
            total_click_count=10_000,
            total_click_consume=4_000,
            left_treasure_chest=2_000_000_000_000,
            right_treasure_chest=2_000_000_010_000,
        )
        # 服务端 60 秒旧缓存返回更小的消耗与冷却，以及权威的点击数（更低或更高）。
        stale_lower = _make_info(
            total_click_count=9_500,
            total_click_consume=3_000,
            left_treasure_chest=0,
            right_treasure_chest=1_900_000_000_000,
        )
        normal = stale_lower.merge_saved(local.model_dump_json())
        self.assertEqual(normal.total_click_count, 10_000)
        self.assertEqual(normal.total_click_consume, 4_000)
        self.assertEqual(normal.left_treasure_chest, 2_000_000_000_000)
        self.assertEqual(normal.right_treasure_chest, 2_000_000_010_000)

        trusted = stale_lower.merge_saved(local.model_dump_json(), trust_clicks=True)
        self.assertEqual(trusted.total_click_count, 9_500)
        self.assertEqual(trusted.total_click_consume, 4_000)
        self.assertEqual(trusted.left_treasure_chest, 2_000_000_000_000)
        self.assertEqual(trusted.right_treasure_chest, 2_000_000_010_000)

        pc_higher = _make_info(total_click_count=12_345, total_click_consume=3_000, left_treasure_chest=0)
        trusted_up = pc_higher.merge_saved(local.model_dump_json(), trust_clicks=True)
        self.assertEqual(trusted_up.total_click_count, 12_345)
        self.assertEqual(trusted_up.total_click_consume, 4_000)
        self.assertEqual(trusted_up.left_treasure_chest, 2_000_000_000_000)


class NoticeDegradeTests(unittest.IsolatedAsyncioTestCase):
    def _make_service(self):
        lock = asyncio.Lock()
        failures = SimpleNamespace(
            cooldown_ready=Mock(return_value=True),
            network_ready=Mock(return_value=True),
            allows=Mock(return_value=True),
            blocked=Mock(return_value=False),
            success=AsyncMock(),
            reset=AsyncMock(),
            fail=AsyncMock(),
        )
        return SimpleNamespace(
            closing=False,
            database_ready=True,
            failures=failures,
            _pending_submitted_notices=set(),
            _notice_sends={},
            _notice_timeouts={},
            _notice_again=False,
            account_lock=lambda _: lock,
            read_bag=AsyncMock(),
            _send_notice_group=AsyncMock(return_value=True),
            release_notice_image=Mock(),
        )

    async def test_expired_and_recovering_degrade_unchecked_results(self):
        for state in ("expired", "recovering"):
            with self.subTest(token_state=state):
                service = self._make_service()
                notice = SimpleNamespace(
                    id="n1",
                    subscription_id=1,
                    account_id="acc1",
                    record_ids='["r1"]',
                    new_checked=False,
                    task_run_id="",
                    task_expires_at=None,
                )
                sub = SimpleNamespace(
                    id=1,
                    bot_id="onebot",
                    user_id="u1",
                    bot_self_id="b1",
                    user_type="group",
                    group_id="g1",
                    WS_BOT_ID="ws1",
                )
                account = SimpleNamespace(id="acc1", token_state=state)
                store = SimpleNamespace(
                    notices=AsyncMock(return_value=[notice]),
                    subscription=AsyncMock(return_value=sub),
                    account=AsyncMock(return_value=account),
                )
                with patch.object(MOD.notifications, "Store", store):
                    await MOD.notifications._flush_account_notices(service, "acc1")
                service.read_bag.assert_not_awaited()
                service._send_notice_group.assert_awaited_once()
                kwargs = service._send_notice_group.await_args.kwargs
                self.assertTrue(kwargs["bag_degraded"])
                service.failures.reset.assert_awaited_with("notice-bag:acc1")

    async def test_expired_checked_notice_not_marked_degraded(self):
        service = self._make_service()
        notice = SimpleNamespace(
            id="n2",
            subscription_id=1,
            account_id="acc1",
            record_ids='["r1"]',
            new_checked=True,
            task_run_id="",
            task_expires_at=None,
        )
        sub = SimpleNamespace(
            id=1, bot_id="onebot", user_id="u1", bot_self_id="b1", user_type="direct", group_id=None, WS_BOT_ID="ws1"
        )
        account = SimpleNamespace(id="acc1", token_state="expired")
        store = SimpleNamespace(
            notices=AsyncMock(return_value=[notice]),
            subscription=AsyncMock(return_value=sub),
            account=AsyncMock(return_value=account),
        )
        with patch.object(MOD.notifications, "Store", store):
            await MOD.notifications._flush_account_notices(service, "acc1")
        kwargs = service._send_notice_group.await_args.kwargs
        self.assertFalse(kwargs["bag_degraded"])

    async def test_auth_error_during_bag_read_defers_once(self):
        service = self._make_service()
        service.read_bag = AsyncMock(side_effect=MOD.schema.AuthenticationError("expired"))
        notice = SimpleNamespace(
            id="n3",
            subscription_id=1,
            account_id="acc1",
            record_ids='["r1"]',
            new_checked=False,
            task_run_id="",
            task_expires_at=None,
        )
        sub = SimpleNamespace(
            id=1, bot_id="onebot", user_id="u1", bot_self_id="b1", user_type="direct", group_id=None, WS_BOT_ID="ws1"
        )
        account = SimpleNamespace(id="acc1", token_state="ready")
        store = SimpleNamespace(
            notices=AsyncMock(return_value=[notice]),
            subscription=AsyncMock(return_value=sub),
            account=AsyncMock(return_value=account),
        )
        with patch.object(MOD.notifications, "Store", store):
            await MOD.notifications._flush_account_notices(service, "acc1")
        self.assertTrue(service._notice_again)
        service._send_notice_group.assert_not_awaited()


class RestoreAndExpireTests(unittest.IsolatedAsyncioTestCase):
    def _make_service(self, *, attempts=0, net_attempts=0, retry_after=0.0, net_retry_after=0.0):
        lock = asyncio.Lock()
        failures = SimpleNamespace(
            blocked=Mock(return_value=False),
            attempts=Mock(return_value=attempts),
            network_attempts=Mock(return_value=net_attempts),
            retry_after=Mock(return_value=retry_after),
            network_retry_after=Mock(return_value=net_retry_after),
        )
        svc = object.__new__(MOD.service.Service)
        svc.failures = failures
        svc._pending_opens = {}
        svc.api = SimpleNamespace(retire_token=Mock())
        svc.account_lock = lambda _: lock
        svc.schedule = Mock()
        svc.unschedule = Mock()
        svc.queue_results = AsyncMock()
        return svc

    async def test_restore_future_cooldown_skips_db_write(self):
        now = time.time()
        cd = now + 900
        info = _make_info(left_treasure_chest=int(cd * 1000), right_treasure_chest=int((cd + 5) * 1000))
        task = SimpleNamespace(
            account_id="acc1",
            status="active",
            pause_reason="",
            paused_at=None,
            timer_paused=False,
            expires_at=now + 7200,
            reminded=False,
            next_check=cd,
        )
        account = SimpleNamespace(id="acc1", token_state="ready", info=info.model_dump_json())
        store = SimpleNamespace(
            task=AsyncMock(return_value=task), account=AsyncMock(return_value=account), save=AsyncMock()
        )
        svc = self._make_service()
        with patch.object(MOD.service, "Store", store):
            await svc.restore_account("acc1", stagger=1.5)
        store.save.assert_not_awaited()
        svc.schedule.assert_called_once_with(task)
        self.assertAlmostEqual(task.next_check, cd, delta=0.5)

    async def test_restore_overdue_staggers_and_saves(self):
        now = time.time()
        old_cd = now - 600
        info = _make_info(left_treasure_chest=int(old_cd * 1000), right_treasure_chest=int(old_cd * 1000))
        task = SimpleNamespace(
            account_id="acc1",
            status="active",
            pause_reason="",
            paused_at=None,
            timer_paused=False,
            expires_at=now + 7200,
            reminded=False,
            next_check=old_cd,
        )
        account = SimpleNamespace(id="acc1", token_state="ready", info=info.model_dump_json())
        store = SimpleNamespace(
            task=AsyncMock(return_value=task), account=AsyncMock(return_value=account), save=AsyncMock()
        )
        svc = self._make_service()
        with patch.object(MOD.service, "Store", store):
            await svc.restore_account("acc1", stagger=2.5)
        store.save.assert_awaited_once_with(task)
        self.assertGreaterEqual(task.next_check, now + 2.0)
        self.assertLessEqual(task.next_check, now + 4.0)

    async def test_restore_hot_reload_respects_retry_backoff(self):
        now = time.time()
        backoff = now + 300
        info = _make_info(left_treasure_chest=int((now - 60) * 1000), right_treasure_chest=int((now - 60) * 1000))
        task = SimpleNamespace(
            account_id="acc1",
            status="active",
            pause_reason="",
            paused_at=None,
            timer_paused=False,
            expires_at=now + 7200,
            reminded=False,
            next_check=now - 60,
        )
        account = SimpleNamespace(id="acc1", token_state="ready", info=info.model_dump_json())
        store = SimpleNamespace(
            task=AsyncMock(return_value=task), account=AsyncMock(return_value=account), save=AsyncMock()
        )
        svc = self._make_service(net_attempts=2, net_retry_after=backoff)
        with patch.object(MOD.service, "Store", store):
            await svc.restore_account("acc1", stagger=0.5)
        store.save.assert_awaited_once_with(task)
        self.assertAlmostEqual(task.next_check, backoff, delta=1.0)

    async def test_restore_paused_unchanged_skips_save(self):
        now = time.time()
        exp = now + 3600
        task = SimpleNamespace(
            account_id="acc1",
            status="paused",
            pause_reason="auth",
            paused_at=None,
            timer_paused=False,
            expires_at=exp,
            reminded=False,
            next_check=exp,
        )
        account = SimpleNamespace(id="acc1", token_state="expired", info="")
        store = SimpleNamespace(
            task=AsyncMock(return_value=task), account=AsyncMock(return_value=account), save=AsyncMock()
        )
        svc = self._make_service()
        with patch.object(MOD.service, "Store", store):
            await svc.restore_account("acc1", stagger=1.0)
        store.save.assert_not_awaited()
        svc.schedule.assert_called_once_with(task)

    async def test_expire_account_without_task_saves_account_only(self):
        account = SimpleNamespace(id="acc1", token="tok", token_state="ready", device_sleeping=True)
        store = SimpleNamespace(task=AsyncMock(return_value=None), save=AsyncMock(), notices=AsyncMock())
        svc = self._make_service()
        with patch.object(MOD.service, "Store", store):
            await svc.expire_account(account)
        self.assertEqual(account.token_state, "expired")
        self.assertFalse(account.device_sleeping)
        store.notices.assert_not_awaited()
        store.save.assert_awaited_once_with(account)
        svc.api.retire_token.assert_called_once_with("tok")

    async def test_refresh_trust_clicks_keeps_local_consume_and_cooldown(self):
        local = _make_info(
            total_click_count=10_000,
            total_click_consume=4_000,
            left_treasure_chest=2_000_000_000_000,
            right_treasure_chest=2_000_000_010_000,
        )
        remote = _make_info(
            total_click_count=9_600,
            total_click_consume=3_000,
            left_treasure_chest=0,
            right_treasure_chest=1_900_000_000_000,
        )
        account = SimpleNamespace(
            id="acc1",
            cuid="123456",
            domestic=1,
            token="tok",
            token_state="ready",
            device_sleeping=False,
            info=local.model_dump_json(),
            verified_at=0.0,
        )
        store = SimpleNamespace(save=AsyncMock())
        svc = self._make_service()
        svc._reload_account = AsyncMock()
        svc.renew_token_if_needed = AsyncMock()
        svc.api = SimpleNamespace(me=AsyncMock(return_value=remote))
        with patch.object(MOD.service, "Store", store):
            merged = await svc.refresh(account, fresh=True, trust_clicks=True)
        self.assertEqual(merged.total_click_count, 9_600)
        self.assertEqual(merged.total_click_consume, 4_000)
        self.assertEqual(merged.left_treasure_chest, 2_000_000_000_000)
        self.assertEqual(merged.right_treasure_chest, 2_000_000_010_000)
        store.save.assert_awaited_once_with(account)


class HistoryArchiveBatchTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.engine = create_async_engine("sqlite+aiosqlite:///:memory:")
        tables = [
            MOD.database.ChestRecord.__table__,
            MOD.database.ChestSummary.__table__,
            MOD.database.Notice.__table__,
            MOD.database.SynthesisRecord.__table__,
        ]
        async with self.engine.begin() as conn:
            await conn.run_sync(lambda sync_conn: SQLModel.metadata.create_all(sync_conn, tables=tables))
        MOD.session_factory["maker"] = async_sessionmaker(self.engine, expire_on_commit=False)

    async def asyncTearDown(self):
        await self.engine.dispose()

    @asynccontextmanager
    async def _session(self):
        async with MOD.session_factory["maker"]() as session:
            yield session

    async def test_archive_batch_aggregates_and_quarantines(self):
        china = MOD.statistics.CHINA
        base_day = datetime(2026, 12, 20, 0, 0, 0, tzinfo=china)
        old_day = base_day - timedelta(days=40)
        cutoff = (base_day + timedelta(days=5)).timestamp()
        daily_cutoff = (base_day - timedelta(days=5)).timestamp()
        day_ts = int(base_day.timestamp())

        r_named = json.dumps({"asset_id": "101", "asset_name": "今汐", "rarity_type": "rare", "click_consume": 1000})
        r_unnamed = json.dumps({"asset_id": "101", "asset_name": None, "rarity_type": "rare", "click_consume": 1000})
        r_other_rarity = json.dumps(
            {"asset_id": "101", "asset_name": "今汐SP", "rarity_type": "epic", "click_consume": 1000}
        )

        async with self._session() as s:
            # 预先存在一条汇总（用于验证批量查询和合并）
            s.add(
                MOD.database.ChestSummary(
                    account_id="acc1",
                    day=0,
                    asset_id="101",
                    rarity="rare",
                    result=r_unnamed,
                    quantity=2,
                    clicks=2000,
                    first_at=(base_day + timedelta(hours=1)).timestamp(),
                )
            )
            s.add(
                MOD.database.Notice(
                    id="n_done", subscription_id=1, account_id="acc1", text="ok", delivery_state="submitted"
                )
            )
            s.add(
                MOD.database.Notice(
                    id="n_wait", subscription_id=1, account_id="acc1", text="wait", delivery_state="pending"
                )
            )
            s.add_all(
                [
                    # 1. 有名字 -> 覆盖已有无名 result，更新 day=0 和 day=day_ts
                    MOD.database.ChestRecord(
                        id="rec1",
                        account_id="acc1",
                        run_id="r",
                        subscription_id=1,
                        side="left",
                        created_at=(base_day + timedelta(minutes=10)).timestamp(),
                        state="success",
                        result=r_named,
                        notice_id="n_done",
                    ),
                    # 2. 同 key 无名 -> 不应冲掉 rec1 的有名字 result
                    MOD.database.ChestRecord(
                        id="rec2",
                        account_id="acc1",
                        run_id="r",
                        subscription_id=1,
                        side="right",
                        created_at=(base_day + timedelta(minutes=20)).timestamp(),
                        state="success",
                        result=r_unnamed,
                        notice_id="legacy",
                    ),
                    # 3. 同 asset_id 不同 rarity -> 必须分桶
                    MOD.database.ChestRecord(
                        id="rec3",
                        account_id="acc1",
                        run_id="r",
                        subscription_id=1,
                        side="left",
                        created_at=(base_day + timedelta(minutes=30)).timestamp(),
                        state="success",
                        result=r_other_rarity,
                        notice_id="filtered",
                    ),
                    # 4. 早于 daily_cutoff -> 只记入 day=0，不建按日汇总
                    MOD.database.ChestRecord(
                        id="rec4",
                        account_id="acc1",
                        run_id="r",
                        subscription_id=1,
                        side="left",
                        created_at=(old_day + timedelta(hours=2)).timestamp(),
                        state="success",
                        result=r_unnamed,
                        notice_id="legacy",
                    ),
                    # 5. 非 success -> 删除但不入汇总
                    MOD.database.ChestRecord(
                        id="rec5",
                        account_id="acc1",
                        run_id="r",
                        subscription_id=1,
                        side="left",
                        created_at=(base_day + timedelta(minutes=40)).timestamp(),
                        state="failed",
                        result="",
                        notice_id="",
                    ),
                    # 6. 损坏 JSON -> 隔离保留
                    MOD.database.ChestRecord(
                        id="rec_bad",
                        account_id="acc1",
                        run_id="r",
                        subscription_id=1,
                        side="left",
                        created_at=(base_day + timedelta(minutes=50)).timestamp(),
                        state="success",
                        result="{bad",
                        notice_id="legacy",
                    ),
                    # 7. pending 通知关联 -> 不应被归档
                    MOD.database.ChestRecord(
                        id="rec_pending",
                        account_id="acc1",
                        run_id="r",
                        subscription_id=1,
                        side="left",
                        created_at=(base_day + timedelta(minutes=55)).timestamp(),
                        state="success",
                        result=r_named,
                        notice_id="n_wait",
                    ),
                ]
            )
            await s.commit()

        res = await MOD.history.HistoryArchive.archive_batch(cutoff, daily_cutoff)
        self.assertEqual(res.processed, 6)
        self.assertEqual(res.archived, 5)
        self.assertEqual(res.quarantined, ("rec_bad",))

        async with self._session() as s:
            remaining_ids = [r.id for r in (await s.execute(select(MOD.database.ChestRecord))).scalars().all()]
            self.assertEqual(set(remaining_ids), {"rec_bad", "rec_pending"})
            bad = await s.get(MOD.database.ChestRecord, "rec_bad")
            assert bad is not None
            self.assertNotEqual(bad.archive_error, "")

            s_rare_0 = await s.get(MOD.database.ChestSummary, ("acc1", 0, "101", "rare"))
            assert s_rare_0 is not None
            self.assertEqual(s_rare_0.quantity, 5)  # 初始2 + rec1 + rec2 + rec4
            self.assertEqual(s_rare_0.clicks, 5000)
            self.assertEqual(s_rare_0.result, r_named)
            self.assertAlmostEqual(s_rare_0.first_at, (old_day + timedelta(hours=2)).timestamp())

            s_rare_day = await s.get(MOD.database.ChestSummary, ("acc1", day_ts, "101", "rare"))
            assert s_rare_day is not None
            self.assertEqual(s_rare_day.quantity, 2)
            self.assertEqual(s_rare_day.result, r_named)

            s_epic_day = await s.get(MOD.database.ChestSummary, ("acc1", day_ts, "101", "epic"))
            assert s_epic_day is not None
            self.assertEqual(s_epic_day.quantity, 1)

            s_old_day = await s.get(MOD.database.ChestSummary, ("acc1", int(old_day.timestamp()), "101", "rare"))
            self.assertIsNone(s_old_day)

    async def test_cleanup_batch_bulk_deletes_and_preserves_cumulative(self):
        cutoff = 10_000.0
        daily_cutoff = 5_000.0
        stale = 2_000.0
        async with self._session() as s:
            # 1. 超期隔离流水绑定已完成通知 -> 同一批删掉隔离流水后，该通知应立即满足 ~referenced 被一起清理
            s.add(
                MOD.database.ChestRecord(
                    id="q1",
                    account_id="acc1",
                    run_id="r",
                    subscription_id=1,
                    side="left",
                    created_at=1_000.0,
                    state="success",
                    result="{bad",
                    notice_id="n1",
                    archive_error="bad",
                )
            )
            s.add(
                MOD.database.Notice(
                    id="n1",
                    subscription_id=1,
                    account_id="acc1",
                    text="old",
                    delivery_state="submitted",
                    finished_at=3_000.0,
                )
            )
            s.add(
                MOD.database.Notice(
                    id="n_keep",
                    subscription_id=1,
                    account_id="acc1",
                    text="new",
                    delivery_state="submitted",
                    finished_at=12_000.0,
                )
            )
            s.add_all(
                [
                    MOD.database.SynthesisRecord(
                        id="syn_old",
                        run_id="r",
                        account_id="acc1",
                        created_at=3_000.0,
                        mode="up",
                        material_ids="[]",
                        before_quantity=5,
                        state="success",
                    ),
                    MOD.database.SynthesisRecord(
                        id="syn_stale",
                        run_id="r",
                        account_id="acc1",
                        created_at=1_000.0,
                        mode="up",
                        material_ids="[]",
                        before_quantity=5,
                        state="uncertain",
                    ),
                    MOD.database.SynthesisRecord(
                        id="syn_keep",
                        run_id="r",
                        account_id="acc1",
                        created_at=3_000.0,
                        mode="up",
                        material_ids="[]",
                        before_quantity=5,
                        state="uncertain",
                    ),
                    MOD.database.ChestSummary(
                        account_id="acc1",
                        day=0,
                        asset_id="1",
                        rarity="common",
                        quantity=10,
                        clicks=10000,
                        first_at=100.0,
                    ),
                    MOD.database.ChestSummary(
                        account_id="acc1",
                        day=1_000,
                        asset_id="1",
                        rarity="common",
                        quantity=2,
                        clicks=2000,
                        first_at=1000.0,
                    ),
                    MOD.database.ChestSummary(
                        account_id="acc1",
                        day=6_000,
                        asset_id="1",
                        rarity="common",
                        quantity=3,
                        clicks=3000,
                        first_at=6000.0,
                    ),
                ]
            )
            await s.commit()

        removed = await MOD.history.HistoryArchive.cleanup_batch(cutoff, daily_cutoff, stale)
        self.assertEqual(removed, 5)  # q1 + n1 + syn_old + syn_stale + daily(day=1000)

        async with self._session() as s:
            self.assertEqual((await s.execute(select(MOD.database.ChestRecord))).scalars().all(), [])
            self.assertEqual([n.id for n in (await s.execute(select(MOD.database.Notice))).scalars().all()], ["n_keep"])
            self.assertEqual(
                [r.id for r in (await s.execute(select(MOD.database.SynthesisRecord))).scalars().all()], ["syn_keep"]
            )
            days = sorted(r.day for r in (await s.execute(select(MOD.database.ChestSummary))).scalars().all())
            self.assertEqual(days, [0, 6_000])
