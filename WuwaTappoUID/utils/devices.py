"""仅对插件登录的设备执行授权激活，外部会话只做验证。"""

import asyncio
import hashlib
import re
import sys
import time
from contextvars import ContextVar
from pathlib import Path
from typing import TYPE_CHECKING
from uuid import uuid4

from .schema import CN_SERVER_ID, ApiError, DataError, UserInfo, token_expiry

if TYPE_CHECKING:
    from .api import WuwaAPI

DEVICES = "/api/frontend/user/devices"
DEVICE_NAME = "WuwaTappoUID"
PLATFORM = {"win32": "windows", "darwin": "macos"}.get(sys.platform, sys.platform)
EXTERNAL = "无法确认插件设备归属，请通过 wt登录 绑定独立设备。"
activation_note: ContextVar[str] = ContextVar("wt_activation_note", default="")
ACTIVATED = "已激活机器人设备，其他设备可能已休眠。切回电脑后，自动开箱可能暂停。"
INVALID = "无法确认当前设备已激活，已保留登录态，请检查桌宠的登录设备。"


def _installation_id(root: Path) -> str:
    path = root / "device-id.txt"
    try:
        root.mkdir(parents=True, exist_ok=True)
        try:
            with path.open("x", encoding="ascii") as stream:
                stream.write(uuid4().hex)
        except FileExistsError:
            pass
        value = path.read_text(encoding="ascii").strip()
    except (OSError, UnicodeError):
        raise DataError("无法读写桌宠设备标识，请检查资源目录。") from None
    if not re.fullmatch("[0-9a-f]{32}", value):
        raise DataError("桌宠设备标识损坏，请检查资源目录的 device-id.txt。")
    return value


class DeviceIdentity:
    def __init__(self, root: Path):
        self.root = root
        self._seed = ""
        self._lock = asyncio.Lock()

    async def for_account(self, key: str) -> str:
        async with self._lock:
            if not self._seed:
                self._seed = await asyncio.to_thread(_installation_id, self.root)
        # 保留 PR 已登记的单用户设备。新记录的键包含用户、区服和 CUID。
        if key.count(":") == 1:
            key = key.split(":", 1)[1]
        return hashlib.sha256(f"{self._seed}:{key}".encode()).hexdigest()[:32]


async def _activate(api: "WuwaAPI", token: str, expected: str) -> tuple[str, float]:
    """激活请求不可重发。12004 表示并发激活，必须复查当前设备。"""
    api.invalidate(token)
    try:
        data = await api.request(DEVICES + "/activate", payload={}, token=token, retry=False)
    except ApiError as error:
        if error.code != 12004:
            raise
        data = await api.request(DEVICES, "GET", token=token)
        if not isinstance(data, dict) or data.get("active_device_id") != expected:
            raise DataError(INVALID) from None
        return expected, 0

    if not isinstance(data, dict) or data.get("token") != token or data.get("is_active") != 1:
        raise DataError(INVALID)
    current = data.get("device_id")
    expiry = data.get("expire_time")
    if (
        not isinstance(current, str)
        or current not in (expected, "legacy")
        or current != data.get("active_device_id")
        or isinstance(expiry, bool)
        or not isinstance(expiry, (int, float, str))
    ):
        raise DataError(INVALID)
    deadline = token_expiry(expiry)
    if deadline <= time.time():
        raise DataError(INVALID)
    return current, deadline


async def recover_device(
    api: "WuwaAPI",
    token: str,
    cuid: str,
    domestic: int,
    *,
    device_key: str = "",
    device_id: str | None = None,
    allow_activate: bool = True,
    login_inactive: bool = False,
) -> tuple[UserInfo, float, bool]:
    """只重读资料，不重放触发休眠的开箱、合成或点击请求。"""
    activated = False
    deadline = 0.0
    try:
        info = await api.me(token, fresh=True)
    except ApiError as error:
        if not error.is_device_sleep or not allow_activate:
            # 让调用方保留休眠信号，按凭据来源决定是否迁移。
            raise
        info = None
    if info is not None:
        if str(info.cuid) != cuid or info.is_domestic not in (None, domestic):
            raise DataError("账号或区服不一致，未切换设备。")
        if not allow_activate:
            return info, deadline, False

    expected = device_id or await api.device.for_account(device_key or cuid)
    if info is not None:
        current_id = getattr(info, "device_id", None)
        if current_id and current_id not in (expected, "legacy"):
            raise DataError(INVALID)
        if info.active_device_id == expected or (not info.active_device_id and not login_inactive):
            return info, deadline, activated

    current = "legacy"
    if info is None or info.active_device_id != "legacy":
        current, deadline = await _activate(api, token, expected)
        activated = True
    if current == "legacy":
        api.invalidate(token)
        updated = await api.request(
            DEVICES + "/update", payload={"device_id": expected, "device_name": DEVICE_NAME}, token=token, retry=False
        )
        if not isinstance(updated, dict) or updated.get("device_id") != expected:
            raise DataError(INVALID)
    info = await api.me(token, fresh=True)
    if str(info.cuid) != cuid or info.is_domestic not in (None, domestic) or info.active_device_id != expected:
        raise DataError(INVALID)
    return info, deadline, activated


async def verify_login(
    api: "WuwaAPI", token: str, cuid: str, expected: str, device_id: str, *, allow_activate: bool, inactive: bool
) -> tuple[UserInfo, float, bool, str]:
    """网页登录与免验证码重登共用国服账号和设备核验。"""
    info, deadline, activated = await recover_device(
        api, token, cuid, 1, device_id=expected, allow_activate=allow_activate, login_inactive=inactive
    )
    if str(info.server_id) not in ("0", CN_SERVER_ID):
        raise DataError("登录结果的区服不一致，未替换原会话。")
    if allow_activate and expected in (info.active_device_id, info.device_id):
        device_id = expected
    return info, deadline, activated, device_id
