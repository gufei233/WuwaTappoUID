"""多设备登录。只在用户恢复或授权的定时恢复中切换活跃设备。"""

import asyncio
import hashlib
import re
import sys
import time
from pathlib import Path
from typing import TYPE_CHECKING
from uuid import uuid4

from .command_text import command_hint
from .schema import ApiError, DataError, UserInfo, WuwaError, token_expiry

if TYPE_CHECKING:
    from .api import WuwaAPI

DEVICES = "/api/frontend/user/devices"
DEVICE_NAME = "WuwaTappoUID"
PLATFORM = {"win32": "windows", "darwin": "macos"}.get(sys.platform, sys.platform)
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
    api: "WuwaAPI", token: str, cuid: str, domestic: int, *, device_key: str = ""
) -> tuple[UserInfo, float, bool]:
    """只重读资料，不重放触发休眠的开箱、合成或点击请求。"""
    activated = False
    deadline = 0.0
    try:
        info = await api.me(token, fresh=True)
    except ApiError as error:
        if error.code != 12002:
            raise
        info = None
    if info is not None and not info.active_device_id:
        return info, deadline, activated

    expected = await api.device.for_account(device_key or cuid)
    if info is not None:
        if str(info.cuid) != cuid or info.is_domestic not in (None, domestic):
            raise DataError("账号或区服不一致，未切换设备。")
        if info.active_device_id == expected:
            return info, deadline, activated
        if info.active_device_id != "legacy":
            # 外部手动绑定的 token 可能属于别的客户端，不能把它改名为机器人。
            devices = await api.request(DEVICES, "GET", token=token)
            if not isinstance(devices, dict) or devices.get("device_id") != expected:
                raise WuwaError(command_hint("当前登录未登记为本插件设备，请重新发送 wt登录 或更新绑定。"))

    current = "legacy"
    if info is None or info.active_device_id != "legacy":
        current, deadline = await _activate(api, token, expected)
        activated = True
    if current == "legacy":
        api.invalidate(token)
        await api.request(
            DEVICES + "/update", payload={"device_id": expected, "device_name": DEVICE_NAME}, token=token, retry=False
        )
    info = await api.me(token, fresh=True)
    if info.active_device_id and info.active_device_id != expected:
        raise DataError(INVALID)
    return info, deadline, activated
