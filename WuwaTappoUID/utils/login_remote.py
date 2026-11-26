"""插件主动轮询 ww-login；浏览器不需要访问 GsCore。"""

import re
import time

import aiohttp
from pydantic import BaseModel, Field, ValidationError

from .api import WuwaAPI
from .database import LoginSession
from .diagnostics import measure
from .schema import DataError, NetworkError, SdkLogin, WuwaError

_STATE_RE = re.compile(r"^[A-Za-z0-9_-]{16,128}$")


class RemoteData(BaseModel):
    state: str = Field(default="", repr=False)
    poll_token: str = Field(default="", repr=False)
    expires_at: int = 0
    submitted: bool = False
    login: SdkLogin | None = Field(default=None, repr=False)


class RemoteResponse(BaseModel):
    status: int
    msg: str
    data: RemoteData


async def request(api: WuwaAPI, base: str, path: str, payload: dict) -> RemoteData:
    with measure("login-http", label=path, debug=True):
        try:
            async with api.client().post(
                base + "/wuwatappouid/" + path,
                json=payload,
                timeout=aiohttp.ClientTimeout(total=12),
                allow_redirects=False,
            ) as response:
                if response.status in (301, 302, 303, 307, 308):
                    raise WuwaError("外置登录服务返回了重定向，请直接填写最终的 HTTP/HTTPS 地址。")
                if response.status >= 500 or response.status in (408, 429):
                    raise NetworkError(f"外置登录服务暂不可用（HTTP {response.status}）。")
                if response.status != 200:
                    raise WuwaError(f"外置登录服务拒绝请求（HTTP {response.status}），请检查服务版本和配置。")
                try:
                    result = RemoteResponse.model_validate_json(await response.text())
                except (ValidationError, UnicodeDecodeError, LookupError):
                    raise DataError("外置登录服务返回格式不正确，请确认部署了支持 WuwaTappoUID 的 ww-login。") from None
        except (aiohttp.ClientError, TimeoutError):
            raise NetworkError("无法连接外置登录服务，请检查服务地址和网络。") from None
        if result.status != 0:
            raise WuwaError(result.msg.strip()[:160] or "外置登录服务拒绝请求。")
        return result.data


async def create(api: WuwaAPI, base: str, platform: str, user_id: str) -> RemoteData:
    data = await request(api, base, "token", {"bot_id": platform, "user_id": user_id})
    if (
        not _STATE_RE.fullmatch(data.state)
        or not (1 <= len(data.poll_token) <= 128)
        or data.expires_at / 1000 <= time.time()
    ):
        raise DataError("外置登录服务没有返回有效的一次性会话。")
    return data


async def poll(api: WuwaAPI, row: LoginSession) -> RemoteData:
    return await request(
        api,
        row.external_url,
        "get",
        {
            "state": row.external_state,
            "poll_token": row.external_poll_token,
        },
    )


async def confirm(api: WuwaAPI, row: LoginSession, result: dict) -> None:
    await request(
        api,
        row.external_url,
        "get",
        {
            "state": row.external_state,
            "poll_token": row.external_poll_token,
            "result": result,
        },
    )
