"""与 WW 相同的会话页面和提交入口；最终结果由机器人通知。"""

import asyncio
import json
import re
from html import escape
from pathlib import Path

from fastapi import Request
from gsuid_core.utils.database.base_models import DatabaseWriteTimeout
from gsuid_core.utils.database.write_gate import WriteGateTimeout
from gsuid_core.webconsole.app_app import app
from pydantic import BaseModel, Field, ValidationError
from sqlalchemy.exc import SQLAlchemyError
from starlette.responses import FileResponse, HTMLResponse, JSONResponse

from ..runtime import login, owner, service
from ..utils.command_text import command_hint, command_text
from ..utils.diagnostics import log_exception
from ..utils.login_config import SDK_CONFIG
from ..utils.schema import SdkLogin, WuwaError

ASSETS = Path(__file__).parent.parent / "assets"
LOGIN_TEMPLATE = (ASSETS / "login" / "login.html").read_text(encoding="utf-8")
PAGE_HEADERS = {
    "Cache-Control": "no-store",
    "Referrer-Policy": "no-referrer",
    "X-Frame-Options": "DENY",
    "X-Content-Type-Options": "nosniff",
    "Content-Security-Policy": "frame-ancestors 'none'",
}
LOGIN_ROUTE_PATHS = frozenset({"/wuwatappouid/i/{auth}", "/wuwatappouid/assets/{name}", "/wuwatappouid/login"})
MAX_BODY_BYTES = 16 * 1024
_PLACEHOLDER_RE = re.compile(r"__WT_BINDING_TARGET__|__WT_BOOTSTRAP__")
_REQUEST_SLOTS = asyncio.Semaphore(32)


class LoginInput(BaseModel):
    auth: str = Field(min_length=1, max_length=128, repr=False)
    login: SdkLogin | None = None


def render_page(auth: str, result: dict) -> HTMLResponse:
    valid = result.get("status") == 0
    target = result.get("data", {}).get("binding_target", "") if valid else ""
    binding = (
        f"绑定至：{target}。请确认是本人账号，请勿使用他人的链接。"
        if target
        else command_hint("请重新发送 wt登录 获取有效链接。")
    )
    bootstrap = {
        "auth": auth if valid else "",
        "sdk_config": SDK_CONFIG if valid else None,
        "login_command": command_text("登录"),
        **result,
    }
    initial = json.dumps(bootstrap, ensure_ascii=False).replace("<", "\\u003c")
    replacements = {"__WT_BINDING_TARGET__": escape(binding), "__WT_BOOTSTRAP__": initial}
    page = _PLACEHOLDER_RE.sub(lambda match: replacements[match[0]], LOGIN_TEMPLATE)
    return HTMLResponse(page, headers=PAGE_HEADERS)


# 热重载时先移除旧实例注册的同名路由，避免 FastAPI 按先注册顺序继续命中已停用闭包。
app.router.routes[:] = [route for route in app.router.routes if getattr(route, "path", None) not in LOGIN_ROUTE_PATHS]


@app.get("/wuwatappouid/i/{auth}", include_in_schema=False)
async def wuwatappouid_login_page(auth: str):
    if not auth or len(auth) > 128:
        return render_page("", {"status": 1, "msg": command_hint("登录链接无效，请重新发送 wt登录。"), "data": {}})
    async with _REQUEST_SLOTS:
        try:
            result = await owner.run(login.page_state, auth)
        except WuwaError as error:
            result = {"status": 1, "msg": str(error), "data": {}}
        except (DatabaseWriteTimeout, WriteGateTimeout):
            result = {"status": 1, "msg": "服务繁忙，请稍后刷新页面重试。", "data": {}}
        except SQLAlchemyError as error:
            await service.disable_database(error)
            result = {"status": 1, "msg": service.database_error, "data": {}}
        except Exception as error:
            log_exception("[WuwaTappoUID] 登录页面加载异常", error)
            result = {"status": 1, "msg": command_hint("登录服务异常，请重新发送 wt登录。"), "data": {}}
    return render_page(auth, result)


@app.get("/wuwatappouid/assets/{name}", include_in_schema=False)
async def wuwatappouid_login_asset(name: str):
    files = {
        "logo.webp": ASSETS / "tappo" / "logo.webp",
        "bg.jpg": ASSETS / "tappo" / "bg.jpg",
        "tappo.woff2": ASSETS / "tappo" / "tappo.woff2",
        "misans.woff2": ASSETS / "login" / "misans.woff2",
    }
    if name not in files:
        return JSONResponse({"status": 1, "msg": "素材不存在", "data": {}}, status_code=404)
    return FileResponse(files[name], headers={"Cache-Control": "public, max-age=86400"})


@app.post("/wuwatappouid/login", include_in_schema=False)
async def wuwatappouid_login_submit(request: Request):
    async with _REQUEST_SLOTS:
        try:
            body = bytearray()
            async for chunk in request.stream():
                body.extend(chunk)
                if len(body) > MAX_BODY_BYTES:
                    return JSONResponse(
                        {"success": False, "msg": "登录请求过大，请重新打开登录链接。"},
                        status_code=413,
                        headers=PAGE_HEADERS,
                    )
            payload = LoginInput.model_validate_json(bytes(body))
        except (ValueError, ValidationError):
            # 不使用默认 422 响应，避免回显 SDK token 和原始输入。
            return JSONResponse(
                {"success": False, "msg": "登录请求参数不正确，请重新打开登录链接。"},
                headers=PAGE_HEADERS,
            )
        try:
            result = await owner.run(login.submit, payload.auth, payload.login)
        except WuwaError as error:
            result = {"success": False, "msg": str(error)}
        except (DatabaseWriteTimeout, WriteGateTimeout):
            result = {"success": False, "msg": "服务繁忙，请稍后重试。"}
        except SQLAlchemyError as error:
            await service.disable_database(error)
            result = {"success": False, "msg": service.database_error}
        except Exception as error:
            log_exception("[WuwaTappoUID] 登录提交处理异常", error)
            result = {"success": False, "msg": command_hint("登录服务异常，请返回机器人查看结果或重新发送 wt登录。")}
    return JSONResponse(result, headers=PAGE_HEADERS)
