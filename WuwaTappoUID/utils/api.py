"""异步 HTTP 与脚本使用的 Engine.IO v3 点击协议。"""

import asyncio
import hashlib
import json
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from functools import wraps
from itertools import count
from pathlib import Path
from typing import ParamSpec, TypeVar

import aiohttp
from gsuid_core.logger import logger
from pydantic import BaseModel, JsonValue, TypeAdapter, ValidationError

from .devices import DEVICE_NAME, PLATFORM, DeviceIdentity
from .diagnostics import measure
from .schema import (
    BASE,
    CODE_DEVICE_SLEEP,
    CODE_OK,
    CODE_TOKEN_INVALID,
    ORIGIN,
    UA,
    UPSTREAM_ALERT_SECONDS,
    ApiError,
    DataError,
    Envelope,
    Expired,
    Item,
    LoginData,
    MaintenanceError,
    NetworkError,
    OpenResult,
    OperationStopped,
    RoleInfo,
    RoleQuery,
    SdkLogin,
    Side,
    SynthesisResult,
    UpstreamUnavailableError,
    UserInfo,
    token_expiry,
)

T = TypeVar("T", bound=BaseModel)
R = TypeVar("R")
P = ParamSpec("P")
JSON = TypeAdapter(JsonValue)
ITEMS = TypeAdapter(list[Item])
FOREGROUND_RETRY_DELAYS = (1, 2)
BACKGROUND_RETRY_DELAYS = (1,)
API_TIMEOUT = aiohttp.ClientTimeout(total=12, connect=5, sock_read=8)
RESOURCE_TIMEOUT = aiohttp.ClientTimeout(total=20, connect=6, sock_read=10)
API_RESPONSE_LIMIT = 8_000_000
UPSTREAM_TRIP_THRESHOLD = 3
UPSTREAM_COOLDOWN_STEPS = (60, 180, 300)
EXPECTED_API_CODES = frozenset(
    {10014, 12001, 12002, 12003, 12004, 12005, 12006, 12009, 90002, 90003, 70004, 70005, 70006, 80013, 80022}
)
CLICK_INTERVAL = 30
CLICK_RATE_RETRIES = 3
_READ_VERSIONS = count(1)
_background_scope: ContextVar[bool] = ContextVar("wt_background", default=False)


def background_task(operation: Callable[P, Awaitable[R]]) -> Callable[P, Awaitable[R]]:
    @wraps(operation)
    async def wrapped(*args: P.args, **kwargs: P.kwargs) -> R:
        token = _background_scope.set(True)
        try:
            return await operation(*args, **kwargs)
        finally:
            _background_scope.reset(token)

    return wrapped


@dataclass
class AccountRequests:
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    last_click_at: float = 0


@dataclass
class ReadCache:
    active: bool = True
    users: dict[tuple[str, int], UserInfo] = field(default_factory=dict)
    bags: dict[tuple[str, int], list[Item]] = field(default_factory=dict)


_read_cache: ContextVar[ReadCache | None] = ContextVar("wt_read_cache", default=None)


def with_read_cache(operation: Callable[P, Awaitable[R]]) -> Callable[P, Awaitable[R]]:
    @wraps(operation)
    async def wrapped(*args: P.args, **kwargs: P.kwargs) -> R:
        cache = ReadCache()
        token = _read_cache.set(cache)
        try:
            return await operation(*args, **kwargs)
        finally:
            cache.active = False
            _read_cache.reset(token)

    return wrapped


def network_details(path: str, error: Exception, status: int | None = None, request_id: str = "") -> str:
    if isinstance(error, aiohttp.ClientConnectorCertificateError):
        reason = str(error.certificate_error)
    elif isinstance(error, aiohttp.ClientConnectorError):
        reason = str(error.os_error)
    elif isinstance(error, TimeoutError):
        reason = "请求超时"
    else:
        reason = ""
    parts = [f"接口 {path}"]
    if status is not None:
        parts.append(f"HTTP {status}")
    parts.append(f"异常 {type(error).__name__}")
    if reason:
        parts.append(f"原因 {reason}")
    if request_id:
        parts.append(f"请求ID {request_id}")
    return "，".join(parts)


async def retry_network(
    operation: Callable[[], Awaitable[R]], label: str, *, delays: tuple[int, ...] | None = None
) -> R:
    steps = (
        delays
        if delays is not None
        else (BACKGROUND_RETRY_DELAYS if _background_scope.get() else FOREGROUND_RETRY_DELAYS)
    )
    for attempt in range(len(steps) + 1):
        try:
            return await operation()
        except UpstreamUnavailableError:
            raise
        except NetworkError as error:
            if attempt == len(steps):
                if not _background_scope.get():
                    logger.warning(f"[WuwaTappoUID] {label}已重试{len(steps)}次仍未完成：{error.details}。")
                else:
                    logger.debug(f"[WuwaTappoUID] {label}后台重试{len(steps)}次未完成：{error.details}。")
                raise NetworkError(str(error), error.details) from None
            delay = steps[attempt]
            if attempt == 0:
                logger.debug(f"[WuwaTappoUID] {label}首次网络波动，{delay}秒后重试：{error.details}。")
            await asyncio.sleep(delay)
    raise RuntimeError("网络重试没有产生结果")


@dataclass
class Download:
    body: bytes
    etag: str = ""
    last_modified: str = ""
    not_modified: bool = False


def parse(model: type[T], data: object) -> T:
    try:
        return model.model_validate(data)
    except ValidationError as error:
        fields = "、".join(
            f"{'.'.join(str(part) for part in entry['loc']) or '响应'}:{entry['type']}"
            for entry in error.errors(include_input=False, include_context=False, include_url=False)
        )
        raise DataError(f"{model.__name__}响应字段格式已变化：{fields}。") from None


async def _check_upgrade(_session, _context, params: aiohttp.TraceRequestEndParams) -> None:
    """ws_connect 抛出的握手异常不含正文。在同次请求的升级校验前读取业务码。"""
    response = params.response
    if response.status not in (401, 403) or params.url.path != "/socket.io/":
        return
    try:
        raw = bytearray()
        async for chunk in response.content.iter_chunked(4096):
            raw.extend(chunk)
            if len(raw) > 16384:
                return
        envelope = Envelope.model_validate_json(raw)
        if envelope.code not in CODE_OK:
            raise ApiError(
                envelope.code,
                http_status=response.status,
                path="/socket.io:connect",
                request_id=envelope.request_id or response.headers.get("x-request-id", ""),
            )
    except ValidationError:
        return
    finally:
        response.release()


class WuwaAPI:
    def __init__(self, root: Path) -> None:
        self.device = DeviceIdentity(root)
        self.session: aiohttp.ClientSession | None = None
        self._atlas: list[Item] | None = None
        self._atlas_until = 0.0
        self._atlas_lock = asyncio.Lock()
        self._versions: dict[str, int] = {}
        self._requests: dict[str, AccountRequests] = {}
        self._socket_rooms: dict[str, str] = {}
        self._token_users: dict[str, int] = {}
        self._retired_tokens: set[str] = set()
        self._stopping = False
        self._stop_event = asyncio.Event()
        self._closed = False
        self.maintenance = False
        self._maintenance_probe_after = 0.0
        self._maintenance_lock = asyncio.Lock()
        self._upstream_failures = 0
        self._upstream_down_since = 0.0
        self._upstream_cooldown_until = 0.0
        self._upstream_alerted = False
        self.on_upstream_recovered: Callable[[], None] | None = None
        self.on_upstream_prolonged_outage: Callable[[float, str], Awaitable[None]] | None = None

    @property
    def stopping(self) -> bool:
        return self._stopping

    @stopping.setter
    def stopping(self, value: bool) -> None:
        self._stopping = value
        if value:
            self._stop_event.set()
        else:
            self._stop_event.clear()

    def _check_upstream_window(self) -> None:
        if not _background_scope.get() or self._upstream_failures < UPSTREAM_TRIP_THRESHOLD:
            return
        now_mono = time.monotonic()
        if now_mono < self._upstream_cooldown_until:
            raise UpstreamUnavailableError()
        # 冷却到期仅放行单次后台探测，其余并发后台任务继续快速跳过，避免多账号雪崩撞超时。
        self._upstream_cooldown_until = now_mono + 20

    def _record_upstream_success(self) -> None:
        if self._upstream_failures >= UPSTREAM_TRIP_THRESHOLD and self._upstream_down_since > 0:
            elapsed = max(1, round(time.time() - self._upstream_down_since))
            mins, secs = divmod(elapsed, 60)
            span = f"{mins}分{secs:02d}秒" if mins else f"{secs}秒"
            logger.info(f"[WuwaTappoUID] 官方接口连接已恢复（持续 {span}）。")
        was_tripped = self._upstream_failures >= UPSTREAM_TRIP_THRESHOLD
        self._upstream_failures = 0
        self._upstream_down_since = 0.0
        self._upstream_cooldown_until = 0.0
        self._upstream_alerted = False
        if was_tripped and self.on_upstream_recovered is not None:
            self.on_upstream_recovered()

    async def _record_upstream_failure(self, detail: str) -> None:
        now = time.time()
        now_mono = time.monotonic()
        if self._upstream_failures == 0:
            self._upstream_down_since = now
        self._upstream_failures += 1
        if self._upstream_failures >= UPSTREAM_TRIP_THRESHOLD:
            idx = min(self._upstream_failures - UPSTREAM_TRIP_THRESHOLD, len(UPSTREAM_COOLDOWN_STEPS) - 1)
            self._upstream_cooldown_until = now_mono + UPSTREAM_COOLDOWN_STEPS[idx]
            if self._upstream_failures == UPSTREAM_TRIP_THRESHOLD:
                logger.warning(f"[WuwaTappoUID] 官方接口连续无响应，后台任务进入退避冷却并自动探测恢复：{detail}")
            if (
                not self._upstream_alerted
                and self._upstream_down_since > 0
                and now - self._upstream_down_since >= UPSTREAM_ALERT_SECONDS
            ):
                self._upstream_alerted = True
                if self.on_upstream_prolonged_outage is not None:
                    try:
                        await self.on_upstream_prolonged_outage(now - self._upstream_down_since, detail)
                    except Exception as error:
                        logger.warning(f"[WuwaTappoUID] 记录长时间断连提醒失败：{type(error).__name__}。")

    def _maintenance_error(self, path: str, request_id: str = "") -> MaintenanceError:
        if not self.maintenance:
            logger.warning("[WuwaTappoUID] 官方服务维护中，暂缓业务请求，每分钟探测恢复。")
        self.maintenance = True
        self._maintenance_probe_after = time.monotonic() + 60
        return MaintenanceError(f"接口 {path}，HTTP 601，请求 ID {request_id or '未提供'}")

    async def ensure_available(self) -> None:
        if not self.maintenance:
            return
        async with self._maintenance_lock:
            if not self.maintenance:
                return
            if time.monotonic() < self._maintenance_probe_after:
                raise MaintenanceError()
            self._maintenance_probe_after = time.monotonic() + 60
            try:
                await self._fetch_once(BASE + "/api/common/activity-config", "GET", None, "")
            except MaintenanceError:
                raise
            except (NetworkError, ApiError, DataError) as error:
                detail = error.details if isinstance(error, (NetworkError, ApiError)) else str(error)
                raise MaintenanceError("维护恢复探测未成功：" + detail) from None

    def account_requests(self, token: str = "", cuid: str = "") -> AccountRequests:
        key = "cuid:" + cuid if cuid else "token:" + self._read_key(token)[0]
        return self._requests.setdefault(key, AccountRequests())

    def remember_account(self, token: str, cuid: str) -> None:
        key = "token:" + self._read_key(token)[0]
        cuid_key = "cuid:" + cuid
        previous = self._requests.get(key)
        existing = self._requests.get(cuid_key)
        if existing is None and previous is not None:
            self._requests[cuid_key] = previous
            return
        activity = self.account_requests(cuid=cuid)
        if previous is not None and previous is not activity:
            activity.last_click_at = max(activity.last_click_at, previous.last_click_at)
            if not previous.lock.locked():
                self._requests[key] = activity
        else:
            self._requests[key] = activity

    def retire_account(self, cuid: str) -> None:
        if not cuid:
            return
        key = "cuid:" + cuid
        activity = self._requests.get(key)
        if activity is not None and not activity.lock.locked():
            self._requests.pop(key, None)

    def _mark_click_sent(self, token: str) -> None:
        self.account_requests(token).last_click_at = time.monotonic()

    @asynccontextmanager
    async def account_request(
        self, token: str = "", cuid: str = "", *, clicks: bool = False, expires_at: float | None = None
    ) -> AsyncIterator[None]:
        if not token and not cuid:
            yield
            return
        activity = self.account_requests(token, cuid)
        async with activity.lock:
            if clicks and activity.last_click_at > 0:
                delay = activity.last_click_at + CLICK_INTERVAL - time.monotonic()
                if delay > 0:
                    if expires_at is not None and time.time() + delay >= expires_at:
                        raise Expired
                    if self.stopping:
                        raise OperationStopped
                    try:
                        async with asyncio.timeout(delay):
                            await self._stop_event.wait()
                        raise OperationStopped
                    except TimeoutError:
                        pass
                if expires_at is not None and time.time() >= expires_at:
                    raise Expired
            yield

    def _read_key(self, token: str) -> tuple[str, int]:
        key = hashlib.sha256(token.encode()).hexdigest()
        if key not in self._versions:
            self._versions[key] = next(_READ_VERSIONS)
        return key, self._versions[key]

    def invalidate(self, token: str) -> None:
        key = self._read_key(token)[0]
        self._versions[key] = next(_READ_VERSIONS)

    def retire_token(self, token: str) -> None:
        if token:
            key = hashlib.sha256(token.encode()).hexdigest()
            self._retired_tokens.add(key)
            self._collect_token(key)

    def _collect_token(self, key: str) -> None:
        if key in self._retired_tokens and not self._token_users.get(key, 0):
            self._requests.pop("token:" + key, None)
            self._socket_rooms.pop(key, None)
            self._versions.pop(key, None)
            self._retired_tokens.remove(key)

    @asynccontextmanager
    async def token_use(self, token: str) -> AsyncIterator[None]:
        key = hashlib.sha256(token.encode()).hexdigest()
        self._token_users[key] = self._token_users.get(key, 0) + 1
        try:
            yield
        finally:
            users = self._token_users[key] - 1
            if users:
                self._token_users[key] = users
            else:
                del self._token_users[key]
            self._collect_token(key)

    async def start(self) -> None:
        if self.session is not None and not self.session.closed:
            await self.session.close()
        self.stopping = False
        self._closed = False
        trace = aiohttp.TraceConfig()
        trace.on_request_end.append(_check_upgrade)
        self.session = aiohttp.ClientSession(
            trace_configs=[trace],
            headers={"Accept": "application/json", "User-Agent": UA, "Origin": ORIGIN, "Referer": ORIGIN + "/"},
            timeout=API_TIMEOUT,
            cookie_jar=aiohttp.DummyCookieJar(),
        )

    async def close(self) -> None:
        self.stopping = True
        self._closed = True
        session = self.session
        self.session = None
        if session is not None and not session.closed:
            await session.close()
        self._atlas = None
        self._atlas_until = 0
        self._requests.clear()
        self._socket_rooms.clear()
        self._versions.clear()
        self._retired_tokens.clear()

    def client(self) -> aiohttp.ClientSession:
        if self.stopping or self._closed or (self.session is not None and self.session.closed):
            raise OperationStopped
        if self.session is None:
            raise RuntimeError("WuwaTappo 网络客户端尚未初始化")
        return self.session

    async def fetch(
        self, url: str, method: str = "GET", payload: object = None, token: str = "", *, retry: bool = True
    ) -> Envelope:
        async with self.token_use(token):
            return await self._fetch(url, method, payload, token, retry=retry)

    async def _fetch(self, url: str, method: str, payload: object, token: str, *, retry: bool) -> Envelope:
        async def request() -> Envelope:
            cuid = str(payload["cuid"]) if isinstance(payload, dict) and "cuid" in payload else ""
            async with self.account_request(token, cuid):
                return await self._fetch_once(url, method, payload, token, write=not retry)

        if retry:
            return await retry_network(request, "接口请求")
        try:
            return await request()
        except UpstreamUnavailableError:
            raise
        except NetworkError as error:
            logger.warning(f"[WuwaTappoUID] 本次接口请求结果未确认：{error.details}。")
            raise

    async def _fetch_once(self, url: str, method: str, payload: object, token: str, *, write: bool = False) -> Envelope:
        is_base = url.startswith(BASE)
        if self.stopping:
            raise OperationStopped
        if url != BASE + "/api/common/activity-config":
            await self.ensure_available()
            if is_base:
                self._check_upstream_window()
        headers = {"Authorization": f"Bearer {token}"} if token else {}
        path = url.removeprefix(BASE).split("?", 1)[0]
        request_id = ""
        status = None
        with measure("http", label=path, debug=True):
            try:
                async with self.client().request(method, url, json=payload, headers=headers) as response:
                    request_id = response.headers.get("x-request-id", "")
                    status = response.status
                    if status == 601:
                        raise self._maintenance_error(path, request_id)
                    if response.content_length is not None and response.content_length > API_RESPONSE_LIMIT:
                        raise DataError(f"接口 {path} 响应过大，已中止读取。")
                    raw = bytearray()
                    async for chunk in response.content.iter_chunked(64 * 1024):
                        if len(raw) + len(chunk) > API_RESPONSE_LIMIT:
                            raise DataError(f"接口 {path} 响应过大，已中止读取。")
                        raw.extend(chunk)
                    try:
                        envelope = Envelope.model_validate_json(bytes(raw))
                    except ValidationError:
                        if response.status in (401, 403):
                            if is_base:
                                self._record_upstream_success()
                            raise ApiError(
                                None, http_status=response.status, path=path, request_id=request_id
                            ) from None
                        if response.status >= 500 or response.status in (408, 429):
                            detail = f"接口 {path}，HTTP {status}，请求ID {request_id or '未提供'}，无有效业务响应"
                            if is_base:
                                await self._record_upstream_failure(detail)
                            raise NetworkError(f"库洛桌宠接口暂不可用（HTTP {response.status}）。", detail) from None
                        if is_base:
                            self._record_upstream_success()
                        raise DataError(f"接口 {path} 未返回有效业务响应（HTTP {response.status}）。") from None
                    request_id = envelope.request_id or request_id
                    if response.status >= 500 or response.status in (408, 429):
                        detail = f"接口 {path}，HTTP {status}，业务码 {envelope.code}，请求ID {request_id or '未提供'}"
                        if is_base:
                            await self._record_upstream_failure(detail)
                        raise NetworkError(f"库洛桌宠接口暂不可用（HTTP {response.status}），请稍后再试。", detail)
                    if is_base:
                        self._record_upstream_success()
                    if envelope.code not in CODE_OK:
                        raise ApiError(envelope.code, http_status=response.status, path=path, request_id=request_id)
                    if response.status in (401, 403):
                        raise ApiError(None, http_status=response.status, path=path, request_id=request_id)
                    if response.status >= 400:
                        raise DataError(f"请求被拒绝（HTTP {response.status}），请管理员检查接口。")
                    if url == BASE + "/api/common/activity-config" and method == "GET":
                        if self.maintenance:
                            logger.info("[WuwaTappoUID] 官方服务维护结束，恢复业务请求。")
                        self.maintenance = False
                    return envelope
            except (aiohttp.ClientError, TimeoutError) as error:
                detail = network_details(path, error, status, request_id)
                if is_base:
                    await self._record_upstream_failure(detail)
                raise NetworkError("库洛桌宠接口响应超时，请稍后再试。", detail) from None

    async def download(self, url: str, limit: int = 4_000_000, *, etag: str = "", last_modified: str = "") -> Download:
        async def request() -> Download:
            return await self._download_once(url, limit, etag, last_modified)

        return await retry_network(request, "资源下载")

    async def _download_once(self, url: str, limit: int, etag: str, last_modified: str) -> Download:
        headers = {}
        if etag:
            headers["If-None-Match"] = etag
        if last_modified:
            headers["If-Modified-Since"] = last_modified
        try:
            async with self.client().get(url, headers=headers, timeout=RESOURCE_TIMEOUT) as response:
                if response.status == 304:
                    return Download(b"", etag, last_modified, not_modified=True)
                if response.status >= 500 or response.status in (408, 429):
                    raise NetworkError(
                        f"资源服务暂不可用（HTTP {response.status}）。",
                        f"资源 {url.split('?', 1)[0]}，HTTP {response.status}，"
                        f"请求ID {response.headers.get('x-request-id', '未提供')}",
                    )
                if response.status in (404, 410):
                    raise DataError(f"资源不存在（HTTP {response.status}）。", permanent=True)
                if response.status >= 400:
                    raise DataError(f"资源下载被拒绝（HTTP {response.status}）。")
                if response.content_length is not None and response.content_length > limit:
                    raise DataError("资源文件过大，已跳过。", permanent=True)
                body = bytearray()
                async for chunk in response.content.iter_chunked(64 * 1024):
                    if len(body) + len(chunk) > limit:
                        raise DataError("资源文件过大，已跳过。", permanent=True)
                    body.extend(chunk)
                return Download(
                    bytes(body), response.headers.get("ETag", ""), response.headers.get("Last-Modified", "")
                )
        except (aiohttp.ClientError, TimeoutError) as error:
            raise NetworkError("资源下载失败或超时。", network_details(url.split("?", 1)[0], error)) from None

    async def fetch_bytes(self, url: str, limit: int = 4_000_000) -> bytes:
        return (await self.download(url, limit)).body

    async def request(
        self, path: str, method: str = "POST", payload: object = None, token: str = "", *, retry: bool = True
    ) -> JsonValue:
        try:
            response = await self.fetch(BASE + path, method, payload, token, retry=retry)
        except ApiError as error:
            if (
                token
                and error.is_ambiguous_auth
                and path not in ("/api/frontend/user/me", "/api/frontend/user/renew-token")
            ):
                try:
                    await self.me(token, fresh=True)
                except ApiError as probe:
                    if probe.is_auth or probe.is_device_sleep:
                        raise
                except NetworkError:
                    # 复核失败不得把不明的业务拒绝变成可自动重试的写请求。
                    pass
            if token and (error.is_auth or error.is_device_sleep):
                self.invalidate(token)
            if error.is_auth or error.code in EXPECTED_API_CODES:
                logger.debug(f"[WuwaTappoUID] 接口返回预期业务码：{error.details}。")
            else:
                logger.warning(f"[WuwaTappoUID] 接口拒绝请求：{error.details}。")
            raise
        return response.payload()

    async def exchange_sdk_token(
        self, login: SdkLogin, role: RoleInfo | None, channel_id: int | str | None, *, device_key: str = ""
    ) -> LoginData:
        """仅显式网页登录使用真实 KrSDK 凭据；认证请求不自动重发。"""
        expected = await self.device.for_account(device_key or login.cuid)
        payload = {
            "cuid": login.cuid,
            "puid": login.sdk_openid,
            "channelId": channel_id if channel_id is not None else 0,
            "userid": login.sdk_openid,
            "cname": login.username,
            "accessToken": login.token,
            "source": "sdk",
            "device_id": expected,
            "device_name": DEVICE_NAME,
            "platform": PLATFORM,
            "playerId": int(role.playerId) if role is not None else 0,
            "serverId": role.serverId if role is not None else "0",
            "is_domestic": 1,
        }
        result = parse(LoginData, await self.request("/api/auth/login", payload=payload, retry=False))
        if result.device_id and result.device_id not in (expected, "legacy"):
            raise DataError("登录返回的设备与插件设备不一致，未更新绑定。")
        self.remember_account(result.token, login.cuid)
        return result

    async def login_roles(self, login: SdkLogin) -> RoleQuery:
        payload = {
            "cuid": login.cuid,
            "is_domestic": 1,
            "accessToken": login.token,
            "cname": login.username,
        }
        data = await self.request("/api/auth/player/query", payload=payload)
        return parse(RoleQuery, data)

    async def renew_token(self, token: str) -> float | None:
        # 续期延长服务端期限，超时不盲目重复；仍保留原 token。
        result = await self.request("/api/frontend/user/renew-token", "GET", token=token, retry=False)
        if result is True:
            return None
        # 2026-11-20 起官方返回 {"expire_at_ms": ...}，按服务端真实毫秒时间戳更新过期时间；布尔 true 仍兼容。
        if isinstance(result, dict) and "expire_at_ms" in result:
            raw = result["expire_at_ms"]
            if isinstance(raw, (int, float, str)) and not isinstance(raw, bool):
                expires_at = token_expiry(raw)
                if expires_at > 0:
                    return expires_at
        raise DataError("token 续期接口返回格式异常，原会话已保留。")

    async def me(self, token: str, *, fresh: bool = False) -> UserInfo:
        async with self.token_use(token):
            return await self._me(token, fresh=fresh)

    async def _me(self, token: str, *, fresh: bool) -> UserInfo:
        cache = _read_cache.get()
        key = self._read_key(token)
        if not fresh and cache is not None and cache.active and key in cache.users:
            return cache.users[key]
        info = parse(UserInfo, await self.request("/api/frontend/user/me", "GET", token=token))
        if info.is_active == 0:
            raise ApiError(12002, path="/api/frontend/user/me")
        self.remember_account(token, str(info.cuid))
        self._socket_rooms[key[0]] = str(info.room_no or info.id)
        if cache is not None and cache.active and key == self._read_key(token):
            cache.users[key] = info
        return info

    async def bags(self, token: str, *, fresh: bool = False, retry: bool = True) -> list[Item]:
        async with self.token_use(token):
            return await self._bags(token, fresh=fresh, retry=retry)

    async def _bags(self, token: str, *, fresh: bool, retry: bool) -> list[Item]:
        cache = _read_cache.get()
        cache_key = self._read_key(token)
        if not fresh and cache is not None and cache.active and cache_key in cache.bags:
            return cache.bags[cache_key]
        data = await self.request("/api/frontend/bags/list", payload={}, token=token, retry=retry)
        if isinstance(data, dict):
            for field_name in ("list", "items", "appearances"):
                if field_name in data and isinstance(data[field_name], list):
                    data = data[field_name]
                    break
        try:
            items = ITEMS.validate_python(data)
        except ValidationError:
            raise DataError("背包响应格式已变化，无法将其当作空背包。") from None
        if cache is not None and cache.active and cache_key == self._read_key(token):
            cache.bags[cache_key] = items
        return items

    async def atlas(self, *, fresh: bool = False) -> list[Item]:
        async with self._atlas_lock:
            if not fresh and self._atlas is not None and time.monotonic() < self._atlas_until:
                return self._atlas
            data = await self.request("/api/common/atlas", "GET")
            try:
                items = ITEMS.validate_python(data)
            except ValidationError:
                raise DataError("图鉴响应格式已变化，无法确定各品类的最高合成阶级。") from None
            self._atlas = items
            self._atlas_until = time.monotonic() + 1800
            return items

    async def redeem(self, token: str, code: str) -> None:
        self.invalidate(token)
        await self.request("/api/frontend/redeems/use", payload={"code": code}, token=token, retry=False)

    async def synthesize(self, token: str, asset_ids: list[int], same_level: bool) -> SynthesisResult:
        self.invalidate(token)
        path = "/api/frontend/assets/synthesis" + ("/same-level" if same_level else "")
        # 材料会被消耗，超时或响应异常时不能盲目重发。
        data = await self.request(path, payload={"asset_ids": asset_ids}, token=token, retry=False)
        return parse(SynthesisResult, data)

    async def open(self, token: str, side: Side, total: int) -> OpenResult:
        self.invalidate(token)
        return parse(
            OpenResult,
            # 开箱涉及冷却与点击消耗，超时或响应异常时不能在 HTTP 层直接重发。
            await self.request(
                "/api/frontend/chests/open", payload={"place": side, "click_num": total}, token=token, retry=False
            ),
        )

    async def set_clicks(
        self, token: str, total: int, expires_at: float | None = None, *, room: str = ""
    ) -> tuple[int, UserInfo | None]:
        async with self.token_use(token):
            return await self._set_clicks(token, total, expires_at, room=room)

    async def _set_clicks(
        self, token: str, total: int, expires_at: float | None, *, room: str = ""
    ) -> tuple[int, UserInfo | None]:
        """重连时仍提交同一个目标累计值；回读已达到目标就不再发送。"""
        await self.ensure_available()
        self._check_upstream_window()
        key = self._read_key(token)[0]
        synced: UserInfo | None = None
        if room and key not in self._socket_rooms:
            self._socket_rooms[key] = room
        if key not in self._socket_rooms:
            synced = await self.me(token)
            self._socket_rooms[key] = str(synced.room_no or synced.id)
        attempted = False
        rate_retries = 0

        async def submit() -> int:
            nonlocal attempted, rate_retries, synced
            if attempted:
                synced = await self.me(token, fresh=True)
                if synced.total_click_count >= total:
                    return 0
            if expires_at is not None and time.time() >= expires_at:
                raise Expired
            attempted = True
            while True:
                try:
                    async with self.account_request(token, clicks=True, expires_at=expires_at):
                        code = await self._set_clicks_once(token, total, expires_at)
                    if code in (80013, 90002, *CODE_DEVICE_SLEEP):
                        raise ApiError(code, path="/socket.io:cr")
                    return code
                except ApiError as error:
                    if error.is_ambiguous_auth:
                        try:
                            await self.me(token, fresh=True)
                        except ApiError as probe:
                            probe.click_sent = error.click_sent
                            raise
                        except NetworkError:
                            raise error from None
                    if error.code != 80013 or rate_retries >= CLICK_RATE_RETRIES:
                        raise
                    rate_retries += 1
                    logger.info(
                        f"[WuwaTappoUID] 增加次数返回80013，等待30秒后重试（{rate_retries}/{CLICK_RATE_RETRIES}）。"
                    )

        code = await retry_network(submit, "点击连接")
        return code, synced

    async def _set_clicks_once(self, token: str, total: int, expires_at: float | None) -> int:
        await self.ensure_available()
        if self.stopping:
            raise OperationStopped
        self.invalidate(token)
        try:
            async with asyncio.timeout(15):
                async with self.client().ws_connect(
                    BASE.replace("https://", "wss://") + "/socket.io/",
                    params={
                        "EIO": "3",
                        "transport": "websocket",
                        "token": token,
                        "rm": self._socket_rooms[self._read_key(token)[0]],
                    },
                    origin=ORIGIN,
                ) as ws:
                    self._record_upstream_success()
                    opened = sent_clicks = False
                    interval = ping_at = float("inf")
                    while not ws.closed:
                        if time.monotonic() >= ping_at:
                            await ws.send_str("2")
                            ping_at = time.monotonic() + interval
                        try:
                            frame = await ws.receive(
                                timeout=None if not opened else max(0.01, ping_at - time.monotonic())
                            )
                        except TimeoutError:
                            if time.monotonic() < ping_at:
                                raise
                            continue
                        if frame.type == aiohttp.WSMsgType.ERROR:
                            raise NetworkError("点击连接中断，需重新查询实际点击数。")
                        if frame.type != aiohttp.WSMsgType.TEXT:
                            continue
                        message = frame.data
                        if message == "2":
                            await ws.send_str("3")
                        elif message.startswith("0") and not opened:
                            hello = JSON.validate_json(message[1:])
                            ms = hello.get("pingInterval") if isinstance(hello, dict) else None
                            if not isinstance(ms, int) or ms <= 0:
                                raise DataError("点击连接握手缺少心跳间隔。")
                            interval = ms / 1000
                            ping_at = time.monotonic() + interval
                            opened = True
                        elif opened and message.startswith("40") and not sent_clicks:
                            if expires_at is not None and time.time() >= expires_at:
                                raise Expired
                            if self.stopping:
                                raise OperationStopped
                            await ws.send_str("421" + json.dumps(["cr", {"num": total}], separators=(",", ":")))
                            self._mark_click_sent(token)
                            sent_clicks = True
                        elif message.startswith("42"):
                            start = message.find("[")
                            if start < 2 or (start > 2 and not message[2:start].isdigit()):
                                continue
                            event = JSON.validate_json(message[start:])
                            if isinstance(event, list) and len(event) >= 2 and event[0] == "fd":
                                body = event[1]
                                fd_code = body.get("c") if isinstance(body, dict) else None
                                if isinstance(fd_code, int) and not isinstance(fd_code, bool):
                                    error = ApiError(fd_code, path="/socket.io:fd")
                                    error.click_sent = sent_clicks
                                    raise error
                        elif message.startswith("43") and sent_clicks:
                            # 部分服务端在 43 后携带 ACK id，正文从 [ 或 { 开始。
                            starts = [i for i in (message.find("["), message.find("{")) if i >= 0]
                            if not starts:
                                raise DataError("点击确认帧缺少正文。")
                            start = min(starts)
                            if message[2:start] != "1":
                                continue
                            body = JSON.validate_json(message[start:])
                            if isinstance(body, list) and body:
                                body = body[0]
                            if (
                                not isinstance(body, dict)
                                or "c" not in body
                                or not isinstance(body["c"], int)
                                or isinstance(body["c"], bool)
                            ):
                                raise DataError("点击确认帧格式已变化。")
                            code = body["c"]
                            if code in CODE_TOKEN_INVALID:
                                raise ApiError(code, path="/socket.io:cr")
                            return code
        except ApiError as error:
            if error.path == "/socket.io:connect":
                self._record_upstream_success()
                logger.debug(f"[WuwaTappoUID] 点击握手被拒：{error.details}")
            raise
        except aiohttp.WSServerHandshakeError as error:
            request_id = error.headers.get("x-request-id", "") if error.headers is not None else ""
            if error.status == 601:
                raise self._maintenance_error("/socket.io:connect", request_id) from None
            if error.status in (401, 403):
                self._record_upstream_success()
                raise ApiError(
                    None, http_status=error.status, path="/socket.io:connect", request_id=request_id
                ) from None
            detail = network_details("/socket.io:connect", error, error.status, request_id)
            await self._record_upstream_failure(detail)
            raise NetworkError(f"点击连接握手失败（HTTP {error.status}），需回读实际点击数。", detail) from None
        except (aiohttp.ClientError, TimeoutError) as error:
            detail = network_details("/socket.io:cr", error)
            await self._record_upstream_failure(detail)
            raise NetworkError("点击提交失败或超时，需重新查询实际点击数。", detail) from None
        except ValidationError:
            raise DataError("点击确认帧不是有效 JSON。") from None
        raise NetworkError("点击连接已关闭，未收到服务端确认。")
