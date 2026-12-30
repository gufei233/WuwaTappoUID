"""一次性 KrSDK 网页登录；没有后台登录和 SDK 凭据续期。"""

import asyncio
import hashlib
import json
import secrets
import time
from collections.abc import Awaitable, Callable
from typing import Literal, ParamSpec, TypeVar
from urllib.parse import urlsplit

from gsuid_core.config import core_config
from gsuid_core.logger import logger
from gsuid_core.models import Event
from gsuid_core.utils.database.base_models import DatabaseWriteTimeout
from gsuid_core.utils.database.write_gate import WriteGateTimeout
from pydantic import BaseModel, Field, JsonValue, ValidationError
from sqlalchemy.exc import SQLAlchemyError

from . import login_remote
from .command_text import command_hint
from .database import Account, LoginSession, Store, identity
from .devices import recover_device
from .diagnostics import log_exception, measure
from .formatting import mask_cuid
from .login_card import render_login
from .login_store import LoginStore, PendingCredential
from .render_cache import render_in_thread
from .schema import (
    CN_SERVER_ID,
    ApiError,
    DataError,
    LoginData,
    OperationStopped,
    SdkLogin,
    UserInfo,
    WuwaError,
    token_expiry,
)
from .service import Service
from .settings import retry_limit, settings

LOGIN_TTL = 300
P = ParamSpec("P")
R = TypeVar("R")


def session_key(state: str) -> str:
    return hashlib.sha256(state.encode()).hexdigest()


def normalize_login_base(raw: str) -> str:
    # 缺协议时按 https 处理，与 XWUID 的登录地址规则一致；明文 http 须写全 http://
    base = raw.strip().lstrip("/")
    if base and "://" not in base:
        base = "https://" + base
    return base.rstrip("/")


class PendingLoginCheckpoint(BaseModel):
    key: str
    owner_id: str
    account_id: str
    cuid: str
    phase: Literal["token", "verify", "bind", "outcome"] = "token"
    expected_digest: str = ""
    token: str = Field(default="", repr=False)
    sdk: SdkLogin | None = Field(default=None, repr=False)
    sdk_expires_at: float = 0
    token_expires_at: float = 0
    device_id: str = ""
    activated: bool = False
    login_inactive: bool = False
    expiry_error: str = ""
    info: UserInfo | None = None
    outcome_status: str = "success"
    message: str = ""
    result: str = "{}"
    notice_text: str = ""
    attempt_nonce: str = Field(default_factory=lambda: secrets.token_hex(6))
    attempts: int = 0
    retry_after: float = 0


class LoginManager:
    def __init__(self, service: Service) -> None:
        self.service = service
        self._remote_retries: dict[str, tuple[int, float]] = {}
        self._checkpoints: dict[str, PendingLoginCheckpoint] = {}
        self._processing: set[str] = set()
        self._workers: dict[str, asyncio.Task[None]] = {}
        self._wake_events: dict[str, asyncio.Event] = {}
        self._external_workers: set[str] = set()
        self._network_slots = asyncio.Semaphore(4)

    async def network(self, operation: Callable[P, Awaitable[R]], *args: P.args, **kwargs: P.kwargs) -> R:
        with measure("login-queue", slow=2):
            await self._network_slots.acquire()
        try:
            return await operation(*args, **kwargs)
        finally:
            self._network_slots.release()

    def ensure_worker(self, key: str, *, external: bool = False) -> None:
        if self.service.closing or not self.service.database_ready or not self.service.runtime.active:
            return
        if external:
            self._external_workers.add(key)
        task = self._workers.get(key)
        if task is None or task.done():
            self._wake_events[key] = asyncio.Event()
            self._workers[key] = self.service.runtime.start_background(self._run_session, key)
        else:
            self._wake_events[key].set()

    def stop_workers(self) -> None:
        for event in self._wake_events.values():
            event.set()

    async def restore_workers(self) -> None:
        if self.service.closing or not self.service.database_ready:
            return
        local = await Store.local_logins()
        external = await Store.external_logins()
        for row in local:
            if row.id not in self._workers:
                self.ensure_worker(row.id)
        for row in external:
            if row.id not in self._workers:
                self.ensure_worker(row.id, external=True)
        for key in tuple(self._checkpoints):
            if key not in self._workers:
                self.ensure_worker(key)

    async def _run_session(self, key: str) -> None:
        wake = self._wake_events[key]
        try:
            while not self.service.closing and self.service.database_ready:
                wake.clear()
                try:
                    row = await Store.login_session(key)
                    if row is None:
                        self._checkpoints.pop(key, None)
                        return
                    with measure("login", label=key[:8]):
                        delay = await self._session_step(row)
                    await self.service.failures.success("login-worker:" + key)
                    if delay is None:
                        # 读取快照期间可能已有新的本地提交，先消费唤醒再退出。
                        if wake.is_set():
                            continue
                        return
                except OperationStopped:
                    return
                except SQLAlchemyError as error:
                    await self.service.disable_database(error)
                    return
                except Exception as error:
                    if self.service.failures.attempts("login-worker:" + key) == 0:
                        log_exception(f"[WuwaTappoUID] 登录工作 {key[:8]} 异常", error)
                    checkpoint = self._checkpoints.get(key)
                    failure = await self.service.failures.fail(
                        "login-worker:" + key,
                        "登录工作",
                        type(error).__name__,
                        checkpoint.account_id if checkpoint is not None else "",
                        blocked_delay=900,
                    )
                    delay = max(1, failure.retry_after - time.time())
                if self.service.closing or not self.service.database_ready:
                    return
                try:
                    async with asyncio.timeout(max(0.1, delay)):
                        await wake.wait()
                except TimeoutError:
                    pass
        finally:
            self._workers.pop(key, None)
            self._wake_events.pop(key, None)
            self._external_workers.discard(key)
            self._remote_retries.pop(key, None)

    async def _session_step(self, row: LoginSession) -> float | None:
        checkpoint = self._checkpoints.get(row.id)
        if checkpoint is not None:
            if checkpoint.retry_after > time.time():
                return checkpoint.retry_after - time.time()
            await self.poll_checkpoint_one(checkpoint)
            return max(1, checkpoint.retry_after - time.time()) if row.id in self._checkpoints else 0.1
        if row.external_url:
            if row.external_synced:
                return None
            _, retry_after = self._remote_retries.get(row.id, (0, 0))
            if retry_after > time.time() and row.expires_at > time.time():
                return max(0.1, min(retry_after, row.expires_at) - time.time())
            await self.poll_one(row)
            if row.id in self._checkpoints:
                return 0.1
            _, retry_after = self._remote_retries.get(row.id, (0, 0))
            delay = max(1, retry_after - time.time()) if retry_after else 3
            return max(1, min(delay, row.expires_at - time.time()))
        if row.expires_at <= time.time():
            async with self.service.user_lock(row.owner_id):
                await self.finish_due(await self.get_key(row.id))
            return None
        if not row.submission or row.status not in ("pending", "verifying"):
            return None
        failure_key = "login-local:" + row.id
        if self.service.failures.blocked(failure_key):
            return max(1, row.expires_at - time.time())
        if not self.service.failures.cooldown_ready(failure_key):
            return max(1, min(self.service.failures.retry_after(failure_key), row.expires_at) - time.time())
        await self.poll_local_one(row)
        return 1

    async def create(self, event: Event) -> list[str | bytes]:
        self.service.require_database()
        if not event.WS_BOT_ID:
            raise WuwaError("当前会话不支持自动推送，请在群聊或私聊中使用。")
        use_local = settings.get_config("login_use_local").data
        base = normalize_login_base(settings.get_config("login_public_url").data)
        if not base and use_local:
            host = core_config.get_config("HOST")
            if host in ("0.0.0.0", "::"):
                host = "127.0.0.1"
            if ":" in host and not host.startswith("["):
                host = f"[{host}]"
            base = f"http://{host}:{core_config.get_config('PORT')}"
        address = urlsplit(base)
        # 主机名解析成 http/https 说明协议写错了，例如 http:/host、https//host
        if (
            not base
            or any(ch.isspace() for ch in base)
            or address.scheme not in ("http", "https")
            or not address.hostname
            or address.username
            or address.password
            or address.hostname in ("http", "https")
            or address.query
            or address.fragment
        ):
            raise WuwaError(command_hint("主人尚未配置有效的 HTTP/HTTPS 登录页面地址，请暂用 wt添加token。"))
        owner = identity(event.bot_id, event.user_id)
        async with self.service.user_lock(owner):
            pending = next((item for item in self._checkpoints.values() if item.owner_id == owner), None)
            if pending is not None:
                pending.retry_after = 0
                self.wake_checkpoint(pending.key)
                return ["已取得登录结果，正在等待数据库补写；不会重复登录，请稍后查看机器人通知。"]
            opened = await Store.open_logins(owner)
            if any(row.status == "processing" and row.expires_at > time.time() for row in opened):
                raise WuwaError("登录正在处理，请等待结果。")
            state = secrets.token_urlsafe(32)
            remote = None
            if not use_local:
                remote = await self.network(login_remote.create, self.service.api, base, event.bot_id, event.user_id)
                state = remote.state
            key = session_key(state)
            if remote is not None and await Store.login_session(key) is not None:
                raise DataError("外置登录服务返回了重复会话标识，请稍后重试。")
            async with self.service.subscription(event, "WuwaTappo登录", key) as subscription_id:
                row = LoginSession(
                    id=key,
                    owner_id=owner,
                    platform=event.bot_id,
                    user_id=event.user_id,
                    subscription_id=subscription_id,
                    expires_at=time.time() + LOGIN_TTL,
                )
                if remote is not None:
                    row.expires_at = min(row.expires_at, remote.expires_at / 1000)
                    row.external_url = base
                    row.external_state = state
                    row.external_poll_token = remote.poll_token
                to_revoke: list[LoginSession] = []
                finalized_bound = False
                for old in opened:
                    if old.status == "verifying" and old.bound:
                        if await Store.finish_login(old.id, time.time(), startup=True):
                            finalized_bound = True
                        continue
                    old.status = "revoked"
                    old.message = "该链接已被新的登录链接替代，请使用最新链接。"
                    old.submission = ""
                    old.pending_credential = ""
                    old.external_synced = True
                    old.external_state = ""
                    old.external_poll_token = ""
                    old.external_result_pending = False
                    self._remote_retries.pop(old.id, None)
                    await self._reset_session_failures(old.id)
                    to_revoke.append(old)
                await Store.save(*to_revoke, row)
                for old in opened:
                    if old.id in self._wake_events:
                        self._wake_events[old.id].set()
                if finalized_bound:
                    self.wake_notices()
        if remote is not None:
            self.ensure_worker(key, external=True)
        url = base + "/wuwatappouid/i/" + state
        text = "请在5分钟内登录本人国服账号，请勿转发。绑定机器人设备后，电脑端可能休眠。\n" + url
        if not settings.get_config("login_send_qrcode").data:
            return [text]
        try:
            card = await render_in_thread(render_login, url)
        except Exception as error:
            log_exception("[WuwaTappoUID] 登录二维码绘制失败，发送文字链接", error)
            return [text]
        return [card]

    async def get(self, state: str) -> LoginSession:
        return await self.get_key(session_key(state))

    async def get_key(self, key: str) -> LoginSession:
        self.service.require_database()
        row = await Store.login_session(key)
        if row is None:
            raise WuwaError(command_hint("登录链接无效，请重新发送 wt登录。"))
        return row

    async def finish_due(self, row: LoginSession) -> LoginSession:
        if (
            row.id not in self._processing
            and row.id not in self._checkpoints
            and row.expires_at <= time.time()
            and row.status in ("pending", "processing", "verifying")
        ):
            if await Store.finish_login(row.id, time.time()):
                self.wake_notices()
                saved = await Store.login_session(row.id)
                if saved is None:
                    raise WuwaError(command_hint("登录链接无效，请重新发送 wt登录。"))
                return saved
        return row

    @staticmethod
    def response(row: LoginSession) -> dict:
        return {
            "status": 0 if row.status in ("pending", "processing", "verifying", "success") else 1,
            "msg": row.message,
            "data": {
                "state": row.status,
                "expires_at": int(row.expires_at * 1000),
                "binding_target": f"{row.platform} · {mask_cuid(row.user_id)}",
                **json.loads(row.result),
            },
        }

    async def page_state(self, state: str) -> dict:
        row = await self.get(state)
        async with self.service.user_lock(row.owner_id):
            row = await self.finish_due(await self.get(state))
        if row.external_url:
            raise WuwaError("请使用机器人提供的外置登录链接。")
        result = self.response(row)
        if row.submission and row.status in ("pending", "verifying"):
            result["data"]["state"] = "processing"
            result["msg"] = "登录资料已提交，请返回机器人查看结果。"
        return result

    async def submit(self, state: str, sdk: SdkLogin | None) -> dict:
        row = await self.get(state)
        async with self.service.user_lock(row.owner_id):
            row = await self.finish_due(await self.get(state))
            if row.external_url:
                raise WuwaError("请在外置登录页面完成登录。")
            if row.status not in ("pending", "verifying", "processing", "success"):
                raise WuwaError(row.message or command_hint("登录链接已失效，请重新发送 wt登录。"))
            if row.submission or row.status in ("processing", "success"):
                if row.submission:
                    self.ensure_worker(row.id)
                return {"success": True}
            if row.status == "pending" and sdk is None:
                raise WuwaError("请先登录库洛账号。")
            row.submission = sdk.model_dump_json() if row.status == "pending" else "null"
            await Store.save(row)
        self.ensure_worker(row.id)
        return {"success": True}

    async def complete_key(self, key: str, sdk: SdkLogin | None) -> dict:
        row = await self.get_key(key)
        async with self.service.user_lock(row.owner_id):
            row = await self.finish_due(await self.get_key(key))
            if key in self._checkpoints:
                return self.response(row)
            if row.status not in ("pending", "verifying"):
                return self.response(row)
            self._processing.add(key)
            try:
                if row.status == "pending":
                    if row.submission:
                        sdk = SdkLogin.model_validate_json(row.submission)
                    if sdk is None:
                        raise WuwaError("请先填写手机号和验证码后登录。")
                    row.status = "processing"
                    row.submission = ""
                    await Store.save(row)
                    target = await Account.key_for(row.user_id, row.platform, sdk.cuid, 1)
                    async with self.service.account_lock(target):
                        if row.expires_at <= time.time() or self.service.closing:
                            raise WuwaError(command_hint("登录链接已到期或插件正在重载，请重新发送 wt登录。"))
                        roles = await self.network(self.service.api.login_roles, sdk)
                        role = next(
                            (
                                item
                                for item in roles.items
                                if str(item.playerId).isdigit()
                                and int(item.playerId) > 0
                                and item.serverId == CN_SERVER_ID
                            ),
                            None,
                        )
                        if row.expires_at <= time.time() or self.service.closing:
                            raise WuwaError(command_hint("登录链接已到期或插件正在重载，请重新发送 wt登录。"))
                        account = await Store.account(target)
                        expected = session_key(account.token) if account is not None and account.token else ""

                        async def exchange() -> LoginData:
                            # 名额可能需要等待，真正交换前重新检查链接期限。
                            if row.expires_at <= time.time() or self.service.closing:
                                raise WuwaError(command_hint("登录链接已到期或插件正在重载，请重新发送 wt登录。"))
                            return await self.service.api.exchange_sdk_token(
                                sdk, role, roles.channelId, device_key=target
                            )

                        result = await self.network(exchange)
                        checkpoint = PendingLoginCheckpoint(
                            key=key,
                            owner_id=row.owner_id,
                            account_id=target,
                            cuid=sdk.cuid,
                            expected_digest=expected,
                            token=result.token,
                            device_id=result.device_id or "",
                            login_inactive=result.is_active == 0,
                            sdk=sdk,
                            sdk_expires_at=time.time() + sdk.expires_in if sdk.expires_in > 0 else 0,
                        )
                        self._checkpoints[key] = checkpoint
                        try:
                            checkpoint.token_expires_at = token_expiry(result.expire_time)
                        except DataError as error:
                            checkpoint.expiry_error = str(error)
                        await self._continue_checkpoint(checkpoint)
                else:
                    async with self.service.account_lock(row.account_id):
                        account = await Store.account(row.account_id)
                        if row.bound:
                            # 本会话的绑定事务已提交，重启后只收尾登录结果，不再重建绑定以免覆盖用户后续的切换或解绑。
                            message = row.message or "登录成功，已绑定为当前账号。"
                            checkpoint = PendingLoginCheckpoint(
                                key=key,
                                owner_id=row.owner_id,
                                account_id=row.account_id,
                                cuid=account.cuid if account is not None else "",
                                phase="outcome",
                                outcome_status="success",
                                message=message,
                                result=row.result,
                                notice_text=message + command_hint("\n若宝箱任务未自动恢复，可发送 wt恢复。"),
                            )
                            self._checkpoints[key] = checkpoint
                            await self._continue_checkpoint(checkpoint)
                        elif not row.pending_credential:
                            if (
                                account is not None
                                and account.token
                                and session_key(account.token) == row.token_digest
                                and account.token_state in ("pending", "ready")
                            ):
                                # 兼容 0.1.62 升级前存于 Account 的未绑定待验证会话（原用户刷新可能已标为 ready）。
                                checkpoint = PendingLoginCheckpoint(
                                    key=key,
                                    owner_id=row.owner_id,
                                    account_id=account.id,
                                    cuid=account.cuid,
                                    phase="verify",
                                    expected_digest=row.token_digest,
                                    token=account.token,
                                    token_expires_at=account.token_expires_at,
                                )
                                self._checkpoints[key] = checkpoint
                                await self._continue_checkpoint(checkpoint)
                            else:
                                raise WuwaError(command_hint("本次登录凭据已失效，请重新发送 wt登录。"))
                        else:
                            cred = PendingCredential.model_validate_json(row.pending_credential)
                            if session_key(cred.token) != row.token_digest:
                                raise WuwaError(command_hint("本次登录凭据已失效，请重新发送 wt登录。"))
                            current = session_key(account.token) if account is not None and account.token else ""
                            if current != cred.expected_digest:
                                raise WuwaError(command_hint("本次登录凭据已被更新，请重新发送 wt登录。"))
                            checkpoint = PendingLoginCheckpoint(
                                key=key,
                                owner_id=row.owner_id,
                                account_id=row.account_id,
                                cuid=cred.cuid,
                                phase="verify",
                                expected_digest=cred.expected_digest,
                                token=cred.token,
                                device_id=cred.device_id,
                                login_inactive=cred.login_inactive,
                                sdk=cred.sdk,
                                sdk_expires_at=cred.sdk_expires_at,
                                token_expires_at=cred.token_expires_at,
                            )
                            self._checkpoints[key] = checkpoint
                            await self._continue_checkpoint(checkpoint)
            except (DatabaseWriteTimeout, WriteGateTimeout):
                raise
            except SQLAlchemyError as error:
                await self.service.disable_database(error)
                raise WuwaError(self.service.database_error) from None
            except OperationStopped:
                raise
            except WuwaError as error:
                existing = self._checkpoints.get(key)
                if existing is not None:
                    await self.service.failures.fail(
                        "login-write:" + key,
                        "登录结果补写",
                        self.service.error_detail(error),
                        existing.account_id,
                        limit=1,
                    )
                    existing.retry_after = time.time() + 900
                    return self.response(row)
                checkpoint = PendingLoginCheckpoint(
                    key=key,
                    owner_id=row.owner_id,
                    account_id=row.account_id,
                    cuid="",
                    phase="outcome",
                    outcome_status="failed",
                    message=str(error),
                    notice_text=str(error) + command_hint("\n请重新发送 wt登录。"),
                )
                self._checkpoints[key] = checkpoint
                await self._continue_checkpoint(checkpoint)
            except Exception as error:
                log_exception("[WuwaTappoUID] 网页登录处理异常，已保留当前结果", error)
                checkpoint = self._checkpoints.get(key)
                if checkpoint is None:
                    checkpoint = PendingLoginCheckpoint(
                        key=key,
                        owner_id=row.owner_id,
                        account_id=row.account_id,
                        cuid="",
                        phase="outcome",
                        outcome_status="failed",
                        message=command_hint("登录处理出现异常，请重新发送 wt登录。"),
                        notice_text=command_hint("登录处理出现异常，已记录；请重新发送 wt登录。"),
                    )
                    self._checkpoints[key] = checkpoint
                    await self._continue_checkpoint(checkpoint)
                else:
                    checkpoint.retry_after = time.time() + 900
                    await self.service.failures.fail(
                        "login-write:" + key,
                        "登录结果补写",
                        "登录处理程序异常，已保留结果，仅继续补写。",
                        checkpoint.account_id,
                        limit=1,
                    )
            finally:
                self._processing.discard(key)
        saved = await Store.login_session(key)
        return self.response(saved) if saved is not None else self.response(row)

    async def _continue_checkpoint(self, checkpoint: PendingLoginCheckpoint) -> None:
        key = checkpoint.key
        try:
            row = await Store.login_session(key)
            if row is None or row.status in ("revoked", "expired", "failed", "success"):
                self._checkpoints.pop(key, None)
                return
            token_digest = session_key(checkpoint.token) if checkpoint.token else ""
            if checkpoint.phase == "token":
                saved = await LoginStore.token(
                    key,
                    checkpoint.account_id,
                    checkpoint.cuid,
                    checkpoint.expected_digest,
                    checkpoint.token,
                    checkpoint.sdk,
                    checkpoint.sdk_expires_at,
                    checkpoint.token_expires_at,
                    checkpoint.device_id,
                    checkpoint.login_inactive,
                )
                if not saved:
                    await self._superseded(checkpoint)
                    return
                checkpoint.phase = "verify"
            if checkpoint.phase == "verify":
                current_row = await Store.login_session(key)
                if current_row is None or current_row.status != "verifying" or current_row.token_digest != token_digest:
                    await self._superseded(checkpoint)
                    return
                account = await Store.account(checkpoint.account_id)
                current = session_key(account.token) if account is not None and account.token else ""
                if current != checkpoint.expected_digest:
                    await self._superseded(checkpoint)
                    return
                try:
                    expected = await self.service.api.device.for_account(checkpoint.account_id)
                    info, expiry, activated = await self.network(
                        recover_device,
                        self.service.api,
                        checkpoint.token,
                        checkpoint.cuid,
                        1,
                        device_key=checkpoint.account_id,
                        allow_activate=bool(checkpoint.sdk),
                        login_inactive=checkpoint.login_inactive,
                    )
                    if expiry:
                        checkpoint.token_expires_at = expiry
                        checkpoint.expiry_error = ""
                    checkpoint.activated = activated
                    if checkpoint.sdk and (info.active_device_id == expected or info.device_id == expected):
                        checkpoint.device_id = expected
                    if (
                        str(info.cuid) != checkpoint.cuid
                        or (info.is_domestic is not None and info.is_domestic != 1)
                        or str(info.server_id) not in ("0", CN_SERVER_ID)
                    ):
                        raise DataError("登录结果的账号或区服不一致，本次未建立绑定。")
                except OperationStopped:
                    raise
                except WuwaError as error:
                    checkpoint.outcome_status = (
                        "failed" if isinstance(error, ApiError) and error.is_auth else "verifying"
                    )
                    if isinstance(error, DataError) or (
                        isinstance(error, ApiError) and error.code in (12001, 12003, 12005, 12006, 12009)
                    ):
                        checkpoint.outcome_status = "failed"
                    if checkpoint.outcome_status == "failed" and checkpoint.token:
                        self.service.api.retire_token(checkpoint.token)
                    checkpoint.message = str(error)
                    checkpoint.notice_text = str(error) + (
                        "\n请重新打开原链接，点击继续登录。"
                        if checkpoint.outcome_status == "verifying"
                        else command_hint("\n请重新发送 wt登录。")
                    )
                    checkpoint.phase = "outcome"
                else:
                    checkpoint.info = info
                    checkpoint.phase = "bind"
            if checkpoint.phase == "bind":
                assert checkpoint.info is not None
                bound, old_token = await LoginStore.bind(
                    key, token_digest, checkpoint.info, checkpoint.token_expires_at, checkpoint.device_id
                )
                if not bound:
                    await self._superseded(checkpoint)
                    return
                checkpoint.sdk = None
                if old_token:
                    self.service.api.retire_token(old_token)
                account = await Store.account(checkpoint.account_id)
                # 绑定已提交后先保留最终结果，后续保存失败不重复恢复任务。
                checkpoint.message = "登录成功，已绑定为当前账号。"
                checkpoint.notice_text = checkpoint.message + command_hint("\n任务恢复尚未完成，可发送 wt恢复。")
                checkpoint.result = json.dumps(
                    {
                        "cuid": mask_cuid(account.cuid if account is not None else checkpoint.cuid),
                        "region": "国服",
                        "player_name": checkpoint.info.display_name,
                        "task_note": command_hint("任务恢复尚未完成，可发送 wt恢复。"),
                    },
                    ensure_ascii=False,
                )
                checkpoint.phase = "outcome"
                if account is not None:
                    await self.service.failures.success("renew:" + account.id)
                    try:
                        note = await self.service.resume_after_token(account, checkpoint.info.merge_saved(account.info))
                    except SQLAlchemyError as error:
                        await self.service.disable_database(error)
                        note = (
                            "登录成功，但任务尚未恢复："
                            + self.service.user_reason(error)
                            + command_hint("；可稍后用 wt恢复。")
                        )
                    except (DatabaseWriteTimeout, WriteGateTimeout, WuwaError) as error:
                        note = (
                            "登录成功，但任务尚未恢复："
                            + self.service.user_reason(error)
                            + command_hint("；可稍后用 wt恢复。")
                        )
                    if checkpoint.activated:
                        note += "\n已激活机器人设备，电脑端可能进入休眠。"
                    if checkpoint.expiry_error:
                        note += "\n登录态有效期格式异常，已保留新 token：" + checkpoint.expiry_error
                    note += (
                        command_hint("\n已保存免验证码恢复凭据，掉线时发送 wt恢复 即可。")
                        if account.can_recover(row.owner_id)
                        else "\n本次未启用免验证码恢复。"
                    )
                    checkpoint.result = json.dumps(
                        {
                            "cuid": mask_cuid(account.cuid),
                            "region": "国服",
                            "player_name": checkpoint.info.display_name,
                            "task_note": note,
                        },
                        ensure_ascii=False,
                    )
                    checkpoint.notice_text = checkpoint.message + "\n" + note
                else:
                    checkpoint.notice_text = checkpoint.message
            if checkpoint.phase == "outcome":
                saved = await LoginStore.outcome(
                    key,
                    token_digest,
                    checkpoint.outcome_status,
                    checkpoint.message,
                    checkpoint.result,
                    checkpoint.notice_text,
                    attempt_nonce=checkpoint.attempt_nonce,
                )
                if not saved:
                    await self._superseded(checkpoint)
                    return
                self._checkpoints.pop(key, None)
                await self.service.failures.success("login-write:" + key)
                self.wake_notices()
        except (DatabaseWriteTimeout, WriteGateTimeout) as error:
            checkpoint.attempts += 1
            delay = 900 if checkpoint.attempts >= retry_limit() else (60, 300, 900)[min(checkpoint.attempts - 1, 2)]
            checkpoint.retry_after = time.time() + delay
            await self.service.failures.fail(
                "login-write:" + key,
                "登录结果补写",
                f"阶段 {checkpoint.phase}：{type(error).__name__}；已保留结果，仅补写数据库。",
                checkpoint.account_id,
                limit=1,
            )

    async def _superseded(self, checkpoint: PendingLoginCheckpoint) -> None:
        if checkpoint.token:
            self.service.api.retire_token(checkpoint.token)
        checkpoint.token = ""
        checkpoint.sdk = None
        checkpoint.phase = "outcome"
        checkpoint.outcome_status = "failed"
        checkpoint.message = command_hint("本次登录凭据已被更新，本次未覆盖新登录态，请重新发送 wt登录。")
        checkpoint.result = "{}"
        checkpoint.notice_text = checkpoint.message
        await LoginStore.outcome(checkpoint.key, "", "failed", checkpoint.message, "{}", checkpoint.message)
        self._checkpoints.pop(checkpoint.key, None)
        await self._reset_session_failures(checkpoint.key)
        self.wake_notices()

    async def _reset_session_failures(self, key: str) -> None:
        for prefix in ("login-local:", "login-worker:", "login-write:"):
            await self.service.failures.reset(prefix + key)

    def wake_checkpoint(self, key: str) -> None:
        self.ensure_worker(key)

    def wake_notices(self) -> None:
        self.service.wake_notices()

    def export_checkpoints(self) -> list[JsonValue]:
        return [item.model_dump(mode="json") for item in self._checkpoints.values()]

    def import_checkpoints(self, data: JsonValue) -> None:
        if not isinstance(data, list):
            return
        loaded: dict[str, PendingLoginCheckpoint] = {}
        for value in data:
            try:
                item = PendingLoginCheckpoint.model_validate(value)
            except ValidationError:
                logger.warning("[WuwaTappoUID] 忽略格式不兼容的登录补写快照。")
                continue
            loaded[item.key] = item
        self._checkpoints = loaded

    async def maintain_sessions(self, *, startup: bool = False) -> None:
        protected = tuple(self._processing | self._checkpoints.keys())
        rows = await Store.login_candidates(time.time(), startup=startup, protected_ids=protected)
        for snapshot in rows:
            if self.service.user_lock(snapshot.owner_id).locked():
                continue
            async with self.service.user_lock(snapshot.owner_id):
                if snapshot.id in self._processing or snapshot.id in self._checkpoints:
                    continue
                if await Store.finish_login(snapshot.id, time.time(), startup=startup):
                    await self._reset_session_failures(snapshot.id)
                    self.wake_notices()
                if await Store.cleanup_login(snapshot.id, time.time()):
                    await self._reset_session_failures(snapshot.id)
        for snapshot in await Store.login_cleanup_candidates(time.time()):
            async with self.service.user_lock(snapshot.owner_id):
                if snapshot.id not in self._checkpoints and await Store.cleanup_login(snapshot.id, time.time()):
                    await self._reset_session_failures(snapshot.id)

    async def poll_checkpoint_one(self, checkpoint: PendingLoginCheckpoint) -> None:
        if self.service.user_lock(checkpoint.owner_id).locked():
            return
        if self.service.account_lock(checkpoint.account_id).locked():
            return
        async with self.service.user_lock(checkpoint.owner_id):
            async with self.service.account_lock(checkpoint.account_id):
                try:
                    await self._continue_checkpoint(checkpoint)
                except (SQLAlchemyError, OperationStopped):
                    raise
                except Exception as error:
                    if self.service.failures.attempts("login-write:" + checkpoint.key) == 0:
                        log_exception("[WuwaTappoUID] 登录补写出现程序异常，已保留结果", error)
                    checkpoint.retry_after = time.time() + 900
                    await self.service.failures.fail(
                        "login-write:" + checkpoint.key,
                        "登录结果补写",
                        self.service.error_detail(error),
                        checkpoint.account_id,
                        limit=1,
                    )

    async def poll_local_one(self, snapshot: LoginSession) -> None:
        failure_key = "login-local:" + snapshot.id
        if not self.service.failures.allows(failure_key) or self.service.user_lock(snapshot.owner_id).locked():
            return
        try:
            await self.complete_key(snapshot.id, None)
            await self.service.failures.success(failure_key)
            self.wake_notices()
        except (SQLAlchemyError, OperationStopped):
            raise
        except Exception as error:
            write_timeout = isinstance(error, (DatabaseWriteTimeout, WriteGateTimeout))
            if (
                not write_timeout
                and not isinstance(error, WuwaError)
                and self.service.failures.attempts(failure_key) == 0
            ):
                log_exception("[WuwaTappoUID] 本地登录会话处理异常", error)
            phase = "本地登录写入超时" if write_timeout else "本地登录会话处理"
            detail = f"{snapshot.platform} 用户 {mask_cuid(snapshot.user_id)}：{self.service.error_detail(error)}"
            await self.service.failures.fail(failure_key, phase, detail, snapshot.account_id)

    async def poll_one(self, snapshot: LoginSession) -> None:
        # 本地回调或另一轮认证持有用户锁时，不启动第二次认证。
        if self.service.user_lock(snapshot.owner_id).locked():
            return
        attempts, retry_after = self._remote_retries.get(snapshot.id, (0, 0))
        if snapshot.expires_at > time.time() and retry_after > time.time():
            return
        try:
            row = await self.get_key(snapshot.id)
            if row.external_synced or not row.external_poll_token:
                self._remote_retries.pop(row.id, None)
                return
            if row.id in self._checkpoints:
                return
            if row.expires_at <= time.time():
                async with self.service.user_lock(row.owner_id):
                    row = await self.finish_due(await self.get_key(row.id))
                    if row.id in self._checkpoints:
                        return
                    # 链接过期停止通信；已经成功的绑定和保存的 token 保留。
                    await LoginStore.expire_external(row.id, time.time())
                self._remote_retries.pop(row.id, None)
                return
            if row.status == "processing":
                return
            if row.status in ("pending", "verifying") and not row.external_result_pending:
                data = await self.network(login_remote.poll, self.service.api, row)
                if not data.submitted:
                    self._remote_retries.pop(row.id, None)
                    return
                result = await self.complete_key(row.id, data.login)
                row = await Store.login_session(row.id)
                if row is None or row.id in self._checkpoints or row.external_synced or not row.external_poll_token:
                    return
                self.wake_notices()
            else:
                result = self.response(row)
            await self.network(login_remote.confirm, self.service.api, row, result)
            async with self.service.user_lock(row.owner_id):
                if row.id not in self._checkpoints:
                    await LoginStore.confirm_external(row)
            self._remote_retries.pop(row.id, None)
        except (SQLAlchemyError, OperationStopped):
            raise
        except Exception as error:
            async with self.service.user_lock(snapshot.owner_id):
                row = await Store.login_session(snapshot.id)
                if row is None or row.id in self._checkpoints:
                    return
                if row.external_synced:
                    self._remote_retries.pop(row.id, None)
                    return
                if row.expires_at <= time.time():
                    # 正常到期不触发后台故障告警，也不撤销已完成的账号绑定。
                    await self.finish_due(row)
                    await LoginStore.expire_external(row.id, time.time())
                    self._remote_retries.pop(row.id, None)
                    return
            detail = self.service.error_detail(error)
            if attempts == 0:
                if isinstance(error, WuwaError):
                    logger.warning(f"[WuwaTappoUID] 外置登录通信失败，将在链接有效期内退避重试：{detail}")
                else:
                    log_exception("[WuwaTappoUID] 外置登录轮询出现程序异常，将在链接有效期内退避重试", error)
            delay = (3, 6, 12, 24, 30)[min(attempts, 4)]
            self._remote_retries[row.id] = (attempts + 1, time.time() + delay)
