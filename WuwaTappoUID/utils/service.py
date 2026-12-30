"""账号锁、定时宝箱任务、开箱流水与通知提交。"""

import asyncio
import json
import time
from collections import OrderedDict
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import AsyncExitStack, asynccontextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import TYPE_CHECKING, Literal, overload
from uuid import uuid4

from gsuid_core.aps import scheduler
from gsuid_core.logger import logger
from gsuid_core.models import Event, Message
from gsuid_core.subscribe import gs_subscribe
from gsuid_core.utils.database.base_models import DatabaseWriteTimeout
from gsuid_core.utils.database.write_gate import WriteGateTimeout
from pydantic import BaseModel, JsonValue, ValidationError
from sqlalchemy.exc import DBAPIError, SQLAlchemyError

from . import nightly, notifications, synthesis_service
from .api import WuwaAPI, background_task, with_read_cache
from .backpack import BagFilter
from .cards import Cards, ResultContext
from .command_text import command_hint, command_prefix
from .database import (
    Account,
    AccountLink,
    Binding,
    ChestRecord,
    ChestTask,
    Notice,
    Store,
    SynthesisRecord,
    identity,
    new_id,
)
from .devices import ACTIVATED, EXTERNAL, activation_note, recover_device
from .diagnostics import Diagnostics, MeasuredLock, log_exception, measure
from .failures import Failures
from .formatting import account_text, counts, date_text, mask_cuid, remaining_text, task_text
from .history import HistoryArchive
from .lifecycle import tracked_method
from .notifications import CachedNoticeImage, NoticeSendGate
from .render_common import Progress
from .resources import Resources
from .schema import (
    AUTO_CLICKS,
    CHEST_CLICK_COST,
    CHEST_COOLDOWN,
    CN_SERVER_ID,
    CODE_OK,
    INACTIVE_RETENTION_DAYS,
    NET_SERVER_IDS,
    RENEW_WINDOW,
    SIDE_NAMES,
    TOKEN_EXPIRED_MESSAGE,
    TOKEN_LIFETIME,
    TOKEN_RENEW_BLOCKED_RETRY,
    TOKEN_RENEW_RETRY,
    TOKEN_RENEW_WINDOW,
    ApiError,
    AuthenticationError,
    ClicksUnavailable,
    DatabaseSchemaError,
    DataError,
    DeviceRequired,
    Expired,
    Item,
    LoginData,
    MaintenanceError,
    NetworkError,
    OpenResult,
    OperationStopped,
    SdkLogin,
    Side,
    UpstreamUnavailableError,
    UserInfo,
    WuwaError,
    token_expiry,
)
from .settings import chest_task_hours, max_click_increment, record_retention_days, retry_limit, settings
from .statistics import CHINA, ChestStatistics, StatisticsPeriod
from .subscription import (
    DEFAULT_THRESHOLD,
    MAX_SUBSCRIBE_ROLES,
    UNSUBSCRIBED_MAX_BATCH,
    SubscriptionOptions,
    effective_threshold,
    parse_role_ids,
    short_role_names,
)
from .synthesis import SynthesisOptions

if TYPE_CHECKING:
    from .lifecycle import RuntimeOwner


class PendingOpen(BaseModel):
    id: str
    account_id: str
    run_id: str
    subscription_id: int
    side: str
    created_at: float
    before_info: str
    result: str
    supplement: str
    info_json: str
    verified_at: float

    def to_record(self) -> ChestRecord:
        return ChestRecord(
            id=self.id,
            account_id=self.account_id,
            run_id=self.run_id,
            subscription_id=self.subscription_id,
            side=self.side,
            created_at=self.created_at,
            state="success",
            before_info=self.before_info,
            result=self.result,
            supplement=self.supplement,
        )


class PendingSynthesis(BaseModel):
    id: str
    run_id: str
    account_id: str
    created_at: float
    mode: str
    material_ids: str
    before_quantity: int
    after_quantity: int | None = None
    state: str = "success"
    result: str = ""
    error: str = ""

    def to_record(self) -> SynthesisRecord:
        return SynthesisRecord(
            id=self.id,
            run_id=self.run_id,
            account_id=self.account_id,
            created_at=self.created_at,
            mode=self.mode,
            material_ids=self.material_ids,
            before_quantity=self.before_quantity,
            after_quantity=self.after_quantity,
            state=self.state,
            result=self.result,
            error=self.error,
        )


class PendingWrites(BaseModel):
    opens: list[PendingOpen] = []
    synthesis: list[PendingSynthesis] = []


class Service:
    runtime: "RuntimeOwner"

    def __init__(self, api: WuwaAPI, resources: Resources) -> None:
        self.api = api
        self.resources = resources
        self.cards = Cards(api, resources)
        self.failures = Failures(resources.root)
        self.diagnostics = Diagnostics()
        self._accounts: dict[str, asyncio.Lock] = {}
        self._users: dict[str, asyncio.Lock] = {}
        self._heavy_users: dict[str, str] = {}
        self._heavy_accounts: dict[str, str] = {}
        self._push_lock = asyncio.Lock()
        self.subscription_lock = asyncio.Lock()
        self._notice_again = False
        self._notice_sends: dict[int, NoticeSendGate] = {}
        self._notice_images: OrderedDict[str, CachedNoticeImage] = OrderedDict()
        self._notice_image_bytes = 0
        self._pending_submitted_notices: set[str] = set()
        self._notice_timeouts: dict[str, int] = {}
        self._pending_opens: dict[str, list[PendingOpen]] = {}
        self._pending_synthesis: dict[str, PendingSynthesis] = {}
        self._pending_path = resources.root / "pending-writes.json"
        self._pending_write_lock = asyncio.Lock()
        self._archive_days: int | None = None
        self._archive_next = 0.0
        self.closing = False
        self.database_ready = False
        self.database_error = "插件尚未完成数据库初始化，请稍后重试。"
        self.api.on_upstream_recovered = self._on_upstream_recovered
        self.api.on_upstream_prolonged_outage = self._on_upstream_prolonged_outage

    def _on_upstream_recovered(self) -> None:
        self.failures.wake_upstream_recovery()
        self.failures.resolve_sync("upstream")
        self.wake_notices(1)

    async def _on_upstream_prolonged_outage(self, seconds: float, detail: str) -> None:
        mins = max(1, round(seconds / 60))
        await self.failures.fail(
            "upstream",
            "官方接口连接",
            f"已持续无响应约 {mins} 分钟（{detail}）；自动开箱与待发结果图已自动退避，恢复后无缝继续。",
            limit=1,
            blocked_delay=1800,
        )

    def require_database(self) -> None:
        if not self.database_ready:
            raise WuwaError(self.database_error)

    def wake_notices(self, delay: float = 0) -> None:
        if self.closing or not self.runtime.active:
            return
        if self._push_lock.locked():
            self._notice_again = True
            return
        job = scheduler.get_job("WuwaTappoUID:notice")
        if job is not None:
            job.modify(next_run_time=datetime.fromtimestamp(time.time() + delay, timezone.utc))

    @asynccontextmanager
    async def subscription(self, event: Event, name: str, uid: str) -> AsyncIterator[int]:
        if not event.WS_BOT_ID:
            raise WuwaError("当前会话不支持自动推送，请在群聊或私聊中使用。")
        async with self.subscription_lock:
            await gs_subscribe.add_subscribe("single", name, event, uid=uid)
            subscriptions = await gs_subscribe.get_subscribe(name, uid=uid)
            try:
                if len(subscriptions) != 1:
                    raise DataError("推送订阅未能唯一保存，未启动操作。")
                yield subscriptions[0].id
            except (Exception, asyncio.CancelledError):
                # 保存失败时回收孤立路由；保存成功的路由仍有表引用。
                try:
                    await Store.cleanup_subscriptions([sub.id for sub in subscriptions])
                except (SQLAlchemyError, DatabaseWriteTimeout, WriteGateTimeout):
                    logger.error("[WuwaTappoUID] 新建订阅回收失败，后台将重新检查孤立路由。", exc_info=False)
                raise

    async def cleanup_subscriptions(self) -> None:
        protected = {item.subscription_id for items in self._pending_opens.values() for item in items}
        async with self.subscription_lock:
            await Store.cleanup_subscriptions(protected_ids=protected)

    async def pause_invalid_route(self, task: ChestTask) -> bool:
        sub = await Store.subscription(task.subscription_id)
        if sub is not None and sub.WS_BOT_ID:
            return False
        if task.status == "active":
            task.status = "paused"
            task.pause_reason = "route"
            task.paused_at = None
            task.next_check = task.expires_at
            await Store.save(task)
            self.schedule(task)
        await self.failures.fail(
            f"route:{task.subscription_id}",
            "通知路由失效",
            command_hint("自动开箱已暂停，请由原用户发送 wt恢复 重建路由。"),
            task.account_id,
            limit=1,
        )
        return True

    async def disable_database(self, error: SQLAlchemyError | DatabaseSchemaError) -> None:
        message = "插件数据库初始化或操作失败，后台任务已停止；请更新插件并重启 GsCore。"
        if self.database_error == message:
            return
        self.database_ready = False
        self.database_error = message
        if self.runtime.active:
            for job in scheduler.get_jobs():
                if job.id.startswith("WuwaTappoUID:chest:") or job.id == "WuwaTappoUID:notice":
                    job.remove()
        # 不输出 ORM SQL 或绑定参数，其中可能含 token。
        detail = (
            str(error.orig)
            if isinstance(error, DBAPIError)
            else str(error)
            if isinstance(error, DatabaseSchemaError)
            else type(error).__name__
        )
        logger.error(f"[WuwaTappoUID] {message} {type(error).__name__}：{detail}", exc_info=False)
        await self.failures.fail("database", "数据库故障", detail, limit=1)

    @staticmethod
    def error_detail(error: Exception) -> str:
        if isinstance(error, (ApiError, NetworkError, MaintenanceError)):
            return error.details
        return str(error) if isinstance(error, WuwaError) else type(error).__name__

    @staticmethod
    def user_reason(error: Exception) -> str:
        if isinstance(error, NetworkError):
            return "库洛桌宠接口响应超时，请稍后再试。"
        if isinstance(error, WuwaError):
            return str(error)
        return "内部处理异常"

    async def task_failure(self, task: ChestTask, error: Exception) -> None:
        if task.status not in ("active", "paused"):
            return
        failure = await self.failures.fail(
            "check:" + task.account_id,
            "自动开箱",
            self.error_detail(error),
            task.account_id,
        )
        if failure.blocked:
            prev = (task.status, task.pause_reason, task.paused_at, task.next_check)
            task.status = "paused"
            task.pause_reason = "failure"
            if task.paused_at is None:
                task.paused_at = time.time()
            task.next_check = task.expires_at
            try:
                await Store.save(
                    task,
                    Notice(
                        subscription_id=task.subscription_id,
                        account_id=task.account_id,
                        text=(
                            f"自动开箱连续异常，已暂停（剩余时长已冻结）：{self.user_reason(error)}\n"
                            f"可发送 {command_prefix()}恢复 重试。"
                        ),
                    ),
                )
            except (DatabaseWriteTimeout, WriteGateTimeout):
                task.status, task.pause_reason, task.paused_at, task.next_check = prev
                raise
            self.unschedule(task.account_id)
        else:
            await Store.save(task)

    def account_lock(self, key: str) -> asyncio.Lock:
        # 不同用户的凭据各自保存，但实际操作的仍是同一个游戏账号。
        game_key = ":".join(key.rsplit(":", 2)[-2:])
        return self._accounts.setdefault(game_key, MeasuredLock("account-lock"))

    def user_lock(self, key: str) -> asyncio.Lock:
        return self._users.setdefault(key, MeasuredLock("user-lock"))

    def prune_idle_locks(self) -> None:
        for table in (self._accounts, self._users):
            if len(table) <= 256:
                continue
            for key in [k for k, lock in table.items() if not lock.locked() and not getattr(lock, "_waiters", None)]:
                table.pop(key, None)

    @asynccontextmanager
    async def heavy_operation(
        self,
        event: Event,
        name: str,
        on_started: Callable[[], Awaitable[None]] | None = None,
        *,
        request_scope: AsyncExitStack,
    ) -> AsyncIterator[tuple[Binding, Account]]:
        owner_id = identity(event.bot_id, event.user_id)
        busy = self._heavy_users.get(owner_id)
        if busy is not None:
            raise WuwaError(f"已有{busy}请求正在处理，请等待本轮结果。")
        self._heavy_users[owner_id] = name
        # 请求范围包括绘图和回复；互斥锁仅覆盖下方的数据操作。
        request_scope.callback(self._heavy_users.pop, owner_id, None)
        async with self.user_lock(owner_id):
            binding, account = await self.bound(event)
            busy = self._heavy_accounts.get(account.id)
            if busy is not None:
                raise WuwaError(f"该账号正在{busy}，请等待本轮结果。")
            self._heavy_accounts[account.id] = name
            request_scope.callback(self._heavy_accounts.pop, account.id, None)
            async with self.account_lock(account.id):
                if on_started is not None:
                    await on_started()
                yield binding, account

    async def user_binding(self, event: Event) -> Binding:
        binding = await Store.binding(identity(event.bot_id, event.user_id))
        if binding is None:
            raise WuwaError(command_hint("请先发送 wt登录 或 wt添加token TOKEN（海外账号加上海外）。"))
        return binding

    async def bound(self, event: Event, *, allow_expired: bool = False) -> tuple[Binding, Account]:
        binding = await self.user_binding(event)
        account = await Store.account(binding.account_id)
        if account is None or (account.user_id, account.bot_id) != (event.user_id, event.bot_id):
            raise WuwaError("绑定的账号数据缺失，请重新绑定。")
        if account.token_state == "expired" and not allow_expired:
            raise AuthenticationError(self.expired_message(account, binding.id))
        if account.token_state == "recovering" and not allow_expired:
            raise AuthenticationError(command_hint("新登录凭据已保存，尚待验证；请发送 wt恢复 继续验证。"))
        return binding, account

    @staticmethod
    def expired_message(account: Account, owner_id: str) -> str:
        if account.can_recover(owner_id):
            hint = command_hint("登录态已失效，发送 wt恢复 可尝试免验证码重登，其他设备可能进入休眠。")
            if account.sdk_expires_at > time.time():
                return hint + f"\nSDK 预计有效至 {date_text(account.sdk_expires_at)}。"
            return hint + "\n已保存恢复凭据，以服务端验证为准。"
        return command_hint(TOKEN_EXPIRED_MESSAGE)

    async def authentication_message(self, event: Event, error: AuthenticationError) -> str:
        binding = await Store.binding(identity(event.bot_id, event.user_id))
        if binding is not None:
            account = await Store.account(binding.account_id)
            if account is not None and account.token_state == "expired":
                return self.expired_message(account, binding.id)
        return str(error)

    async def expire_account(self, account: Account, *, notify: bool = True) -> None:
        """已确认 token 失效；只通知一次，更新有效 token 后恢复鉴权暂停的任务。"""
        was_expired = account.token_state == "expired"
        account.token_state = "expired"
        account.device_sleeping = False
        task = await Store.task(account.id)
        was_active = False
        if task is not None and task.status in ("active", "paused"):
            was_active = task.status == "active"
            if was_active or task.pause_reason == "device":
                task.status = "paused"
                task.pause_reason = "auth"
                task.next_check = task.expires_at
            rows = [account, task]
            if notify:
                reminder = nightly.login_notice(task, account)
                if reminder:
                    rows.append(reminder)
                elif not was_expired and not nightly.eligible(task):
                    rows.append(
                        Notice(
                            subscription_id=task.subscription_id,
                            account_id=account.id,
                            text=self.expired_message(account, task.owner_id) + "\n任务维持原暂停状态。",
                        )
                    )
                elif not was_expired and account.can_recover(task.owner_id):
                    notice = await nightly.pause_notice(
                        task, account, self.expired_message(account, task.owner_id) + "\n自动开箱已暂停。"
                    )
                    if notice:
                        rows.append(notice)
            await Store.save(*rows)
            self.schedule(task)
        elif not was_expired:
            notices: list[Notice] = []
            if notify:
                # 没有运行中的任务时，只在有待判 NEW 的结果要留到登录恢复后才说明一次。
                waiting = sorted(
                    {
                        notice.subscription_id
                        for notice in await Store.notices(account.id)
                        if notice.record_ids and not notice.new_checked
                    }
                )
                message = self.expired_message(account, task.owner_id if task is not None else "")
                notices = [
                    Notice(
                        subscription_id=subscription_id,
                        account_id=account.id,
                        text=f"{message}\n未发送的开箱结果将在登录恢复后补发。",
                    )
                    for subscription_id in waiting
                ]
            await Store.save(account, *notices)

        self.api.retire_token(account.token)
        if was_active:
            try:
                await self.queue_results(account.id, force=True, reason="任务中断，汇总已开结果")
            except (DatabaseWriteTimeout, WriteGateTimeout) as error:
                logger.warning(
                    f"[WuwaTappoUID] 鉴权暂停后暂未能入队开箱汇总，将由后台巡检补发：{self.error_detail(error)}"
                )

    async def account_notice(self, account: Account, text: str) -> None:
        task = await Store.task(account.id)
        if task is not None and task.status in ("active", "paused"):
            await Store.save(Notice(subscription_id=task.subscription_id, account_id=account.id, text=text))

    async def account_reply(self, account: Account, task: ChestTask | None, event: Event) -> list[str | bytes]:
        try:
            image = await self.cards.account_summary(account, task, event)
        except SQLAlchemyError:
            raise
        except Exception as error:
            log_exception("[WuwaTappoUID] 账号数据已取得，图片绘制失败，返回文字", error)
        else:
            return [image]
        info = UserInfo.parse_saved(account.info)
        if info is None:
            return ["账号数据已取得，图片暂不可用。\n" + task_text(task)]
        summary = account_text(info, account.domestic)
        return ["账号数据已取得，图片暂不可用。\n" + summary + "\n" + task_text(task)]

    @staticmethod
    def _apply_saved_account(account: Account, saved: Account) -> None:
        account.token = saved.token
        account.subscribed = saved.subscribed
        account.subscribe_threshold = saved.subscribe_threshold
        account.subscribe_roles = saved.subscribe_roles
        account.subscribe_role_names = saved.subscribe_role_names
        account.token_expires_at = saved.token_expires_at
        account.token_renew_after = saved.token_renew_after
        account.token_state = saved.token_state
        account.device_id = saved.device_id
        account.device_sleeping = saved.device_sleeping
        account.token_source = saved.token_source
        account.renew_unsupported = saved.renew_unsupported
        account.pending_login = saved.pending_login
        account.sdk_token = saved.sdk_token
        account.sdk_openid = saved.sdk_openid
        account.sdk_username = saved.sdk_username
        account.sdk_expires_at = saved.sdk_expires_at
        account.sdk_owner_id = saved.sdk_owner_id
        account.info = saved.info
        account.bag_snapshot = saved.bag_snapshot
        account.verified_at = saved.verified_at

    @staticmethod
    def _ensure_token_usable(account: Account) -> None:
        if account.token_state == "expired":
            raise AuthenticationError(command_hint(TOKEN_EXPIRED_MESSAGE))
        if account.token_state == "recovering":
            raise AuthenticationError(command_hint("新登录凭据已保存，尚待验证；请发送 wt恢复 继续验证。"))

    async def _local_or_refresh(self, account: Account, *, touch_activity: bool = False) -> UserInfo:
        saved = await Store.account(account.id)
        if saved is None:
            raise WuwaError("绑定的账号数据缺失，请重新绑定。")
        self._apply_saved_account(account, saved)
        self._ensure_token_usable(account)
        info = UserInfo.parse_saved(account.info)
        if info is not None:
            now = time.time()
            if touch_activity and now - account.verified_at > 86400:
                account.verified_at = now
                await Store.touch_account(account.id, now)
            return info
        return await self.refresh(account, fresh=True, force_remote=True)

    async def mark_sleeping(self, account: Account) -> None:
        account.device_sleeping = True
        account.token_renew_after = time.time() + TOKEN_RENEW_BLOCKED_RETRY
        await Store.save(account)

    async def _pause_device(self, account: Account, task: ChestTask, reason: str) -> None:
        task.status = "paused"
        task.pause_reason = "device"
        task.next_check = task.expires_at
        notice = await nightly.pause_notice(task, account, "自动开箱已暂停。" + reason)
        if notice:
            await Store.save(task, notice)
        else:
            await Store.save(task)

    @staticmethod
    def _device_hint(account: Account) -> str:
        if account.can_migrate(identity(account.bot_id, account.user_id)):
            return command_hint("请发送 wt恢复 将旧登录升级为机器人独立设备，电脑端可能进入休眠。")
        if not account.domestic:
            return "海外导入会话请在原设备激活或补足点击后再恢复。"
        return command_hint(EXTERNAL)

    async def _activate_session(self, account: Account) -> UserInfo:
        """已持有账号锁。只切换当前插件会话，不触碰外部设备，也不重新交换 token。"""
        if not account.plugin_device:
            raise WuwaError(self._device_hint(account))
        try:
            info, deadline, activated = await recover_device(
                self.api,
                account.token,
                account.cuid,
                account.domestic,
                device_key=account.id,
                device_id=account.device_id,
            )
        except ApiError as error:
            if error.is_auth:
                await self.expire_account(account)
                raise AuthenticationError(command_hint(TOKEN_EXPIRED_MESSAGE)) from None
            raise
        if deadline:
            account.token_expires_at = deadline
            account.renew_unsupported = False
        account.token_renew_after = 0
        account.device_sleeping = False
        info = info.merge_saved(account.info)
        account.info = info.model_dump_json()
        account.verified_at = time.time()
        await Store.save(account)
        if activated:
            activation_note.set(ACTIVATED)
        return info

    @overload
    async def command_read(self, account: Account, *, bag: Literal[True]) -> list[Item]: ...

    @overload
    async def command_read(self, account: Account, *, bag: Literal[False] = False) -> UserInfo: ...

    async def command_read(self, account: Account, *, bag: bool = False) -> UserInfo | list[Item]:
        """仅重试命令的前置读请求。已提交操作的结果回读永远不重放写入。"""
        try:
            if bag:
                await self._local_or_refresh(account, touch_activity=True)
                return await self.read_bag(account)
            return await self.refresh(account, fresh=True)
        except ApiError as error:
            if not error.is_device_sleep:
                raise
            rule = await Store.recovery_rule(identity(account.bot_id, account.user_id), account.id)
            if not (rule and rule.immediate and account.plugin_device):
                raise
        info = await self._activate_session(account)
        return await self.read_bag(account, fresh=True) if bag else info

    async def refresh(self, account: Account, *, fresh: bool = False, force_remote: bool = False) -> UserInfo:
        # 调用方进入账号锁前可能已读取绑定，锁内以数据库中最新 token 和本地快照为准。
        saved = await Store.account(account.id)
        if saved is None:
            raise WuwaError("绑定的账号数据缺失，请重新绑定。")
        self._apply_saved_account(account, saved)
        self._ensure_token_usable(account)
        try:
            info = await self.api.me(account.token, fresh=fresh)
        except ApiError as error:
            if error.is_device_sleep:
                await self.mark_sleeping(account)
            if not error.is_auth:
                raise
            await self.expire_account(account)
            raise AuthenticationError(command_hint(TOKEN_EXPIRED_MESSAGE)) from None
        if str(info.cuid) != account.cuid:
            raise DataError("服务端返回的 CUID 与绑定账号不一致，已停止本次操作。")
        if info.is_domestic is not None and info.is_domestic != account.domestic:
            raise DataError("服务端返回的区服与绑定账号不一致，已停止本次操作。")
        if not force_remote:
            info = info.merge_saved(account.info)
        account.info = info.model_dump_json()
        account.verified_at = time.time()
        account.token_state = "ready"
        account.device_sleeping = False
        await Store.save(account)
        await self.renew_token_if_needed(account)
        return info

    async def renew_token_if_needed(self, account: Account) -> None:
        now = time.time()
        failure_key = "renew:" + account.id
        if not self.failures.cooldown_ready(failure_key) or not self.failures.network_ready(failure_key):
            return
        if account.renew_unsupported or account.token_renew_after > now:
            return
        if account.token_expires_at and account.token_expires_at - now >= TOKEN_RENEW_WINDOW:
            return
        try:
            try:
                expires_at = await self.api.renew_token(account.token)
            except ApiError as error:
                if not (error.is_auth or error.is_ambiguous_auth):
                    raise
                # 续期被拒绝时，旧会话仍可能可用。不能调用 refresh，否则会递归续期。
                current = await self.api.me(account.token, fresh=True)
                if str(current.cuid) != account.cuid or current.is_domestic not in (None, account.domestic):
                    raise DataError("续期复核账号不一致，未更新登录态。")
                # 已绑定设备的会话续期失败只延后，不把它当成待迁移旧凭据。
                if account.device_id or current.device_id:
                    account.token_renew_after = now + TOKEN_RENEW_BLOCKED_RETRY
                    account.device_sleeping = False
                    await Store.save(account)
                    await self.failures.success(failure_key)
                    return
                account.renew_unsupported = True
                account.device_sleeping = False
                task = await Store.task(account.id)
                rows: list[Account | ChestTask | Notice] = [account]
                if task and nightly.eligible(task):
                    hint = "当前登录仍可使用，续期被拒绝。" + command_hint(
                        "请发送 wt恢复 更新登录。"
                        if account.can_recover(task.owner_id)
                        else "请发送 wt登录 或更新 token。"
                    )
                    notice = await nightly.pause_notice(task, account, hint)
                    rows.append(task)
                    if notice:
                        rows.append(notice)
                await Store.save(*rows)
                await self.failures.success(failure_key)
                return
            if expires_at is not None and expires_at <= now:
                raise DataError("token 续期返回的有效期未推进，原会话已保留。")
        except (MaintenanceError, OperationStopped):
            raise
        except UpstreamUnavailableError as error:
            await self.failures.record_network_backoff(
                failure_key, "后台token续期", error.details, account.id, quiet=True
            )
            return
        except NetworkError as error:
            await self.failures.record_network_backoff(
                failure_key, "后台token续期", self.error_detail(error), account.id
            )
            return
        except WuwaError as error:
            if isinstance(error, ApiError) and error.is_device_sleep:
                await self.mark_sleeping(account)
                await self.failures.success(failure_key)
                return
            if isinstance(error, ApiError) and error.is_auth:
                await self.expire_account(account)
                await self.failures.reset(failure_key)
                raise AuthenticationError(command_hint(TOKEN_EXPIRED_MESSAGE)) from None
            if isinstance(error, ApiError) and error.code == 10014:
                return
            reason = self.error_detail(error)
            await self.failures.fail(
                failure_key,
                "后台token续期",
                reason,
                account.id,
                delay=TOKEN_RENEW_RETRY,
                blocked_delay=TOKEN_RENEW_BLOCKED_RETRY,
            )
            return
        account.device_sleeping = False
        account.token_expires_at = expires_at if expires_at is not None else now + TOKEN_LIFETIME
        remaining = account.token_expires_at - now
        account.token_renew_after = (
            now + min(TOKEN_RENEW_BLOCKED_RETRY, max(60.0, remaining / 2)) if remaining < TOKEN_RENEW_WINDOW else 0
        )
        await Store.save(account)
        await self.failures.success(failure_key)
        logger.info(
            f"[WuwaTappoUID] CUID {mask_cuid(account.cuid)}："
            f"原 token 续期成功，有效期至 {date_text(account.token_expires_at)}，未重新登录。"
        )

    async def resume_after_token(self, account: Account, info: UserInfo) -> str:
        """调用方持有账号锁；只恢复因鉴权失效或设备休眠暂停的有效任务。"""
        task = await Store.task(account.id)
        if task is None or task.status not in ("active", "paused"):
            return command_hint("发送 wt宝箱 可开启自动开箱。")
        if task.remaining() <= 0:
            await self.finish(task, "expired", "本轮已到期", notify=False)
            return command_hint("原宝箱任务已到期，发送 wt宝箱 可开启新一轮。")
        if task.xw_login_notice and (account.can_recover(task.owner_id) or task.pause_reason in ("auth", "device")):
            task.xw_login_notice = ""
            await Store.save(task)
        if task.status == "active":
            if task.recovery_pending:
                task.recovery_pending = False
                await Store.save(task)
            return "宝箱任务继续运行。"
        if task.pause_reason not in ("auth", "device"):
            return command_hint("宝箱任务保持暂停，可用 wt恢复 操作。")
        # 暂停瞬间若开箱流水或结果入队曾超时，恢复为 active 前先补写再入队，避免余量继续滞留。
        await self._flush_pending_opens(account.id, task)
        await self.queue_results(account.id, force=True, reason="任务中断，汇总已开结果")
        if task.paused_at is not None:
            task.expires_at += max(0.0, time.time() - task.paused_at)
        task.paused_at = None
        task.status = "active"
        task.recovery_pending = False
        task.pause_reason = ""
        task.next_check = self.next_wakeup(task, info)
        await self.failures.reset_account(account.id)
        await Store.save(task)
        self.schedule(task)
        return "宝箱任务已自动恢复，继续剩余有效期。"

    async def bind_token(self, event: Event, token: str, domestic: int | None = None) -> list[str | bytes]:
        owner = identity(event.bot_id, event.user_id)
        async with self.user_lock(owner):
            try:
                info = await self.api.me(token, fresh=True)
            except ApiError as error:
                if error.is_device_sleep:
                    raise WuwaError("外部设备休眠，无法核实账号。请先在原设备激活，再重新添加。") from None
                raise
            saved_token = False
            try:
                cuid = str(info.cuid)
                if domestic is None:
                    domestic = info.is_domestic
                    if domestic is None:
                        domestic = 0 if str(info.server_id) in NET_SERVER_IDS else 1
                if info.is_domestic is not None and info.is_domestic != domestic:
                    raise WuwaError("token所属区服与指定区服不同，本次未保存；请指定正确区服。")
                if info.is_domestic is None and str(info.server_id) in NET_SERVER_IDS and domestic == 1:
                    raise WuwaError("token属于海外区服，与指定区服不同，本次未保存；请指定正确区服。")
                if info.is_domestic is None and str(info.server_id) == CN_SERVER_ID and domestic == 0:
                    raise WuwaError("token属于国服，与指定区服不同，本次未保存；请指定正确区服。")
                target = await Account.key_for(event.user_id, event.bot_id, cuid, domestic)
                async with self.account_lock(target):
                    account = await Store.account(target)
                    if account is None:
                        account = Account(
                            id=target, user_id=event.user_id, bot_id=event.bot_id, cuid=cuid, domestic=domestic
                        )
                    account.clear_sdk()
                    # refresh 会优先使用数据库里的旧 token；新会话验证后直接保存。
                    now = time.time()
                    renew_blocked = False
                    sleeping = False
                    token_expires_at = 0.0
                    token_renew_after = 0.0
                    try:
                        renewed = await self.api.renew_token(token)
                    except (OperationStopped, MaintenanceError):
                        raise
                    except ApiError as error:
                        if error.is_auth or error.is_ambiguous_auth:
                            confirmed = await self.api.me(token, fresh=True)
                            if str(confirmed.cuid) != cuid or confirmed.is_domestic not in (None, domestic):
                                raise DataError("续期复核账号不一致，本次未绑定。")
                            if confirmed.device_id or info.device_id:
                                token_renew_after = now + TOKEN_RENEW_BLOCKED_RETRY
                            else:
                                renew_blocked = True
                        elif error.is_device_sleep:
                            sleeping = True
                            token_renew_after = now + TOKEN_RENEW_BLOCKED_RETRY
                    except WuwaError:
                        pass
                    else:
                        if renewed is None:
                            token_expires_at = now + TOKEN_LIFETIME
                        elif renewed > now:
                            token_expires_at = renewed
                        if token_expires_at:
                            remaining = token_expires_at - now
                            if remaining < TOKEN_RENEW_WINDOW:
                                token_renew_after = now + min(TOKEN_RENEW_BLOCKED_RETRY, max(60.0, remaining / 2))
                    previous_token = account.token
                    account.set_session(token, "manual", info.device_id or "", token_expires_at)
                    account.token_renew_after = token_renew_after
                    account.device_sleeping = sleeping
                    account.renew_unsupported = renew_blocked
                    info = info.merge_saved(account.info)
                    account.info = info.model_dump_json()
                    account.verified_at = time.time()
                    await Store.save(
                        account,
                        Binding(id=owner, platform=event.bot_id, user_id=event.user_id, account_id=target),
                        AccountLink(owner_id=owner, account_id=target),
                    )
                    saved_token = True
                    if previous_token and previous_token != token:
                        self.api.retire_token(previous_token)
                    await self.failures.success("renew:" + account.id)
                    try:
                        resume_note = (
                            "设备休眠，请在原设备激活后恢复。"
                            if sleeping
                            else await self.resume_after_token(account, info)
                        )
                    except SQLAlchemyError:
                        raise
                    except Exception as error:
                        detail = self.error_detail(error)
                        logger.error(f"[WuwaTappoUID] token更新成功但任务恢复失败：{detail}", exc_info=False)
                        reason = self.user_reason(error)
                        resume_note = f"登录成功，但任务尚未恢复：{reason}；可稍后用 {command_prefix()}恢复。"
                    task = await Store.task(account.id)
            finally:
                if not saved_token:
                    self.api.retire_token(token)
        self.wake_notices()
        reply = await self.account_reply(account, task, event)
        notice = (
            "外部 token 已绑定。自动激活和补点击需要通过 " + command_prefix() + "登录 建立独立设备。\n" + resume_note
        )
        if renew_blocked:
            notice += "\n当前 token 可用，但无法续期，请及时更新。"
        return [notice, *reply]

    @staticmethod
    def select_account(accounts: list[Account], reference: str, domestic: int | None) -> Account:
        if reference.startswith("["):
            index = int(reference[1:-1])
            if not 1 <= index <= len(accounts):
                raise WuwaError(command_hint("账号编号不存在，请发送 wt查看 查看当前编号。"))
            target = accounts[index - 1]
            if domestic is not None and target.domestic != domestic:
                raise WuwaError(command_hint("该编号的区服与指定区服不同，请按 wt查看 的编号操作。"))
            return target
        matches = [a for a in accounts if a.cuid == reference and (domestic is None or a.domestic == domestic)]
        if len(matches) > 1:
            raise WuwaError("该 CUID 同时绑定了国服与海外，请使用编号或在末尾指定区服。")
        if matches:
            return matches[0]
        if domestic is None and 1 <= int(reference) <= len(accounts):
            return accounts[int(reference) - 1]
        raise WuwaError(command_hint("尚未绑定该账号，请发送 wt查看 查看编号或 CUID。"))

    async def view_accounts(self, event: Event) -> str:
        owner = identity(event.bot_id, event.user_id)
        async with self.user_lock(owner):
            accounts = await Store.linked_accounts(owner)
            if not accounts:
                raise WuwaError(command_hint("请先发送 wt登录 或 wt添加token TOKEN。"))
            binding = await Store.binding(owner)
            current_id = binding.account_id if binding is not None else ""
            lines = ["已绑定的账号："]
            for index, account in enumerate(accounts, 1):
                current = " · 当前" if account.id == current_id else ""
                status = " · " + account.session_label
                lines.append(
                    f"[{index}] {mask_cuid(account.cuid)}（{'国服' if account.domestic else '海外'}）{current}{status}"
                )
        return "\n".join(lines) + command_hint("\nwt切换 [x] 切换账号；wt删除 [x] 删除绑定。")

    async def delete_account(self, event: Event, cuid: str = "", domestic: int | None = None) -> str:
        owner = identity(event.bot_id, event.user_id)
        async with self.user_lock(owner):
            binding = await self.user_binding(event)
            accounts = await Store.linked_accounts(owner)
            if cuid:
                target = self.select_account(accounts, cuid, domestic)
            else:
                target = next((a for a in accounts if a.id == binding.account_id), None)
                if target is None:
                    raise WuwaError("当前绑定的账号数据缺失，请先重新绑定或切换到已有账号后再删除。")
            async with self.account_lock(target.id):
                current_account = await Store.account(target.id)
                current_token = current_account.token if current_account is not None else target.token
                task = await Store.task(target.id)
                stopped = task is not None and task.owner_id == owner and task.status in ("active", "paused")
                if stopped and task is not None:
                    await self.finish(task, "stopped", "已删除绑定，自动开箱已停止", notify=False)
                else:
                    try:
                        await self._flush_pending_opens(target.id, task)
                    except (DatabaseWriteTimeout, WriteGateTimeout):
                        pass
                    await self.queue_results(target.id)
                finalized_notices, replacement_id = await Store.delete_link(owner, target.id)
                for notice_id in finalized_notices:
                    self.release_notice_image(notice_id)
                updated = await Store.account(target.id)
                if updated is None or not updated.token:
                    if current_token:
                        self.api.retire_token(current_token)
                    self.api.retire_account(target.cuid)
                    await self.failures.reset_account(target.id)
                if binding.account_id == target.id:
                    replacement = next((a for a in accounts if a.id == replacement_id), None) or (
                        await Store.account(replacement_id) if replacement_id else None
                    )
                    current = (
                        f"当前账号已切换为 CUID {mask_cuid(replacement.cuid)}。"
                        if replacement is not None
                        else "暂无绑定账号。"
                    )
                else:
                    current = ""
        self.wake_notices()
        return (
            f"已删除 CUID {mask_cuid(target.cuid)}（{'国服' if target.domestic else '海外'}）的绑定。"
            + ("本人开启的任务已停止并汇总。" if stopped else "")
            + ("剩余开箱结果将补发；未判定的新物品不标 NEW。" if finalized_notices else "")
            + current
        )

    async def status(self, event: Event) -> str:
        if event.user_pm > 1:
            raise WuwaError(command_hint("wt状态仅限 Bot 管理员使用。"))
        if not self.database_ready:
            return f"WT 已停止\n{self.database_error}\n连续失败上限：{retry_limit()} 次"
        bound_people, task_people, total_chests = await Store.statistics()
        stats = await Store.operational_statistics()
        external = len(self.runtime.login._external_workers)
        local = len(self.runtime.login._workers) - external
        oldest = stats["oldest"]
        waiting = remaining_text(time.time() - oldest) if oldest is not None else "无积压"
        lines = [
            f"WT 状态\n绑定人数：{bound_people} 人\n开启任务人数：{task_people} 人（含暂停）",
            f"累计成功开箱：{total_chests} 个\n连续失败上限：{retry_limit()} 次",
            f"运行任务：{stats['active']}；手动暂停：{stats['manual']}；鉴权暂停：{stats['auth']}；点击暂停：{stats['clicks']}",
            f"故障暂停：{stats['failure']}；设备休眠：{stats['device']}；连接冲突：{stats.get('conflict', 0)}；"
            f"路由暂停：{stats['route']}",
            f"待发通知：{stats['pending']}；最早等待：{waiting}；无法投递：{stats['unroutable']}",
            f"登录工作：本地 {local}，外置 {external}；待补写：{len(self.runtime.login._checkpoints)}",
        ]
        for stage, label in (("notice-loop", "通知"), ("maintain", "巡检"), ("login", "登录")):
            sample = self.diagnostics.stages.get(stage)
            if sample is not None:
                lines.append(
                    f"{label}最近完成：{date_text(sample.finished_at)}，{sample.seconds:.2f}s"
                    + (f"，异常 {sample.error}" if sample.error else "")
                )
        if self.diagnostics.last_error is not None:
            stage, error = self.diagnostics.last_error
            lines.append(f"最近异常阶段：{stage} · {error}")
        if self.failures.last_failure is not None:
            failed_at, phase = self.failures.last_failure
            lines.append(f"最近后台故障：{date_text(failed_at)} · {phase}")
        return "\n".join(lines)

    async def switch(self, event: Event, cuid: str = "", domestic: int | None = None) -> str:
        owner = identity(event.bot_id, event.user_id)
        async with self.user_lock(owner):
            binding = await self.user_binding(event)
            accounts = await Store.linked_accounts(owner)
            if not accounts:
                raise WuwaError("没有可切换的有效账号，请先重新绑定。")
            if cuid:
                target = self.select_account(accounts, cuid, domestic)
            else:
                current = next((i for i, a in enumerate(accounts) if a.id == binding.account_id), None)
                target = accounts[0] if current is None else accounts[(current + 1) % len(accounts)]
            binding.account_id = target.id
            await Store.save(binding)
        status_hint = (
            "\n" + self.expired_message(target, owner)
            if target.token_state == "expired"
            else command_hint("\n新登录凭据已保存，尚待验证；请发送 wt恢复 继续验证。")
            if target.token_state == "recovering"
            else ""
        )
        return (
            f"已切换到 CUID {mask_cuid(target.cuid)}（{'国服' if target.domestic else '海外'}）。"
            "原账号的任务、订阅及推送位置不变。" + status_hint
        )

    async def subscribe(self, event: Event, enabled: bool, options: SubscriptionOptions | None = None) -> str:
        role_ids, role_names = (
            self.cards.resolve_subscribe_roles(options.roles)
            if enabled and options is not None and options.roles
            else (set(), "")
        )
        if len(role_ids) > MAX_SUBSCRIBE_ROLES:
            raise WuwaError(f"单次订阅最多指定 {MAX_SUBSCRIBE_ROLES} 名角色。")
        threshold = options.threshold if enabled and options is not None else DEFAULT_THRESHOLD
        new_roles = json.dumps(sorted(role_ids), separators=(",", ":")) if role_ids else ""
        async with self.user_lock(identity(event.bot_id, event.user_id)):
            binding, account = await self.bound(event)
            async with self.account_lock(account.id):
                account = await Store.account(account.id)
                if account is None:
                    raise WuwaError("绑定的账号数据缺失，请重新绑定。")
                task = await Store.task(account.id)
                if task is not None and task.status in ("active", "paused") and task.owner_id != binding.id:
                    raise WuwaError("当前账号的任务属于另一用户，请由任务所属用户修改订阅。")
                # 启用或更改角色筛选前，先按旧口径汇总未发记录，避免悄悄丢弃已有开箱结果。
                if enabled and new_roles and (not account.subscribed or account.subscribe_roles != new_roles):
                    try:
                        await self._flush_pending_opens(account.id, task)
                    except (DatabaseWriteTimeout, WriteGateTimeout):
                        pass
                    await self.queue_results(account.id, force=True, reason="变更订阅前汇总")
                account.subscribed = enabled
                account.subscribe_threshold = threshold
                account.subscribe_roles = new_roles
                account.subscribe_role_names = role_names if enabled else ""
                await Store.save(account)
                if enabled:
                    await self.queue_results(account.id)
        self.wake_notices()
        prefix = f"CUID {mask_cuid(account.cuid)}："
        if not enabled:
            cap = UNSUBSCRIBED_MAX_BATCH
            return (
                f"{prefix}已关闭中途推送，改为任务续期或结束时汇总"
                f"（单次累计满 {cap} 个自动汇总）；中断时仍补发已有结果。"
            )
        if role_names:
            return (
                prefix
                + f"已开启「{role_names}」每满 {threshold} 次推送（其余角色不推送）；中断或任务结束时补发剩余目标结果。"
            )
        return prefix + f"已开启每满 {threshold} 次推送；中断或任务结束时也会补发已有结果。"

    def _record_matches_roles(self, record: ChestRecord, roles: set[str]) -> bool:
        if not record.result:
            return False
        try:
            opened = OpenResult.model_validate_json(record.result)
        except (ValidationError, ValueError):
            return False
        return self.cards.item_role(Item(asset_id=opened.asset_id, asset_name=opened.asset_name)) in roles

    async def queue_results(self, key: str, *, force: bool = False, reason: str = "") -> None:
        """调用方持有账号锁；结果归入通知和 notice_id 在同一事务落库。"""
        account = await Store.account(key)
        if account is None:
            return
        grouped: dict[tuple[str, int], list[ChestRecord]] = {}
        for record in await Store.pending_results(key):
            grouped.setdefault((record.run_id, record.subscription_id), []).append(record)
        info = UserInfo.parse_saved(account.info)
        task = await Store.task(key)
        unbound = not account.token and account.token_state == "expired"
        roles = parse_role_ids(account.subscribe_roles) if account.subscribed else None
        batch_limit = effective_threshold(account.subscribe_threshold) if account.subscribed else UNSUBSCRIBED_MAX_BATCH
        role_label = short_role_names(account.subscribe_role_names) if roles is not None else ""
        role_prefix = f"{role_label} · " if role_label else ""
        for (run_id, subscription_id), records in grouped.items():
            if roles is not None:
                matched: list[ChestRecord] = []
                skipped: list[ChestRecord] = []
                for record in records:
                    if self._record_matches_roles(record, roles):
                        matched.append(record)
                    else:
                        record.notice_id = "filtered"
                        skipped.append(record)
                if skipped:
                    await Store.save(*skipped)
                records = matched
            send_rest = force or unbound or task is None or task.run_id != run_id or task.status != "active"
            while records and (send_rest or len(records) >= batch_limit):
                # 订阅按设定件数推送；未订阅在续期/结束时汇总，单次累计满 100 件也会自动切批汇总。
                size = min(len(records), batch_limit)
                batch, records = records[:size], records[size:]
                auto_cap = not send_rest and not account.subscribed
                effective_reason = reason or (f"累计满 {UNSUBSCRIBED_MAX_BATCH} 个自动汇总" if auto_cap else "")
                head = f"{effective_reason} · " if effective_reason else ""
                stamp = date_text(batch[-1].created_at)
                text = (
                    f"{role_prefix}本次 {len(batch)} 个 · 账号已解绑，未判定物品不标 NEW"
                    if unbound
                    else f"{head}{role_prefix}本次 {len(batch)} 个 · {stamp}"
                )
                notice = Notice(
                    subscription_id=subscription_id,
                    account_id=key,
                    text=text,
                    record_ids=json.dumps([r.id for r in batch]),
                    available_clicks=info.remaining if info else None,
                    new_checked=unbound,
                )
                for record in batch:
                    record.notice_id = notice.id
                await Store.save(*batch, notice)

    async def info(self, event: Event) -> list[str | bytes]:
        sleep_notice = ""
        async with self.user_lock(identity(event.bot_id, event.user_id)):
            binding, account = await self.bound(event, allow_expired=True)
            async with self.account_lock(account.id):
                if account.token_state in ("expired", "recovering"):
                    rule = await Store.recovery_rule(binding.id, account.id)
                    note = (
                        self.expired_message(account, binding.id)
                        if account.token_state == "expired"
                        else command_hint("登录待验证，请发送 wt恢复。")
                    )
                    return [f"{account.session_label} · {rule.label if rule else '手动恢复'}\n{note}"]
                try:
                    await self.command_read(account)
                except ApiError as error:
                    if not error.is_device_sleep:
                        raise
                    rule = await Store.recovery_rule(binding.id, account.id)
                    detail = str(error) if account.plugin_device else self._device_hint(account)
                    sleep_notice = f"{account.session_label} · {rule.label if rule else '手动恢复'}\n{detail}"
                    if UserInfo.parse_saved(account.info) is None:
                        return [sleep_notice]
                task = await Store.task(account.id)
        self.wake_notices()
        if sleep_notice:
            try:
                image = await self.cards.account_summary(account, task, event)
            except SQLAlchemyError:
                raise
            except Exception as error:
                log_exception("[WuwaTappoUID] 休眠账号信息图绘制失败，返回文字提示", error)
                return [sleep_notice]
            return [image, sleep_notice]
        return await self.account_reply(account, task, event)

    async def query(self, event: Event, bag: bool = False, filters: BagFilter | None = None) -> list[str | bytes]:
        owner = identity(event.bot_id, event.user_id)
        async with self.user_lock(owner):
            _, account = await self.bound(event)
            async with self.account_lock(account.id):
                if bag:
                    items = await self.command_read(account, bag=True)
                else:
                    await self.command_read(account)
                    items = None
        # 绘图只读取本次快照，不占用自动开箱所需的账号锁。
        if items is not None:
            answer: list[str | bytes] = list(await self.cards.backpack(account, items, event, filters))
        else:
            image = await self.cards.click_summary(account, event)
            answer = [image]
        self.wake_notices()
        return answer

    async def atlas(self, event: Event, filters: BagFilter | None = None) -> list[str | bytes]:
        owner = identity(event.bot_id, event.user_id)
        async with self.user_lock(owner):
            _, account = await self.bound(event)
            async with self.account_lock(account.id):
                items = await self.command_read(account, bag=True)
        images: list[str | bytes] = list(await self.cards.atlas(account, items, event, filters))
        self.wake_notices()
        return images

    async def read_bag(self, account: Account, *, fresh: bool = False, retry: bool = True) -> list[Item]:
        try:
            return await self.api.bags(account.token, fresh=fresh, retry=retry)
        except ApiError as error:
            if error.is_device_sleep:
                await self.mark_sleeping(account)
            if not error.is_auth:
                raise
            await self.expire_account(account)
            raise AuthenticationError(command_hint(TOKEN_EXPIRED_MESSAGE)) from None

    async def redeem(self, event: Event, code: str) -> list[str | bytes]:
        async with self.user_lock(identity(event.bot_id, event.user_id)):
            _, account = await self.bound(event)
            async with self.account_lock(account.id):
                before_info = await self.command_read(account)
                before_items = await self.read_bag(account, fresh=True)
                try:
                    await self.api.redeem(account.token, code)
                except ApiError as error:
                    if error.is_device_sleep:
                        await self.mark_sleeping(account)
                    if error.is_auth:
                        await self.expire_account(account)
                        raise AuthenticationError(command_hint(TOKEN_EXPIRED_MESSAGE)) from None
                    raise
                except (MaintenanceError, OperationStopped):
                    raise
                except WuwaError as error:
                    logger.warning(f"[WuwaTappoUID] 兑换结果未确认：{self.error_detail(error)}")
                    return [
                        f"兑换结果尚未确认：{error}。本次未自动重发，"
                        f"请用 {command_prefix()}背包、{command_prefix()}次数 核对实际变化。"
                    ]
                # 从这里起官方已确认兑换成功，后续故障不得提示成兑换失败。
                try:
                    after_info = await self.refresh(account, fresh=True)
                    after_items = await self.read_bag(account, fresh=True)
                except SQLAlchemyError as error:
                    await self.disable_database(error)
                    return ["兑换成功，但结果刷新失败。\n" + self.database_error]
                except (DatabaseWriteTimeout, WriteGateTimeout):
                    return [
                        command_hint("兑换成功，但数据库写入超时，结果未能完成刷新。请稍后用 wt背包、wt次数 查看。")
                    ]
                except WuwaError as error:
                    logger.warning(f"[WuwaTappoUID] 兑换成功但结果刷新失败：{self.error_detail(error)}")
                    return [
                        f"兑换成功，但结果刷新失败：{error}。"
                        f"请稍后用 {command_prefix()}背包、{command_prefix()}次数 查看。"
                    ]
                except Exception as error:
                    log_exception("[WuwaTappoUID] 兑换成功后刷新出现意外错误", error)
                    return [
                        f"兑换成功，但结果刷新异常（{type(error).__name__}），已记录。"
                        f"请用 {command_prefix()}背包、{command_prefix()}次数 查看。"
                    ]
                before = {str(item.asset_id): item.quantity for item in before_items}
                gains = [
                    item.model_copy(update={"quantity": item.quantity - before.get(str(item.asset_id), 0)})
                    for item in after_items
                    if item.quantity > before.get(str(item.asset_id), 0)
                ]
                clicks = after_info.total_click_count - before_info.total_click_count
        summary = "兑换成功。"
        if clicks:
            summary += f"\n累计点击变化：{clicks:+,}。"
        if not gains:
            return [summary + "\n背包未检测到物品增加。"]
        summary += "\n背包增加：\n" + "\n".join(
            f"{self.cards.item_name(item.asset_id, item.asset_name)} ×{item.quantity}" for item in gains
        )
        try:
            images = await self.cards.redeemed(account, gains, event)
        except SQLAlchemyError:
            raise
        except Exception as error:
            log_exception("[WuwaTappoUID] 兑换成功，但结果图绘制失败", error)
            return [summary + command_hint("\n结果图绘制失败，可用 wt背包 查看。")]
        return [summary, *images]

    async def chest_statistics(self, event: Event, period: StatisticsPeriod) -> list[str | bytes]:
        async with self.user_lock(identity(event.bot_id, event.user_id)):
            _, account = await self.bound(event, allow_expired=True)
            now = time.time()
            if now - account.verified_at > 86400:
                account.verified_at = now
                await Store.touch_account(account.id, now)
            first_at, groups = await Store.chest_history(account.id, period.since, period.until)
        stats = await asyncio.to_thread(ChestStatistics.aggregate, groups)
        return [await self.cards.chest_statistics(account, event, period, stats, first_at)]

    async def synthesize(
        self,
        event: Event,
        options: SynthesisOptions,
        on_started: Callable[[], Awaitable[None]] | None = None,
        *,
        request_scope: AsyncExitStack | None = None,
    ) -> list[str | bytes]:
        return await synthesis_service.synthesize(self, event, options, on_started, request_scope=request_scope)

    @staticmethod
    def check_deadline(task: ChestTask | None) -> None:
        if task is not None and task.remaining() <= 0:
            raise Expired

    async def add_clicks(
        self,
        account: Account,
        number: int,
        task: ChestTask | None = None,
        current_info: UserInfo | None = None,
    ) -> tuple[UserInfo, int, str]:
        before = current_info if current_info is not None else await self._local_or_refresh(account)
        if not account.plugin_device:
            raise DeviceRequired(self._device_hint(account))
        self.check_deadline(task)
        if self.closing:
            if task is not None:
                raise OperationStopped
            return before, 0, "插件正在重新加载，本次未提交点击。"
        target = before.total_click_count + number
        room = str(before.room_no or before.id)
        problem = ""
        submission_error = None
        need_sync_retry = False
        try:
            ack, synced = await self.api.set_clicks(
                account.token, target, task.expires_at if task is not None else None, room=room
            )
            base_info = synced.merge_saved(account.info) if synced is not None else before
            if ack in CODE_OK:
                after = base_info.model_copy(update={"total_click_count": max(base_info.total_click_count, target)})
                account.info = after.model_dump_json()
                account.verified_at = time.time()
                await Store.save(account)
                return after, after.total_click_count - before.total_click_count, ""
            if ack == 80022:
                need_sync_retry = True
            else:
                problem = str(ApiError(ack))
        except OperationStopped as error:
            if task is not None:
                raise
            return before, 0, str(error)
        except ApiError as error:
            if error.is_auth:
                await self.expire_account(account)
                raise AuthenticationError(command_hint(TOKEN_EXPIRED_MESSAGE)) from None
            if error.is_device_sleep:
                await self.mark_sleeping(account)
                if error.click_sent:
                    raise DeviceRequired("点击已发送后连接休眠，结果未确认，请恢复后先核对次数。") from None
                raise
            if error.is_ambiguous_auth:
                raise
            if task is not None and error.code == 10014:
                raise
            if error.code == 80022:
                need_sync_retry = True
            else:
                problem = str(error)
        except (NetworkError, DataError) as error:
            submission_error = error
            problem = str(error)
        # 本地点击快照落后触发 80022 或异常时回读服务端真实值；保留单调合并避免冲掉刚推进的本地冷却。
        after = await self.refresh(account, fresh=True)
        if need_sync_retry:
            if task is not None and after.remaining >= CHEST_CLICK_COST:
                return after, after.total_click_count - before.total_click_count, ""
            self.check_deadline(task)
            retry_target = after.total_click_count + number
            try:
                ack2, synced2 = await self.api.set_clicks(
                    account.token,
                    retry_target,
                    task.expires_at if task is not None else None,
                    room=str(after.room_no or after.id),
                )
                if ack2 in CODE_OK:
                    merged2 = synced2.merge_saved(account.info) if synced2 is not None else after
                    updated = merged2.model_copy(
                        update={"total_click_count": max(merged2.total_click_count, retry_target)}
                    )
                    account.info = updated.model_dump_json()
                    account.verified_at = time.time()
                    await Store.save(account)
                    return updated, updated.total_click_count - before.total_click_count, ""
                problem = str(ApiError(ack2))
            except OperationStopped as error:
                if task is not None:
                    raise
                return after, after.total_click_count - before.total_click_count, str(error)
            except ApiError as error:
                if error.is_auth:
                    await self.expire_account(account)
                    raise AuthenticationError(command_hint(TOKEN_EXPIRED_MESSAGE)) from None
                if error.is_device_sleep:
                    await self.mark_sleeping(account)
                    if error.click_sent:
                        raise DeviceRequired("点击已发送后连接休眠，结果未确认，请恢复后先核对次数。") from None
                    raise
                if error.is_ambiguous_auth:
                    raise
                if task is not None and error.code == 10014:
                    raise
                problem = str(error)
            except (NetworkError, DataError) as error:
                submission_error = error
                problem = str(error)
                if not isinstance(error, UpstreamUnavailableError):
                    try:
                        after = await self.refresh(account, fresh=True)
                    except WuwaError:
                        pass
        delta = after.total_click_count - before.total_click_count
        if task is not None and submission_error is not None and after.remaining < CHEST_CLICK_COST:
            raise submission_error
        return after, delta, problem

    async def increase(
        self,
        event: Event,
        number: int,
        on_started: Callable[[], Awaitable[None]] | None = None,
        *,
        request_scope: AsyncExitStack | None = None,
    ) -> list[str | bytes]:
        limit = max_click_increment()
        if not 1 <= number <= limit:
            raise WuwaError(f"单次增加次数须为 1～{limit:,}，请核对输入。")
        async with AsyncExitStack() as local_scope:
            async with self.heavy_operation(
                event, "增加次数", on_started, request_scope=request_scope if request_scope is not None else local_scope
            ) as (_, account):
                try:
                    synced = await self._local_or_refresh(account)
                    if account.device_sleeping and account.plugin_device:
                        synced = await self._activate_session(account)
                    info, delta, problem = await self.add_clicks(account, number, current_info=synced)
                except ApiError as error:
                    if not error.is_device_sleep or error.click_sent or activation_note.get():
                        raise
                    synced = await self._activate_session(account)
                    info, delta, problem = await self.add_clicks(account, number, current_info=synced)
            self.wake_notices()
            hint = f"提示：{problem}（已同步最新累计值）" if problem else ""
            try:
                image = await self.cards.click_summary(account, event, number, delta)
            except SQLAlchemyError:
                raise
            except Exception as error:
                log_exception("[WuwaTappoUID] 增加次数已完成，图片绘制失败，返回文字", error)
                summary = f"请求增加 {number:,} 次，实际变化 {delta:+,} 次。\n{counts(info)}"
                return [f"{hint}\n{summary}" if hint else summary]
            return [hint, image] if hint else [image]

    def job_id(self, key: str) -> str:
        return "WuwaTappoUID:chest:" + key

    def schedule(self, task: ChestTask, *, run_at: float | None = None) -> None:
        if not self.runtime.active:
            return
        if task.timer_paused:
            self.unschedule(task.account_id)
            return
        if self.closing or not self.database_ready or task.status not in ("active", "paused"):
            return
        if task.status == "active" and (
            self.failures.blocked("check:" + task.account_id) or self.failures.blocked("save:" + task.account_id)
        ):
            return
        target_time = (
            run_at if run_at is not None else (task.expires_at if task.status == "paused" else task.next_check)
        )
        scheduler.add_job(
            self.runtime.background_entry(self.tick),
            "date",
            run_date=datetime.fromtimestamp(max(time.time() + 0.1, target_time), timezone.utc),
            args=[task.account_id],
            id=self.job_id(task.account_id),
            name="WuwaTappo 自动开箱",
            replace_existing=True,
            misfire_grace_time=None,
            # tick 在收尾时给自己排下一次；只允许 1 个实例时，本次未结束就到点的一次性任务会被跳过并丢失。
            # 允许第 2 个实例，它会在账号锁上等本次结束。
            max_instances=2,
        )

    def unschedule(self, key: str) -> None:
        if self.closing or not self.runtime.active:
            return
        job = scheduler.get_job(self.job_id(key))
        if job is not None:
            job.remove()

    def next_wakeup(self, task: ChestTask, info: UserInfo | None, retry: bool = False) -> float:
        now = time.time()
        if task.status == "paused":
            return max(now + 0.1, task.expires_at)
        if retry:
            # 退避期间仍准点响应尚未发过的剩余 1 小时续期提醒与任务到期收尾，避免错过提醒。
            wakeup = max(
                now + 60,
                self.failures.retry_after("check:" + task.account_id),
                self.failures.network_retry_after("check:" + task.account_id),
            )
            candidates = [wakeup]
            if task.expires_at > now:
                candidates.append(task.expires_at)
            if not task.reminded and task.expires_at - RENEW_WINDOW > now:
                candidates.append(task.expires_at - RENEW_WINDOW)
            return max(now + 0.1, min(candidates))
        candidates = [task.expires_at]
        if not task.reminded:
            # 剩余不超过 1 小时进入提醒与续期窗口。
            candidates.append(task.expires_at - RENEW_WINDOW)
        if info is None:
            candidates.append(now + 60)
        else:
            candidates.extend(max(now + 5, info.cooldown(side)) for side in ("left", "right"))
        return max(now + 0.1, min(candidates))

    async def start_or_renew(self, event: Event) -> list[str | bytes]:
        hours = chest_task_hours()
        recover_now = False
        async with self.user_lock(identity(event.bot_id, event.user_id)):
            binding, account = await self.bound(event)
            async with self.account_lock(account.id):
                task = await Store.task(account.id)
                now = time.time()
                if (
                    task is not None
                    and task.status in ("active", "paused")
                    and task.remaining(now) > 0
                    and task.owner_id != binding.id
                ):
                    raise WuwaError("这个账号已有其他用户开启的任务，请由任务所属用户操作。")
                if task is not None and task.status in ("active", "paused") and task.remaining(now) <= 0:
                    await self.finish(task, "expired", "本轮已到期", notify=False)
                if task is not None and task.status in ("active", "paused"):
                    if task.status == "paused":
                        action = command_hint("任务已暂停，可发送 wt恢复 继续本轮。")
                    else:
                        action = "任务正在运行。"
                    if 0 < task.remaining(now) <= RENEW_WINDOW:
                        latest = await Store.account(account.id)
                        if latest is None:
                            raise WuwaError("绑定的账号数据缺失，请重新绑定。")
                        account = latest
                        self._ensure_token_usable(account)
                        if not account.subscribed:
                            await self._flush_pending_opens(account.id, task)
                            await self.queue_results(account.id, force=True, reason="任务续期汇总")
                        task.expires_at += hours * 3600
                        task.reminded = False
                        if task.status == "paused":
                            task.next_check = task.expires_at
                        else:
                            saved_info = UserInfo.parse_saved(account.info)
                            retrying = (
                                self.failures.attempts("check:" + account.id) > 0
                                or self.failures.network_attempts("check:" + account.id) > 0
                            )
                            task.next_check = self.next_wakeup(task, saved_info, retry=retrying)
                        action += f"已在原到期时间上续期 {hours} 小时。"
                        await Store.save(task)
                        self.schedule(task)
                else:
                    if not event.WS_BOT_ID:
                        raise WuwaError("当前会话不支持自动推送，请在群聊或私聊中使用。")
                    if await Store.other_task_running(account):
                        raise WuwaError("这个游戏账号已有其他用户开启的任务，请由任务所属用户操作。")
                    waiting = ""
                    try:
                        await self.command_read(account)
                    except ApiError as error:
                        if not error.is_device_sleep:
                            raise
                        waiting = str(error)
                    run_id = new_id()
                    async with self.subscription(event, "WuwaTappo宝箱", run_id) as subscription_id:
                        now = time.time()
                        task = ChestTask(
                            account_id=account.id,
                            run_id=run_id,
                            owner_id=binding.id,
                            subscription_id=subscription_id,
                            started_at=now,
                            expires_at=now + hours * 3600,
                            next_check=now,
                        )
                        if waiting:
                            task.status = "paused"
                            task.pause_reason = "device"
                            task.next_check = task.expires_at
                            rule = await Store.recovery_rule(binding.id, account.id)
                            can_migrate = account.can_migrate(binding.id)
                            if rule and rule.immediate and can_migrate:
                                task.recovery_pending = True
                                recover_now = True
                                waiting = "正在尝试升级旧登录。"
                            elif rule and nightly.before_expiry(rule, task) and (account.plugin_device or can_migrate):
                                waiting = f"设备休眠，将于北京时间 {rule.hour:02}:00 定时恢复。"
                            else:
                                if not account.plugin_device:
                                    waiting = self._device_hint(account)
                                if rule and rule.hour >= 0 and not nightly.before_expiry(rule, task):
                                    waiting += " 定时恢复赶不上本轮到期。"
                        elif account.renew_unsupported:
                            notice = await nightly.pause_notice(
                                task, account, command_hint("当前凭据无法续期，请发送 wt恢复 或 wt登录 更新。")
                            )
                            if notice:
                                waiting = notice.text
                        await Store.save(task)
                    await self.failures.reset("check:" + account.id)
                    await self.failures.reset("save:" + account.id)
                    self.schedule(task)
                    if task.status == "paused":
                        action = f"已创建 {hours} 小时宝箱任务，暂停期间继续计时。{waiting}"
                    else:
                        action = f"已开启 {hours} 小时自动开箱，将立即检查左右宝箱。{waiting}"
                answer = action
        # check_task 自己按用户、账号顺序加锁。先提交新任务并释放两把锁，再走同一恢复入口。
        if recover_now:
            result = await nightly.check_task(self, task, None)
            current = await Store.task(task.account_id)
            if not current or current.run_id != task.run_id:
                return ["任务已变更，请查看当前任务状态。"]
            task = current
            if task.status == "active":
                account = await Store.account(task.account_id) or account
                answer = f"已开启 {hours} 小时自动开箱。"
                if account.plugin_device:
                    answer += "已升级为机器人独立设备，电脑端可能进入休眠。"
            else:
                answer = f"已创建 {hours} 小时宝箱任务，暂停期间继续计时。" + command_hint(
                    result or "尚未恢复，可发送 wt恢复 继续。"
                )
        self.wake_notices()
        try:
            image = await self.cards.task_summary(account, task, event)
        except SQLAlchemyError:
            raise
        except Exception as error:
            log_exception("[WuwaTappoUID] 宝箱任务已更新，图片绘制失败，返回文字", error)
            return [answer + "\n" + task_text(task)]
        return [answer, image]

    async def finish(self, task: ChestTask, status: str, reason: str, *, notify: bool = True) -> None:
        # 先补写当前账号已确认但待落库的开箱流水，再原子持久化结束状态和到期通知并撤销调度。
        try:
            await self._flush_pending_opens(task.account_id, task)
        except (DatabaseWriteTimeout, WriteGateTimeout) as error:
            logger.warning(
                f"[WuwaTappoUID] 任务结束前补写开箱流水超时，将由后台巡检继续补写：{self.error_detail(error)}"
            )
        task.status = status
        task.paused_at = None
        rows: list[ChestTask | Notice] = [task]
        if notify:
            suffix = command_hint("发送 wt宝箱 可开启新一轮。") if status == "expired" else ""
            rows.append(
                Notice(
                    subscription_id=task.subscription_id,
                    account_id=task.account_id,
                    text=f"{reason}，本轮共开启 {task.successes} 个宝箱。{suffix}",
                )
            )
        await Store.save(*rows)
        self.unschedule(task.account_id)
        try:
            await self.queue_results(task.account_id, force=True, reason=reason)
        except (DatabaseWriteTimeout, WriteGateTimeout) as error:
            logger.warning(f"[WuwaTappoUID] 任务结束后入队汇总超时，将由后台巡检继续补发：{self.error_detail(error)}")

    async def stop_owned(self, binding: Binding, reason: str) -> str:
        task = await Store.task(binding.account_id)
        if task is None or task.status not in ("active", "paused"):
            return "当前没有运行中的自动开箱任务，账号绑定已保留。"
        if task.owner_id != binding.id:
            raise WuwaError("任务属于绑定此账号的另一用户，请由任务所属用户停止。")
        await self.finish(task, "stopped", reason, notify=False)
        return f"自动开箱已停止，账号绑定已保留。本轮共开启 {task.successes} 个宝箱。"

    async def stop(self, event: Event) -> str:
        async with self.user_lock(identity(event.bot_id, event.user_id)):
            binding, account = await self.bound(event, allow_expired=True)
            async with self.account_lock(account.id):
                answer = await self.stop_owned(binding, "已手动停止自动开箱")
        self.wake_notices()
        return answer

    async def pause(self, event: Event) -> str:
        async with self.user_lock(identity(event.bot_id, event.user_id)):
            binding, account = await self.bound(event, allow_expired=True)
            async with self.account_lock(account.id):
                account = await Store.account(binding.account_id)
                if account is None:
                    raise WuwaError("绑定的账号数据缺失，请重新绑定。")
                task = await Store.task(account.id)
                if task is None or task.status not in ("active", "paused"):
                    raise WuwaError(command_hint("当前没有可暂停的任务；请用 wt宝箱 开启新任务。"))
                if task.owner_id != binding.id:
                    raise WuwaError("任务属于另一用户，请由任务所属用户操作。")
                if task.remaining() <= 0:
                    await self.finish(task, "expired", "本轮已到期", notify=False)
                    answer = command_hint("本轮已到期，发送 wt宝箱 可开启新一轮。")
                elif task.timer_paused:
                    answer = "任务和计时已经暂停。\n" + task_text(task)
                else:
                    try:
                        await self._flush_pending_opens(account.id, task)
                    except (DatabaseWriteTimeout, WriteGateTimeout):
                        pass
                    task.status = "paused"
                    task.pause_reason = "manual"
                    task.recovery_pending = False
                    task.paused_at = time.time()
                    action = "宝箱任务和计时已暂停，剩余有效期保留。"
                    task.next_check = time.time()
                    await Store.save(task)
                    self.unschedule(account.id)
                    await self.queue_results(account.id, force=True, reason="任务暂停")
                    answer = action + "\n" + task_text(task)
        self.wake_notices()
        return answer

    async def recover(self, event: Event) -> str:
        """用户主动恢复；每次至多交换一次，已取得的新token只继续验证。"""
        async with self.user_lock(identity(event.bot_id, event.user_id)):
            binding, account = await self.bound(event, allow_expired=True)
            async with self.account_lock(account.id):
                account = await Store.account(binding.account_id)
                if account is None:
                    raise WuwaError("绑定的账号数据缺失，请重新绑定。")
                task = await Store.task(account.id)
                if task is not None and task.status in ("active", "paused") and task.owner_id != binding.id:
                    raise WuwaError("任务属于另一用户，请由任务所属用户恢复。")
                answer = await self._recover_locked(event, binding, account, task)
        self.wake_notices()
        return answer

    async def _recover_locked(
        self, event: Event, binding: Binding, account: Account, task: ChestTask | None, *, nightly: bool = False
    ) -> str:
        """调用方持有用户锁和账号锁。定时检查只恢复因鉴权或设备休眠暂停的原任务。"""
        pending = account.token_state == "recovering"
        exchanged = pending or bool(account.pending_login)
        activated = False
        deadline = 0.0
        info = None
        # 本人主动恢复即可升级旧会话。定时巡检仍先使用可用的旧凭据。
        can_migrate = account.can_migrate(binding.id)
        sleeping = account.device_sleeping or (task is not None and task.pause_reason == "device")
        migrate = (can_migrate and (not nightly or sleeping)) or (
            account.renew_unsupported and account.can_recover(binding.id)
        )
        if not exchanged and not migrate and account.token_state != "expired":
            try:
                info, deadline, activated = await recover_device(
                    self.api,
                    account.token,
                    account.cuid,
                    account.domestic,
                    device_key=account.id,
                    device_id=account.device_id or None,
                    allow_activate=account.plugin_device,
                )
            except ApiError as error:
                if error.is_device_sleep:
                    await self.mark_sleeping(account)
                    if not can_migrate:
                        if not account.plugin_device:
                            raise WuwaError(self._device_hint(account)) from None
                        raise
                    # 本次检查刚发现旧设备休眠，继续走下方已有的 SDK 换票流程。
                elif error.is_auth:
                    await self.expire_account(account, notify=False)
                else:
                    raise
        candidate = LoginData.model_validate_json(account.pending_login) if account.pending_login else None
        if pending and not candidate:
            candidate = LoginData(
                token=account.token, device_id=account.device_id or None, expire_time=account.token_expires_at
            )
        if info is None and candidate is None:
            if not account.can_recover(binding.id):
                raise AuthenticationError(self.expired_message(account, binding.id))
            sdk = SdkLogin(
                token=account.sdk_token,
                cuid=account.cuid,
                sdk_openid=account.sdk_openid,
                username=account.sdk_username,
            )
            try:
                roles = await self.api.login_roles(sdk)
                role = next(
                    (
                        item
                        for item in roles.items
                        if str(item.playerId).isdigit() and int(item.playerId) > 0 and item.serverId == CN_SERVER_ID
                    ),
                    None,
                )
                token = await self.api.exchange_sdk_token(sdk, role, roles.channelId, device_key=account.id)
            except ApiError as error:
                if error.code == 10024:
                    account.clear_sdk()
                    await Store.save(account)
                    raise AuthenticationError(command_hint("SDK 凭据已被拒绝，请重新发送 wt登录。")) from None
                raise
            candidate = token
            exchanged = True
            # 旧凭据仍可用时单独暂存候选。重启后只继续验证，不重复签发。
            if account.token_state == "expired":
                if account.token and account.token != token.token:
                    self.api.retire_token(account.token)
                account.set_session(token.token, "plugin", token.device_id or "", 0)
                account.token_state = "recovering"
            account.pending_login = candidate.model_dump_json()
            await Store.save(account)
        if candidate:
            expected = await self.api.device.for_account(account.id)
            try:
                info, deadline, activated = await recover_device(
                    self.api,
                    candidate.token,
                    account.cuid,
                    account.domestic,
                    device_key=account.id,
                    device_id=expected,
                    allow_activate=account.token_source == "plugin" or bool(account.pending_login),
                    login_inactive=candidate.is_active == 0,
                )
                if (
                    str(info.cuid) != account.cuid
                    or info.is_domestic not in (None, account.domestic)
                    or str(info.server_id) not in ("0", CN_SERVER_ID)
                ):
                    raise DataError("恢复结果的账号或区服不一致，未替换原会话。")
            except ApiError as error:
                if not error.is_auth:
                    raise
                self.api.retire_token(candidate.token)
                account.pending_login = ""
                if account.token_state == "recovering":
                    account.token_state = "expired"
                await Store.save(account)
                raise AuthenticationError(command_hint("新凭据被拒绝，请稍后发送 wt恢复。")) from None
            except NetworkError:
                return command_hint("新凭据已暂存，验证未完成，请发送 wt恢复 继续验证。")
            except DataError:
                self.api.retire_token(candidate.token)
                account.pending_login = ""
                if account.token_state == "recovering":
                    account.token_state = "expired"
                await Store.save(account)
                raise
            device_id = candidate.device_id or ""
            if info.active_device_id == expected or info.device_id == expected:
                device_id = expected
            previous_token = account.token
            try:
                expires = deadline or token_expiry(candidate.expire_time)
            except DataError:
                expires = 0
            account.set_session(candidate.token, "plugin", device_id, expires)
            if previous_token and previous_token != account.token:
                self.api.retire_token(previous_token)
        assert info is not None
        if deadline:
            account.token_expires_at = deadline
            account.token_renew_after = 0
        account.device_sleeping = False
        info = info.merge_saved(account.info)
        account.info = info.model_dump_json()
        account.verified_at = time.time()
        account.token_state = "ready"
        if not nightly and task and task.recovery_pending:
            task.recovery_pending = False
            await Store.save(account, task)
        else:
            await Store.save(account)
        if exchanged:
            await self.failures.success("renew:" + account.id)
        if nightly:
            if account.renew_unsupported and not account.can_recover(binding.id):
                return command_hint("原登录仍可使用，但无法续期，请发送 wt登录 或更新 token。")
            await self.resume_after_token(account, info)
            return ""
        prefix = "登录已恢复。" if exchanged else "登录态正常。"
        if can_migrate and exchanged and account.plugin_device:
            prefix = "旧登录已升级为机器人独立设备，电脑端可能进入休眠。"
        elif activated:
            prefix = ACTIVATED
        if account.renew_unsupported:
            prefix += command_hint("当前凭据无法续期，请通过 wt登录 或 wt添加token 更新。")
        task = await Store.task(account.id)
        if task is None or task.status not in ("active", "paused"):
            answer = prefix + "当前没有待恢复的宝箱任务。"
        elif task.remaining() <= 0:
            await self.finish(task, "expired", "本轮已到期", notify=False)
            answer = prefix + command_hint("原任务已到期，发送 wt宝箱 可开启新一轮。")
        else:
            route = await Store.subscription(task.subscription_id)
            route_broken = task.pause_reason == "route" or route is None or not route.WS_BOT_ID
            blocked = self.failures.blocked("check:" + account.id) or self.failures.blocked("save:" + account.id)
            if task.status == "active" and not blocked and not route_broken:
                answer = prefix + "宝箱任务正在运行。"
            else:
                if route_broken:
                    old_sub_id = task.subscription_id
                    async with self.subscription(event, "WuwaTappo宝箱", new_id()) as subscription_id:
                        task.subscription_id = subscription_id
                        await Store.save(task)
                    await Store.rebind_pending_records(account.id, old_sub_id, task.subscription_id)
                if task.status == "paused":
                    await self._flush_pending_opens(account.id, task)
                    await self.queue_results(account.id, force=True, reason="任务中断，汇总已开结果")
                if task.paused_at is not None:
                    task.expires_at += max(0.0, time.time() - task.paused_at)
                task.paused_at = None
                task.recovery_pending = False
                task.xw_login_notice = ""
                task.status = "active"
                task.pause_reason = ""
                task.next_check = self.next_wakeup(task, info)
                await Store.save(task)
                await self.failures.reset_account(account.id)
                self.schedule(task)
                answer = prefix + "宝箱任务已恢复，继续原轮次。\n" + task_text(task)
        return answer

    @staticmethod
    def _write_pending_file(path: Path, data: bytes) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        temp = path.with_name(f".{path.name}.{uuid4().hex[:8]}.tmp")
        try:
            temp.write_bytes(data)
            temp.replace(path)
        except BaseException:
            temp.unlink(missing_ok=True)
            raise

    @staticmethod
    def _remove_pending_file(path: Path) -> None:
        path.unlink(missing_ok=True)

    @staticmethod
    def _read_pending_file(path: Path) -> str | None:
        try:
            return path.read_text("utf-8")
        except FileNotFoundError:
            return None

    async def save_pending_writes(self) -> None:
        async with self._pending_write_lock:
            payload = PendingWrites(
                opens=[item for items in self._pending_opens.values() for item in items],
                synthesis=list(self._pending_synthesis.values()),
            )
            try:
                if not payload.opens and not payload.synthesis:
                    await asyncio.to_thread(self._remove_pending_file, self._pending_path)
                else:
                    await asyncio.to_thread(
                        self._write_pending_file, self._pending_path, payload.model_dump_json().encode()
                    )
            except OSError as error:
                logger.error(f"[WuwaTappoUID] 待补写队列落盘失败：{type(error).__name__}", exc_info=False)

    async def load_pending_writes(self) -> None:
        async with self._pending_write_lock:
            try:
                raw = await asyncio.to_thread(self._read_pending_file, self._pending_path)
                if raw is None:
                    return
                payload = PendingWrites.model_validate_json(raw)
            except ValidationError as error:
                fields = "、".join(
                    f"{'.'.join(str(part) for part in entry['loc']) or 'payload'}:{entry['type']}"
                    for entry in error.errors(include_input=False, include_context=False, include_url=False)
                )
                logger.error(f"[WuwaTappoUID] 待补写队列文件格式异常，已忽略损坏数据：{fields}", exc_info=False)
                return
            except OSError as error:
                logger.error(f"[WuwaTappoUID] 待补写队列文件读取失败：{type(error).__name__}", exc_info=False)
                return
        for item in payload.opens:
            bucket = self._pending_opens.setdefault(item.account_id, [])
            if all(existing.id != item.id for existing in bucket):
                bucket.append(item)
        for item in payload.synthesis:
            self._pending_synthesis.setdefault(item.id, item)

    def export_pending_writes(self) -> JsonValue:
        return PendingWrites(
            opens=[item for items in self._pending_opens.values() for item in items],
            synthesis=list(self._pending_synthesis.values()),
        ).model_dump(mode="json")

    def import_pending_writes(self, data: JsonValue) -> None:
        if not isinstance(data, dict):
            return
        try:
            payload = PendingWrites.model_validate(data)
        except ValidationError:
            logger.warning("[WuwaTappoUID] 忽略格式不兼容的待补写快照。")
            return
        for item in payload.opens:
            bucket = self._pending_opens.setdefault(item.account_id, [])
            if all(existing.id != item.id for existing in bucket):
                bucket.append(item)
        for item in payload.synthesis:
            self._pending_synthesis.setdefault(item.id, item)

    async def stash_pending_synthesis(self, record: SynthesisRecord) -> None:
        self._pending_synthesis[record.id] = PendingSynthesis(
            id=record.id,
            run_id=record.run_id,
            account_id=record.account_id,
            created_at=record.created_at,
            mode=record.mode,
            material_ids=record.material_ids,
            before_quantity=record.before_quantity,
            after_quantity=record.after_quantity,
            state=record.state,
            result=record.result,
            error=record.error,
        )
        await self.save_pending_writes()

    async def _flush_pending_opens(self, key: str, task: ChestTask | None = None) -> int:
        if key not in self._pending_opens:
            return 0
        pending = self._pending_opens[key]
        committed_count = 0
        changed = False
        try:
            while pending:
                item = pending[0]
                committed = await Store.record_chest_open(
                    item.account_id, item.info_json, item.verified_at, item.to_record()
                )
                pending.pop(0)
                changed = True
                if committed:
                    committed_count += 1
                    if task is not None and task.run_id == item.run_id:
                        task.successes += 1
        finally:
            if not pending:
                self._pending_opens.pop(key, None)
            if changed:
                await self.save_pending_writes()
        return committed_count

    async def _flush_pending_synthesis(self) -> int:
        if not self._pending_synthesis:
            return 0
        committed_count = 0
        changed = False
        try:
            for item_id in tuple(self._pending_synthesis):
                item = self._pending_synthesis[item_id]
                await Store.save(item.to_record())
                self._pending_synthesis.pop(item_id, None)
                committed_count += 1
                changed = True
        finally:
            if changed:
                await self.save_pending_writes()
        return committed_count

    async def flush_all_pending_writes(self, *, timeout: float = 5.0) -> None:
        """退出或启动时尽力补写已确认的开箱和合成回执；未写完的保留在磁盘供下次启动恢复。"""
        if not self.database_ready or (
            not self._pending_opens and not self._pending_synthesis and not self._pending_submitted_notices
        ):
            return
        try:
            async with asyncio.timeout(timeout):
                await notifications.flush_pending_submitted(self)
                for key in tuple(self._pending_opens):
                    async with self.account_lock(key):
                        if await self._flush_pending_opens(key) > 0:
                            await self.queue_results(key)
                await self._flush_pending_synthesis()
        except SQLAlchemyError as error:
            await self.disable_database(error)
        except (TimeoutError, DatabaseWriteTimeout, WriteGateTimeout, WuwaError) as error:
            logger.warning(f"[WuwaTappoUID] 退出前补写尚未全部完成，剩余已落盘保留：{self.error_detail(error)}")
        await self.save_pending_writes()

    async def open_side(self, account: Account, task: ChestTask, side: Side, info: UserInfo) -> UserInfo:
        supplement = ""
        if info.remaining < CHEST_CLICK_COST:
            info, delta, problem = await self.add_clicks(account, AUTO_CLICKS, task, info)
            supplement = f"自动补充 {AUTO_CLICKS} 点击后实际变化 {delta:+d}" + (f"，{problem}" if problem else "")
            if info.remaining < CHEST_CLICK_COST:
                raise ClicksUnavailable(supplement)
        for attempt in range(2):
            if self.closing:
                raise OperationStopped
            self.check_deadline(task)
            before_json = info.model_dump_json()
            try:
                result = await self.api.open(account.token, side, info.total_click_count)
            except OperationStopped:
                raise
            except ApiError as error:
                if error.code == 70005 and attempt == 0 and not supplement:
                    info, delta, problem = await self.add_clicks(account, AUTO_CLICKS, task, info)
                    supplement = f"自动补充 {AUTO_CLICKS} 点击后实际变化 {delta:+d}" + (
                        f"，{problem}" if problem else ""
                    )
                    if delta > 0 and info.remaining >= CHEST_CLICK_COST:
                        continue
                    raise ClicksUnavailable(supplement) from None
                if error.code == 70005:
                    raise ClicksUnavailable(f"{supplement}，再次开箱仍提示点击不足") from None
                if error.is_auth:
                    await self.expire_account(account)
                    raise AuthenticationError(command_hint(TOKEN_EXPIRED_MESSAGE)) from None
                if supplement and error.code not in (70003, 70004, 70006, 10014, 12002):
                    await self.account_notice(account, f"{SIDE_NAMES[side]}宝箱重试未成功：{error}（{supplement}）。")
                raise
            info.total_click_consume += result.click_consume
            info.set_cooldown(side, time.time() + CHEST_COOLDOWN)
            info_json = info.model_dump_json()
            verified_at = time.time()
            account.info = info_json
            account.verified_at = verified_at
            record = ChestRecord(
                account_id=account.id,
                run_id=task.run_id,
                subscription_id=task.subscription_id,
                side=side,
                state="success",
                before_info=before_json,
                result=result.model_dump_json(),
                supplement=supplement,
            )
            pending = PendingOpen(
                id=record.id,
                account_id=record.account_id,
                run_id=record.run_id,
                subscription_id=record.subscription_id,
                side=record.side,
                created_at=record.created_at,
                before_info=record.before_info,
                result=record.result,
                supplement=record.supplement,
                info_json=info_json,
                verified_at=verified_at,
            )
            try:
                committed = await Store.record_chest_open(account.id, info_json, verified_at, record)
            except (DatabaseWriteTimeout, WriteGateTimeout, SQLAlchemyError):
                bucket = self._pending_opens.setdefault(account.id, [])
                if all(existing.id != pending.id for existing in bucket):
                    bucket.append(pending)
                await self.save_pending_writes()
                raise
            if committed:
                task.successes += 1
            await self.failures.success("check:" + task.account_id)
            try:
                await self.queue_results(account.id)
            except (DatabaseWriteTimeout, WriteGateTimeout) as error:
                logger.warning(f"[WuwaTappoUID] 开箱成功但汇总入队超时，交由后台巡检补发：{self.error_detail(error)}")
            return info
        raise RuntimeError("开箱重试流程没有产生结果")

    @tracked_method
    @background_task
    @with_read_cache
    async def tick(self, key: str) -> None:
        if self.closing or not self.database_ready:
            return
        attempts_before = self.failures.attempts("check:" + key)
        net_before = self.failures.network_attempts("check:" + key)
        try:
            pending_task = await self._run_chest_round(key)
            if pending_task and pending_task.recovery_pending:
                await nightly.check_task(self, pending_task, None)
            self.wake_notices()
        except SQLAlchemyError as error:
            await self.disable_database(error)
        except (MaintenanceError, OperationStopped):
            return
        except Exception as error:
            if (
                self.failures.attempts("check:" + key) > attempts_before
                or self.failures.network_attempts("check:" + key) > net_before
            ):
                return
            if (
                not isinstance(error, (DatabaseWriteTimeout, WriteGateTimeout))
                and self.failures.attempts("check:" + key) == 0
            ):
                log_exception("[WuwaTappoUID] 自动开箱未完成", error)
            failure = await self.failures.fail("check:" + key, "自动开箱", self.error_detail(error), key)
            if failure.blocked:
                self.unschedule(key)

    @staticmethod
    def _task_state(task: ChestTask) -> tuple[str, str, float | None, float, bool, int]:
        return (task.status, task.pause_reason, task.paused_at, task.next_check, task.reminded, task.successes)

    async def _run_chest_round(self, key: str) -> ChestTask | None:
        async with self.account_lock(key):
            if self.closing or not self.database_ready:
                return
            task = await Store.task(key)
            if task is None or task.status not in ("active", "paused"):
                return
            if task.timer_paused:
                self.unschedule(key)
                return
            saved_state = self._task_state(task)
            info: UserInfo | None = None
            retry = False
            interrupted = False
            try:
                if await self._flush_pending_opens(key, task) > 0:
                    reloaded = await Store.task(key)
                    if reloaded is None or reloaded.status not in ("active", "paused"):
                        return
                    task = reloaded
                    saved_state = self._task_state(task)
                    await self.queue_results(key)
                if task.remaining() <= 0:
                    await self.finish(task, "expired", "自动开箱已到期")
                    return
                if await self.pause_invalid_route(task):
                    saved_state = self._task_state(task)
                    return
                if task.status == "paused":
                    return
                if not task.reminded and task.expires_at - time.time() <= RENEW_WINDOW:
                    hours = chest_task_hours()
                    task.reminded = True
                    try:
                        await Store.save(
                            task,
                            Notice(
                                subscription_id=task.subscription_id,
                                account_id=key,
                                text=(
                                    f"自动开箱剩余不足 1 小时（{date_text(task.expires_at)} 到期），"
                                    f"发送 {command_prefix()}宝箱 可顺延 {hours} 小时。"
                                ),
                                task_run_id=task.run_id,
                                task_expires_at=task.expires_at,
                            ),
                        )
                    except Exception:
                        task.reminded = False
                        raise
                    saved_state = self._task_state(task)
                if not self.failures.allows("check:" + key) or not self.failures.network_ready("check:" + key):
                    retry = True
                    return
                account = await Store.account(key)
                if account is None:
                    raise DataError("任务关联的账号数据缺失。")
                info = await self._local_or_refresh(account)
                now = time.time()
                if all(info.cooldown(side) > now for side in ("left", "right")):
                    return
                for side in ("left", "right"):
                    if self.closing:
                        break
                    self.check_deadline(task)
                    if info.cooldown(side) > time.time():
                        continue
                    try:
                        info = await self.open_side(account, task, side, info)
                    except ApiError as error:
                        if error.code == 70006:
                            info = await self.refresh(account, fresh=True)
                            continue
                        if error.code == 70003:
                            info = await self.refresh(account, fresh=True, force_remote=True)
                            if info.cooldown(side) <= time.time():
                                try:
                                    info = await self.open_side(account, task, side, info)
                                except ApiError as retry_error:
                                    if retry_error.code == 70006:
                                        info = await self.refresh(account, fresh=True)
                                        continue
                                    if retry_error.is_device_sleep or retry_error.is_auth or retry_error.code == 90002:
                                        raise
                                    if retry_error.code in (70004, 10014):
                                        retry = True
                                        break
                                    interrupted = True
                                    retry = True
                                    await self.task_failure(task, retry_error)
                                    saved_state = self._task_state(task)
                                    return
                                else:
                                    continue
                            continue
                        if error.code in (70004, 10014):
                            retry = True
                            break
                        raise
                if not self.closing and not retry:
                    await self.failures.success("check:" + key)
            except OperationStopped:
                return
            except Expired:
                await self.finish(task, "expired", "自动开箱已到期")
            except MaintenanceError:
                retry = True
            except ClicksUnavailable as error:
                interrupted = True
                task.status = "paused"
                task.pause_reason = "clicks"
                task.paused_at = None
                task.next_check = task.expires_at
                await self.failures.success("check:" + key)
                await Store.save(
                    task,
                    Notice(
                        subscription_id=task.subscription_id,
                        account_id=key,
                        text=(
                            f"剩余点击不足，自动开箱已暂停（{error}）。\n"
                            f"请发送 {command_prefix()}增加次数 补足后，再发送 {command_prefix()}恢复。"
                        ),
                    ),
                )
                saved_state = self._task_state(task)
            except UpstreamUnavailableError as error:
                await self.failures.record_network_backoff("check:" + key, "自动开箱", error.details, key, quiet=True)
                retry = True
            except NetworkError as error:
                # 瞬时网络超时与服务端抖动保持 active 自动退避重试，不暂停任务、不打扰用户。
                await self.failures.record_network_backoff("check:" + key, "自动开箱", self.error_detail(error), key)
                retry = True
            except AuthenticationError:
                interrupted = True
                task = await Store.task(key) or task
                task.status = "paused"
                task.pause_reason = "auth"
                task.next_check = task.expires_at
                await Store.save(task)
                saved_state = self._task_state(task)
            except (DeviceRequired, ApiError) as error:
                if isinstance(error, DeviceRequired) or error.is_device_sleep:
                    interrupted = True
                    account = await Store.account(key)
                    if account is None:
                        raise DataError("任务关联的账号数据缺失。")
                    if isinstance(error, ApiError):
                        await self.mark_sleeping(account)
                    reason = (
                        str(error)
                        if account.plugin_device or isinstance(error, DeviceRequired)
                        else self._device_hint(account)
                    )
                    await self._pause_device(account, task, reason)
                    saved_state = self._task_state(task)
                elif error.code == 90002:
                    # 原会话仍有效时不主动再连，避免两个客户端互相断开。
                    interrupted = True
                    task.status = "paused"
                    task.pause_reason = "conflict"
                    task.recovery_pending = False
                    task.next_check = task.expires_at
                    await Store.save(
                        task,
                        Notice(
                            subscription_id=task.subscription_id,
                            account_id=key,
                            text=command_hint(
                                "点击连接被替换，自动开箱已暂停。请核对次数，确认没有共用连接后发送 wt恢复。"
                            ),
                        ),
                    )
                    saved_state = self._task_state(task)
                elif error.code == 10014:
                    retry = True
                else:
                    interrupted = True
                    if error.is_auth:
                        account = await Store.account(key)
                        if account is not None:
                            await self.expire_account(account)
                        task = await Store.task(key) or task
                        task.status = "paused"
                        task.pause_reason = "auth"
                        task.next_check = task.expires_at
                        await Store.save(task)
                        saved_state = self._task_state(task)
                    else:
                        retry = True
                        await self.task_failure(task, error)
                        saved_state = self._task_state(task)
            except WuwaError as error:
                interrupted = True
                retry = True
                await self.task_failure(task, error)
                saved_state = self._task_state(task)
            except SQLAlchemyError as error:
                await self.disable_database(error)
            except Exception as error:
                if (
                    not isinstance(error, (DatabaseWriteTimeout, WriteGateTimeout))
                    and self.failures.attempts("check:" + key) == 0
                ):
                    log_exception("[WuwaTappoUID] 自动开箱出现意外错误", error)
                interrupted = True
                retry = True
                await self.task_failure(task, error)
                saved_state = self._task_state(task)
            finally:
                # 先在内存里排好下次检查，数据库写入或推送再出错也不会让任务停摆。
                if self.database_ready and not self.closing and task.status in ("active", "paused"):
                    task.next_check = self.next_wakeup(task, info, retry)
                    self.schedule(task)
                try:
                    if self.database_ready and interrupted and task.status != "active":
                        await self.queue_results(key, force=True, reason="任务中断，汇总已开结果")
                    if (
                        self.database_ready
                        and task.status in ("active", "paused")
                        and self._task_state(task) != saved_state
                    ):
                        await Store.save(task)
                        await self.failures.success("save:" + key)
                except SQLAlchemyError as error:
                    await self.disable_database(error)
                except Exception as error:
                    if (
                        not isinstance(error, (DatabaseWriteTimeout, WriteGateTimeout))
                        and self.failures.attempts("save:" + key) == 0
                    ):
                        log_exception("[WuwaTappoUID] 保存检查结果失败", error)
                    failure = await self.failures.fail(
                        "save:" + key, "保存检查结果", self.error_detail(error), key, blocked_delay=900
                    )
                    if failure.blocked:
                        self.unschedule(key)
                    else:
                        retry_at = max(time.time() + 60, self.failures.retry_after("save:" + key))
                        task.next_check = retry_at
                        self.schedule(task, run_at=retry_at)
            return task

    async def restore(self) -> None:
        for index, snapshot in enumerate(await Store.active_tasks()):
            if self.closing or not self.database_ready:
                return
            try:
                await self.restore_account(snapshot.account_id, stagger=index * 0.5)
            except (DatabaseWriteTimeout, WriteGateTimeout) as error:
                await self.failures.fail(
                    "restore:" + snapshot.account_id,
                    "启动任务恢复",
                    self.error_detail(error),
                    snapshot.account_id,
                    limit=1,
                )

    async def restore_account(self, key: str, *, stagger: float = 0.0) -> None:
        async with self.account_lock(key):
            # 启动后命令已可能进入，锁内重读，避免覆盖用户刚完成的续期/暂停。
            task = await Store.task(key)
            if task is not None and task.status in ("active", "paused"):
                account = await Store.account(task.account_id)
                if account is not None and account.token_state == "expired":
                    if task.status == "active":
                        task.status = "paused"
                        task.pause_reason = "auth"
                        task.next_check = task.expires_at
                        await Store.save(task)
                    self.schedule(task)
                    return
                changed = False
                if task.status == "active" and (
                    self.failures.blocked("check:" + task.account_id)
                    or self.failures.blocked("save:" + task.account_id)
                ):
                    task.status = "paused"
                    task.pause_reason = "failure"
                    if task.paused_at is None:
                        task.paused_at = time.time()
                    changed = True
                if task.timer_paused:
                    if changed:
                        await Store.save(task)
                    self.unschedule(task.account_id)
                    return
                # 不改变 started_at / expires_at；停机期间不补开历史轮次，轻微错峰避免同时突发。
                task.next_check = task.expires_at if task.status == "paused" else time.time() + stagger
                await Store.save(task)
                self.schedule(task)

    @tracked_method
    async def archive_history(self) -> None:
        if self.closing or not self.database_ready:
            return
        configured = settings.get_config("record_retention_days").data
        if configured != self._archive_days:
            self._archive_days = configured
            self._archive_next = 0
            await self.failures.success("history")
        if time.time() < self._archive_next or self.failures.retry_after("history") > time.time():
            return
        try:
            days = record_retention_days()
            midnight = datetime.now(CHINA).replace(hour=0, minute=0, second=0, microsecond=0)
            cutoff = (midnight - timedelta(days=days - 1)).timestamp()
            daily_cutoff = (midnight - timedelta(days=29)).timestamp()
            inactive_cutoff = time.time() - INACTIVE_RETENTION_DAYS * 86400
            records = other = expired_paused = cleaned_accounts = 0
            stale_candidates = await HistoryArchive.stale_paused_task_accounts(inactive_cutoff)
            for stale_key in stale_candidates:
                if self.closing or not self.database_ready:
                    return
                if self.account_lock(stale_key).locked():
                    continue
                async with self.account_lock(stale_key):
                    if await HistoryArchive.expire_stale_paused_task(stale_key, inactive_cutoff):
                        self.unschedule(stale_key)
                        expired_paused += 1
            inactive_candidates = await HistoryArchive.inactive_account_candidates(inactive_cutoff)
            for candidate_key in inactive_candidates:
                if self.closing or not self.database_ready:
                    return
                if self.account_lock(candidate_key).locked():
                    continue
                owners = await Store.account_owners(candidate_key)
                if any(self.user_lock(owner_id).locked() for owner_id in owners):
                    continue
                async with self.account_lock(candidate_key):
                    deleted, retired_token = await HistoryArchive.delete_inactive_account(
                        candidate_key, inactive_cutoff
                    )
                    if deleted:
                        self.unschedule(candidate_key)
                        if retired_token:
                            self.api.retire_token(retired_token)
                        self.api.retire_account(candidate_key.rsplit(":", 1)[-1])
                        await self.failures.reset_account(candidate_key)
                        cleaned_accounts += 1
            archived_more = False
            for _ in range(10):
                if self.closing or not self.database_ready:
                    return
                archived = await HistoryArchive.archive_batch(cutoff, daily_cutoff)
                cleaned = await HistoryArchive.cleanup_batch(cutoff, daily_cutoff, inactive_cutoff)
                records += archived.archived
                other += cleaned
                if archived.quarantined:
                    logger.error(
                        f"[WuwaTappoUID] 已隔离异常开箱流水 {len(archived.quarantined)} 条，"
                        f"流水ID {','.join(archived.quarantined[:10])}。",
                        exc_info=False,
                    )
                    await self.failures.fail(
                        "history-data",
                        "开箱详情异常",
                        "异常原始流水已保留，请检查 archive_error 并修正详情。",
                        limit=1,
                    )
                if not archived.processed and not cleaned:
                    archived_more = False
                    break
                archived_more = True
                await asyncio.sleep(0.1)
            await self.cleanup_subscriptions()
            has_more = archived_more or len(stale_candidates) >= 100 or len(inactive_candidates) >= 20
            # 有积压时下分钟继续，空闲时每小时检查；配置变化在下一次分钟巡检生效。
            self._archive_next = time.time() + (60 if has_more else 3600)
            await self.failures.success("history")
            if records or other or expired_paused or cleaned_accounts:
                parts = [f"开箱流水 {records} 条，已完成记录及过期按日汇总 {other} 条"]
                if expired_paused:
                    parts.append(f"超期冻结任务 {expired_paused} 个")
                if cleaned_accounts:
                    parts.append(f"超 {INACTIVE_RETENTION_DAYS} 天不活跃账号 {cleaned_accounts} 个")
                logger.info(f"[WuwaTappoUID] 历史归档完成：{'，'.join(parts)}。")
        except SQLAlchemyError as error:
            await self.disable_database(error)
        except Exception as error:
            if (
                not isinstance(error, (DatabaseWriteTimeout, WriteGateTimeout))
                and self.failures.attempts("history") == 0
            ):
                log_exception("[WuwaTappoUID] 历史归档出现异常", error)
            await self.failures.fail("history", "历史归档", self.error_detail(error), delay=300, blocked_delay=1800)

    @tracked_method
    @background_task
    @with_read_cache
    async def maintain(self) -> None:
        """每分钟执行：补排丢失了下次检查的任务、保活临期 token，再按需补发待提交的通知。"""
        if self.closing or not self.database_ready:
            return
        # 冷却期内不重试；达到告警阈值后冷却结束仍继续尝试，成功即恢复，不必等重启。
        if self.failures.retry_after("maintain") > time.time():
            return
        try:
            with measure("maintain"):
                await self._maintain()
                await self.cards.prune_caches()
                await self.cleanup_subscriptions()
                self.failures.prune_stale()
                self.prune_idle_locks()
            await self.failures.success("maintain")
        except SQLAlchemyError as error:
            await self.disable_database(error)
        except (MaintenanceError, OperationStopped):
            return
        except Exception as error:
            if (
                not isinstance(error, (DatabaseWriteTimeout, WriteGateTimeout))
                and self.failures.attempts("maintain") == 0
            ):
                log_exception("[WuwaTappoUID] 后台巡检出现意外错误", error)
            await self.failures.fail("maintain", "后台巡检", self.error_detail(error))

    async def _maintain(self) -> None:
        should_wake = False
        if not self.closing:
            for key in tuple(self._pending_opens):
                if self.closing:
                    break
                if self.account_lock(key).locked() or not self.failures.cooldown_ready("open-save:" + key):
                    continue
                async with self.account_lock(key):
                    try:
                        if await self._flush_pending_opens(key) > 0:
                            await self.queue_results(key)
                            should_wake = True
                        await self.failures.success("open-save:" + key)
                    except SQLAlchemyError:
                        raise
                    except Exception as error:
                        await self.failures.fail(
                            "open-save:" + key, "开箱流水补写", self.error_detail(error), key, blocked_delay=300
                        )
            if self._pending_synthesis and self.failures.cooldown_ready("synthesis-save"):
                try:
                    await self._flush_pending_synthesis()
                    await self.failures.success("synthesis-save")
                except SQLAlchemyError:
                    raise
                except Exception as error:
                    await self.failures.fail(
                        "synthesis-save", "合成流水补写", self.error_detail(error), blocked_delay=300
                    )
            for task in await Store.active_tasks():
                if task.timer_paused:
                    continue
                key = task.account_id
                if task.recovery_pending and nightly.eligible(task):
                    await nightly.check_task(self, task, None)
                    continue
                save_blocked = self.failures.blocked("save:" + key)
                if save_blocked and not self.failures.cooldown_ready("save:" + key):
                    continue
                if task.status == "active" and self.failures.blocked("check:" + key):
                    continue
                # 正在检查的账号持有账号锁，收尾时会自己排下一次。
                if scheduler.get_job(self.job_id(key)) is None and not self.account_lock(key).locked():
                    async with self.account_lock(key):
                        fresh_task = await Store.task(key)
                        if (
                            fresh_task is None
                            or fresh_task.status not in ("active", "paused")
                            or fresh_task.timer_paused
                            or scheduler.get_job(self.job_id(key)) is not None
                        ):
                            continue
                        if save_blocked:
                            await self.failures.reset("save:" + key)
                        else:
                            logger.warning("[WuwaTappoUID] 发现没有排期的宝箱任务，已重新安排检查。")
                        fresh_task.next_check = fresh_task.expires_at if fresh_task.status == "paused" else time.time()
                        self.schedule(fresh_task)
                        await self.failures.success("restore:" + key)
            for key in await Store.result_accounts():
                if self.account_lock(key).locked() or not self.failures.cooldown_ready("results:" + key):
                    continue
                async with self.account_lock(key):
                    try:
                        await self.queue_results(key)
                        should_wake = True
                        await self.failures.success("results:" + key)
                    except SQLAlchemyError:
                        raise
                    except (MaintenanceError, OperationStopped):
                        continue
                    except Exception as error:
                        await self.failures.fail(
                            "results:" + key, "开箱结果汇总", self.error_detail(error), key, blocked_delay=900
                        )
            now = time.time()
            for key in await Store.renewable_accounts(now + TOKEN_RENEW_WINDOW, now):
                if self.closing:
                    break
                if (
                    self.account_lock(key).locked()
                    or not self.failures.cooldown_ready("renew:" + key)
                    or not self.failures.network_ready("renew:" + key)
                ):
                    continue
                async with self.account_lock(key):
                    account = await Store.account(key)
                    if account is None or account.token_state != "ready" or not account.token:
                        continue
                    try:
                        await self.renew_token_if_needed(account)
                        if account.device_sleeping:
                            task = await Store.task(key)
                            if task and task.status == "active" and nightly.eligible(task):
                                reason = (
                                    command_hint("设备休眠，可发送 wt恢复。")
                                    if account.plugin_device
                                    else self._device_hint(account)
                                )
                                await self._pause_device(account, task, reason)
                                self.schedule(task)
                                await self.queue_results(key, force=True, reason="设备休眠，汇总已开结果")
                                should_wake = True
                    except AuthenticationError:
                        should_wake = True
                        continue
                    except (DatabaseWriteTimeout, WriteGateTimeout) as error:
                        await self.failures.fail(
                            "renew:" + key,
                            "后台token续期",
                            self.error_detail(error),
                            key,
                            delay=TOKEN_RENEW_RETRY,
                            blocked_delay=TOKEN_RENEW_BLOCKED_RETRY,
                        )
                        continue
                    except (MaintenanceError, OperationStopped):
                        break
        if should_wake:
            self.wake_notices()

    def release_notice_image(self, key: str) -> None:
        return notifications.release_notice_image(self, key)

    def cached_notice_image(
        self, key: str, *, text: str | None = None, new_checked: bool | None = None
    ) -> tuple[bytes, ...] | None:
        return notifications.cached_notice_image(self, key, text=text, new_checked=new_checked)

    def cache_notice_image(
        self,
        key: str,
        revision: int,
        name: str,
        prefix: str,
        body: tuple[bytes, ...],
        *,
        text: str = "",
        new_checked: bool = False,
    ) -> None:
        return notifications.cache_notice_image(
            self, key, revision, name, prefix, body, text=text, new_checked=new_checked
        )

    async def notice_messages(
        self,
        notice: Notice,
        event: Event,
        account: Account | None,
        contexts: dict[str, ResultContext],
        *,
        bag_degraded: bool = False,
    ) -> list[Message]:
        return await notifications.notice_messages(self, notice, event, account, contexts, bag_degraded=bag_degraded)

    @tracked_method
    @background_task
    async def flush_notices(self) -> None:
        return await notifications.flush_notices(self)

    async def _flush_notices(self) -> None:
        return await notifications._flush_notices(self)

    async def _flush_account_notices(self, key: str) -> None:
        return await notifications._flush_account_notices(self, key)

    async def _send_notice_group(
        self,
        key: str,
        subscription_id: int,
        event: Event,
        notices: list[Notice],
        account: Account | None,
        progress: list[Progress] | None,
        *,
        bag_degraded: bool = False,
    ) -> bool:
        return await notifications._send_notice_group(
            self, key, subscription_id, event, notices, account, progress, bag_degraded=bag_degraded
        )
