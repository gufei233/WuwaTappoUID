"""跨插件热重载保存实例归属，等待在途操作收尾后交接。"""

import asyncio
from collections.abc import Awaitable, Callable
from contextvars import ContextVar
from functools import wraps
from typing import TYPE_CHECKING, ParamSpec, Protocol, TypeVar, runtime_checkable

from gsuid_core.aps import scheduler
from gsuid_core.logger import logger
from gsuid_core.webconsole.app_app import app
from pydantic import JsonValue, ValidationError

from .diagnostics import current_diagnostics, log_exception
from .schema import WuwaError

if TYPE_CHECKING:
    from .api import WuwaAPI
    from .login import LoginManager
    from .resources import Resources
    from .service import Service

P = ParamSpec("P")
R = TypeVar("R")
_current: ContextVar["RuntimeOwner | None"] = ContextVar("wt_runtime_owner", default=None)


class RuntimeHandle(Protocol):
    generation: int
    accepting: bool
    started: bool
    _start_requested: bool
    initialize: Callable[[], Awaitable[None]]
    start_jobs: Callable[[], Awaitable[None]]
    login: "LoginManager"
    service: "Service"

    def stop(self) -> None: ...
    async def drain(self, *, shutting_down: bool = False) -> dict[str, JsonValue]: ...
    async def _run_registered(
        self, operation: Callable[P, Awaitable[R]], *args: P.args, cancellable: bool = False, **kwargs: P.kwargs
    ) -> R: ...


@runtime_checkable
class SlotHandle(Protocol):
    generation: int
    current: RuntimeHandle | None
    latest: RuntimeHandle | None
    activation: asyncio.Task[None] | None
    lock: asyncio.Lock
    transfer: dict[str, JsonValue]


class RuntimeBound(Protocol):
    runtime: "RuntimeOwner"


class RuntimeSlot:
    def __init__(self) -> None:
        self.generation = 0
        self.current: RuntimeHandle | None = None
        self.latest: RuntimeOwner | None = None
        self.activation: asyncio.Task[None] | None = None
        self.lock = asyncio.Lock()
        self.transfer: dict[str, JsonValue] = {}


if not hasattr(app.state, "wuwatappouid_runtime"):
    # 接管 0.1.51 已在同一进程中创建的运行实例。
    if hasattr(app, "extra") and "wuwatappouid_runtime" in app.extra:
        app.state.wuwatappouid_runtime = app.extra["wuwatappouid_runtime"]
    else:
        app.state.wuwatappouid_runtime = RuntimeSlot()
slot = app.state.wuwatappouid_runtime
if not isinstance(slot, SlotHandle):
    raise RuntimeError("WT 生命周期槽格式不正确，请完整重启 GsCore。")


class RuntimeOwner:
    def __init__(self, service: "Service", api: "WuwaAPI", resources: "Resources", login: "LoginManager") -> None:
        self.service, self.api, self.resources, self.login = service, api, resources, login
        slot.generation += 1
        self.generation = slot.generation
        self.accepting = False
        self.started = False
        self._start_requested = False
        self.tasks: set[asyncio.Task[object]] = set()
        self.read_tasks: set[asyncio.Task[object]] = set()
        self._draining: asyncio.Task[dict[str, JsonValue]] | None = None
        self.initialize: Callable[[], Awaitable[None]]
        self.start_jobs: Callable[[], Awaitable[None]]
        if slot.current is not None:
            slot.current.stop()
        if slot.latest is not None and slot.latest is not slot.current:
            slot.latest.stop()
        slot.latest = self
        service.runtime = self

    @property
    def active(self) -> bool:
        return self.accepting and slot.latest is self

    def stop(self) -> None:
        self.accepting = False
        self.service.closing = True
        self.api.stopping = True
        self.login.stop_workers()
        if slot.current is self:
            for job in scheduler.get_jobs():
                if job.id.startswith("WuwaTappoUID:"):
                    job.remove()
        for task in tuple(self.read_tasks):
            task.cancel()

    async def run(
        self, operation: Callable[P, Awaitable[R]], *args: P.args, cancellable: bool = False, **kwargs: P.kwargs
    ) -> R:
        if _current.get() is self:
            return await operation(*args, **kwargs)
        if not self.active:
            raise WuwaError("插件正在重新加载，请稍后重试。")

        return await self._run_registered(operation, *args, cancellable=cancellable, **kwargs)

    async def _run_registered(
        self, operation: Callable[P, Awaitable[R]], *args: P.args, cancellable: bool = False, **kwargs: P.kwargs
    ) -> R:
        task = self._create_task(operation, *args, cancellable=cancellable, **kwargs)
        try:
            return await asyncio.shield(task)
        except asyncio.CancelledError:
            await asyncio.gather(task, return_exceptions=True)
            raise

    def _create_task(
        self, operation: Callable[P, Awaitable[R]], *args: P.args, cancellable: bool = False, **kwargs: P.kwargs
    ) -> asyncio.Task[R]:
        async def invoke() -> R:
            token = _current.set(self)
            diagnostic_token = current_diagnostics.set(self.service.diagnostics)
            try:
                return await operation(*args, **kwargs)
            finally:
                current_diagnostics.reset(diagnostic_token)
                _current.reset(token)

        task = asyncio.create_task(invoke())
        self.tasks.add(task)
        if cancellable:
            self.read_tasks.add(task)

        def finished(done: asyncio.Task[R]) -> None:
            self.tasks.discard(done)
            self.read_tasks.discard(done)

        task.add_done_callback(finished)
        return task

    def start_background(
        self, operation: Callable[P, Awaitable[R]], *args: P.args, **kwargs: P.kwargs
    ) -> asyncio.Task[R]:
        if not self.active:
            raise WuwaError("插件正在重新加载，请稍后重试。")
        # 后台创建必须显式登记，不能依赖继承的 _current 上下文。
        task = self._create_task(operation, *args, **kwargs)

        def report(done: asyncio.Task[R]) -> None:
            if done.cancelled():
                return
            error = done.exception()
            if error is not None:
                log_exception("[WuwaTappoUID] 后台任务异常", error)

        task.add_done_callback(report)
        return task

    def background_entry(
        self, operation: Callable[P, Awaitable[None]], *, cancellable: bool = False
    ) -> Callable[P, Awaitable[None]]:
        @wraps(operation)
        async def wrapped(*args: P.args, **kwargs: P.kwargs) -> None:
            if not self.active:
                return
            try:
                await self.run(operation, *args, cancellable=cancellable, **kwargs)
            except WuwaError:
                if not self.active:
                    return
                raise

        return wrapped

    async def drain(self, *, shutting_down: bool = False) -> dict[str, JsonValue]:
        if self._draining is None:
            self._draining = asyncio.create_task(self._drain(shutting_down=shutting_down))
        return await asyncio.shield(self._draining)

    async def shutdown(self) -> None:
        self.stop()
        async with slot.lock:
            if slot.latest is self:
                slot.latest = None
            if slot.current is self:
                slot.current = None
            await self.drain(shutting_down=True)

    async def _drain(self, *, shutting_down: bool = False) -> dict[str, JsonValue]:
        self.stop()
        if self.tasks:
            pending = asyncio.gather(*tuple(self.tasks), return_exceptions=True)
            if shutting_down:
                try:
                    async with asyncio.timeout(15):
                        await asyncio.shield(pending)
                except TimeoutError:
                    logger.warning("[WuwaTappoUID] 进程退出等待在途任务超时，已强制取消剩余后台任务。")
                    for task in tuple(self.tasks):
                        task.cancel()
                    await pending
            else:
                try:
                    async with asyncio.timeout(60):
                        await asyncio.shield(pending)
                except TimeoutError:
                    await self.service.failures.fail(
                        "reload", "热重载交接", "旧操作仍未结束，新实例继续等待。", limit=1
                    )
                    # ALERT_JOB 已在 stop() 移除，直接尝试投递告警，避免卡死期间主人收不到提醒。
                    await self.service.failures.flush_alerts()
                    await pending
        await self.service.flush_all_pending_writes()
        await self.resources.close()
        checkpoints = self.login.export_checkpoints()
        pending_writes = self.service.export_pending_writes()
        failures = {key: value.model_dump(mode="json") for key, value in self.service.failures._failures.items()}
        await self.api.close()
        self.service.cards._avatars.clear()
        self.service._notice_images.clear()
        from .render_cache import images

        images.items.clear()
        images.bytes = 0
        return {"checkpoints": checkpoints, "pending_writes": pending_writes, "failures": failures}

    async def activate(self, *, start: bool = False) -> None:
        self._start_requested = self._start_requested or start
        if slot.current is self and (self.started or not start):
            return
        if slot.activation is None or slot.activation.done():
            slot.activation = asyncio.create_task(_activate_latest())
        await asyncio.shield(slot.activation)
        if start and slot.current is self and not self.started:
            await self.activate(start=True)


def _import_failures(owner: RuntimeHandle, transfer: dict[str, JsonValue]) -> None:
    from .failures import Failure

    failure_data = transfer.get("failures", {})
    if not isinstance(failure_data, dict):
        return
    restored: dict[str, Failure] = {}
    for key, value in failure_data.items():
        try:
            restored[key] = Failure.model_validate(value)
        except ValidationError:
            continue
    owner.service.failures._failures = {**restored, **owner.service.failures._failures}


async def _activate_latest() -> None:
    async with slot.lock:
        transfer = slot.transfer
        current = slot.current
        latest = slot.latest
        if current is not None and current is latest:
            if latest is not None and latest._start_requested and not latest.started and not latest.service.closing:
                latest.accepting = True
                try:
                    await latest._run_registered(latest.start_jobs)
                except BaseException:
                    latest.accepting = False
                    raise
                latest.started = True
            if slot.latest is latest:
                return
            current = latest
        if current is not None:
            transfer = await current.drain()
            slot.transfer = transfer
            slot.current = None
        while slot.latest is not None:
            owner = slot.latest
            if owner.service.closing:
                return
            owner.login.import_checkpoints(transfer.get("checkpoints", []))
            if "pending_writes" in transfer:
                owner.service.import_pending_writes(transfer["pending_writes"])
            # 在 initialize 之前导入旧失败计数，确保本次初始化成功/会话导入恢复不会被旧状态覆盖。
            _import_failures(owner, transfer)
            await owner._run_registered(owner.initialize)
            if slot.latest is not owner or owner.service.closing:
                transfer = await owner.drain()
                slot.transfer = transfer
                continue
            slot.current = owner
            slot.transfer = {}
            if owner._start_requested:
                owner.accepting = True
                try:
                    await owner._run_registered(owner.start_jobs)
                except BaseException:
                    owner.accepting = False
                    raise
                owner.started = True
            if slot.latest is not owner or owner.service.closing:
                transfer = await owner.drain()
                slot.transfer = transfer
                slot.current = None
                continue
            logger.info(f"[WuwaTappoUID] 运行实例 {owner.generation} 已完成初始化和任务交接。")
            return


def tracked(owner: Callable[[], RuntimeOwner]) -> Callable[[Callable[P, Awaitable[R]]], Callable[P, Awaitable[R]]]:
    def decorate(operation: Callable[P, Awaitable[R]]) -> Callable[P, Awaitable[R]]:
        @wraps(operation)
        async def wrapped(*args: P.args, **kwargs: P.kwargs) -> R:
            return await owner().run(operation, *args, **kwargs)

        return wrapped

    return decorate


def tracked_method(operation: Callable[..., Awaitable[R]]) -> Callable[..., Awaitable[R]]:
    @wraps(operation)
    async def wrapped(self: RuntimeBound, *args: object, **kwargs: object) -> R:
        return await self.runtime.run(operation, self, *args, **kwargs)

    return wrapped
