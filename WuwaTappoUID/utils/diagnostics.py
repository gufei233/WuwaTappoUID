"""有限的阶段耗时记录；只记录调用方提供的非敏感标签和异常类型。"""

import asyncio
import time
import traceback
from collections.abc import Awaitable, Callable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from functools import wraps
from typing import ParamSpec, TypeVar

from gsuid_core.logger import logger

P = ParamSpec("P")
R = TypeVar("R")
_IGNORED_STAGE_ERRORS = frozenset({"CancelledError", "ApiError", "AuthenticationError", "OperationStopped"})


def log_exception(message: str, error: BaseException) -> None:
    """仅输出异常类型与源码栈帧，不格式化异常值或局部变量，防止泄露凭据。"""
    frames = "".join(traceback.format_tb(error.__traceback__))
    logger.error(f"{message}：{type(error).__name__}\n{frames}", exc_info=False)


@dataclass
class StageResult:
    finished_at: float
    seconds: float
    error: str


class Diagnostics:
    def __init__(self) -> None:
        self.stages: dict[str, StageResult] = {}
        self.last_error: tuple[str, str] | None = None


current_diagnostics: ContextVar[Diagnostics | None] = ContextVar("wt_diagnostics", default=None)


@contextmanager
def measure(stage: str, *, label: str = "", slow: float = 5, debug: bool = False) -> Iterator[None]:
    started = time.monotonic()
    error = ""
    cancelled = False
    try:
        yield
    except BaseException as caught:
        cancelled = isinstance(caught, asyncio.CancelledError)
        error = type(caught).__name__
        raise
    finally:
        seconds = time.monotonic() - started
        diagnostics = current_diagnostics.get()
        if diagnostics is not None and not cancelled:
            diagnostics.stages[stage] = StageResult(time.time(), seconds, error)
            if error and error not in _IGNORED_STAGE_ERRORS:
                diagnostics.last_error = stage, error
        summary = f"[WuwaTappoUID] 阶段 {stage}{' · ' + label if label else ''} 耗时 {seconds:.2f}s"
        if error:
            summary += f"，异常 {error}"
        # HTTP 异常由接口层与故障退避层汇总输出完整上下文，避免同一笔超时重复打印多条慢阶段警告。
        if not cancelled and seconds >= slow and not (error and stage in ("http", "login-http")):
            logger.warning(summary)
        elif debug:
            logger.debug(summary)


def timed(stage: str, *, slow: float = 5) -> Callable[[Callable[P, Awaitable[R]]], Callable[P, Awaitable[R]]]:
    def decorate(operation: Callable[P, Awaitable[R]]) -> Callable[P, Awaitable[R]]:
        @wraps(operation)
        async def wrapped(*args: P.args, **kwargs: P.kwargs) -> R:
            with measure(stage, slow=slow):
                return await operation(*args, **kwargs)

        return wrapped

    return decorate


class MeasuredLock(asyncio.Lock):
    def __init__(self, stage: str) -> None:
        super().__init__()
        self.stage = stage

    async def acquire(self) -> bool:
        with measure(self.stage, slow=2):
            return await super().acquire()
