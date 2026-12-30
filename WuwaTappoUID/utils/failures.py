"""仅监测后台持续异常并提醒主人，不限制用户命令。"""

import asyncio
import json
import time
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

from gsuid_core.aps import scheduler
from gsuid_core.config import core_config
from gsuid_core.gss import gss
from gsuid_core.logger import logger
from gsuid_core.subscribe import gs_subscribe
from pydantic import BaseModel, Field, ValidationError

from .formatting import date_text, mask_cuid
from .settings import master_alerts_enabled, retry_limit

ALERT_JOB = "WuwaTappoUID:alerts"
NETWORK_BACKOFF_DELAYS = (60, 180, 300, 900)
_EPHEMERAL_PREFIXES = ("login-local:", "login-worker:", "login-write:", "route:")


class Failure(BaseModel):
    attempts: int = 0
    blocked: bool = False
    retry_after: float = 0
    account_id: str = ""
    updated_at: float = 0


class MasterAlert(BaseModel):
    text: str
    account_id: str = ""
    attempts: int = 0
    retry_after: float = 0
    delivered: list[str] = Field(default_factory=list)


class FailureState(BaseModel):
    alerts: list[MasterAlert] = Field(default_factory=list)


class Failures:
    def __init__(self, root: Path) -> None:
        self.path = root / "failure_state.json"
        self.state = FailureState()
        self._failures: dict[str, Failure] = {}
        self._network_backoffs: dict[str, tuple[int, float, str]] = {}
        self.last_failure: tuple[float, str] | None = None
        self._lock = asyncio.Lock()
        self._send_lock = asyncio.Lock()
        self._write_lock = asyncio.Lock()

    async def load(self) -> None:
        if self.path.exists():
            try:
                raw = json.loads(await asyncio.to_thread(self.path.read_text, "utf-8"))
                # 旧命令封禁和告警ID管理状态不再使用；新状态只保存待发送提醒。
                if isinstance(raw, dict) and isinstance(raw.get("alerts"), list):
                    self.state = FailureState.model_validate(raw)
            except (OSError, ValueError, ValidationError) as error:
                logger.warning(f"[WuwaTappoUID] 故障告警状态文件损坏，已重置待发告警：{type(error).__name__}。")
                self.state = FailureState()
        if not master_alerts_enabled():
            await self._discard_alerts()

    def allows(self, key: str) -> bool:
        item = self._failures.get(key)
        return item is None or (not item.blocked and item.retry_after <= time.time())

    def cooldown_ready(self, key: str) -> bool:
        return self.retry_after(key) <= time.time()

    async def wake_notifications(self) -> None:
        async with self._lock:
            for key, item in self._failures.items():
                if key == "notice_loop" or key.startswith(("notice-account:", "notice:")):
                    item.retry_after = 0
            for key, (attempts, _, account_id) in list(self._network_backoffs.items()):
                if key == "notice_loop" or key.startswith(("notice-account:", "notice-bag:", "notice:")):
                    self._network_backoffs[key] = (attempts, 0.0, account_id)

    def wake_upstream_recovery(self) -> None:
        for key, (attempts, _, account_id) in list(self._network_backoffs.items()):
            if key == "resources" or key.startswith(("check:", "notice-bag:", "renew:")):
                self._network_backoffs[key] = (attempts, 0.0, account_id)

    def network_retry_after(self, key: str) -> float:
        item = self._network_backoffs.get(key)
        return item[1] if item is not None else 0.0

    def network_ready(self, key: str) -> bool:
        return self.network_retry_after(key) <= time.time()

    def network_attempts(self, key: str) -> int:
        item = self._network_backoffs.get(key)
        return item[0] if item is not None else 0

    async def record_network_backoff(
        self, key: str, phase: str, detail: str, account_id: str = "", *, quiet: bool = False
    ) -> float:
        async with self._lock:
            attempts, _, _ = self._network_backoffs.get(key, (0, 0.0, account_id))
            attempts += 1
            delay = NETWORK_BACKOFF_DELAYS[min(attempts - 1, len(NETWORK_BACKOFF_DELAYS) - 1)]
            retry_after = time.time() + delay
            self._network_backoffs[key] = (attempts, retry_after, account_id)
            if not quiet:
                target = f"CUID {mask_cuid(account_id.rsplit(':', 1)[-1])}" if account_id else "插件"
                if attempts == 1:
                    logger.warning(f"[WuwaTappoUID] {target} · {phase}网络波动，{delay // 60}分钟后自动重试：{detail}")
                elif attempts == 3:
                    logger.warning(
                        f"[WuwaTappoUID] {target} · {phase}网络仍未恢复（第{attempts}次），后续每15分钟自动重试。"
                    )
                else:
                    logger.debug(f"[WuwaTappoUID] {target} · {phase}网络退避第{attempts}次：{detail}")
            return retry_after

    def clear_network_backoff(self, key: str) -> None:
        previous = self._network_backoffs.pop(key, None)
        if previous is not None and previous[0] >= 2:
            logger.info(f"[WuwaTappoUID] 后台阶段 {key.split(':', 1)[0]} 网络已恢复。")

    def attempts(self, key: str) -> int:
        item = self._failures.get(key)
        return item.attempts if item else 0

    def blocked(self, key: str) -> bool:
        item = self._failures.get(key)
        return item is not None and item.blocked

    def retry_after(self, key: str) -> float:
        item = self._failures.get(key)
        return item.retry_after if item else 0

    @staticmethod
    def delay(attempts: int) -> int:
        return (60, 300, 900)[min(max(attempts - 1, 0), 2)]

    @staticmethod
    def _write(path: Path, data: bytes) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        temporary = path.with_name(f".{path.name}.{uuid4().hex[:8]}.tmp")
        try:
            temporary.write_bytes(data)
            temporary.replace(path)
        except BaseException:
            temporary.unlink(missing_ok=True)
            raise

    async def _save(self) -> None:
        async with self._write_lock:
            try:
                payload = self.state.model_dump_json().encode()
                await asyncio.to_thread(self._write, self.path, payload)
            except OSError as error:
                logger.warning(f"[WuwaTappoUID] 故障告警状态落盘失败：{type(error).__name__}。")

    async def _discard_alerts(self) -> None:
        if self.state.alerts:
            self.state.alerts.clear()
            await self._save()

    def wake_alerts(self, *, reset_cooldown: bool = False) -> None:
        if reset_cooldown:
            for alert in self.state.alerts:
                alert.retry_after = 0
        job = scheduler.get_job(ALERT_JOB)
        if job is not None:
            job.modify(next_run_time=datetime.now(timezone.utc))

    def prune_stale(self, *, max_age: float = 86400) -> None:
        cutoff = time.time() - max_age
        for key, item in list(self._failures.items()):
            if key.startswith(_EPHEMERAL_PREFIXES) and max(item.updated_at, item.retry_after) < cutoff:
                self._failures.pop(key, None)
        for key, (_, retry_after, _) in list(self._network_backoffs.items()):
            if key.startswith(_EPHEMERAL_PREFIXES) and retry_after < cutoff:
                self._network_backoffs.pop(key, None)

    async def fail(
        self,
        key: str,
        phase: str,
        detail: str,
        account_id: str = "",
        *,
        limit: int | None = None,
        delay: int | None = None,
        blocked_delay: int | None = None,
    ) -> Failure:
        should_save = False
        async with self._lock:
            now = time.time()
            self.last_failure = now, phase
            item = self._failures.setdefault(key, Failure(account_id=account_id, updated_at=now))
            if account_id and not item.account_id:
                item.account_id = account_id
            item.updated_at = now
            maximum = retry_limit() if limit is None else limit
            if item.blocked:
                # blocked 只表示告警已发；巡检入口仍会冷却重试，这里续上冷却时间。
                cooldown = self.delay(3) if blocked_delay is None else blocked_delay
                item.retry_after = now + cooldown
                logger.warning(f"[WuwaTappoUID] 后台阶段 {key.split(':', 1)[0]} 冷却重试仍未恢复：{detail}")
                return item.model_copy()
            item.attempts += 1
            item.blocked = item.attempts >= maximum
            item.retry_after = now + (self.delay(item.attempts) if delay is None else delay)
            if item.blocked and blocked_delay is not None:
                item.retry_after = now + blocked_delay
            target = f"CUID {mask_cuid(account_id.rsplit(':', 1)[-1])}" if account_id else "插件"
            summary = f"{target} · {phase} · 连续后台异常 {item.attempts}/{maximum}"
            if item.blocked:
                if master_alerts_enabled():
                    self.state.alerts.append(
                        MasterAlert(
                            text=f"WT后台异常提醒\n发生时间：{date_text(now)}\n{summary}\n{detail}"
                            "\n请主人检查日志、接口或数据库。任务和原始结果保留。",
                            account_id=account_id,
                        )
                    )
                    should_save = True
                    logger.error(f"[WuwaTappoUID] {summary}，已达到告警阈值并提醒主人。{detail}", exc_info=False)
                else:
                    logger.error(f"[WuwaTappoUID] {summary}，已达到异常阈值；主人告警已关闭。{detail}", exc_info=False)
            elif item.attempts == 1:
                logger.warning(f"[WuwaTappoUID] {summary}。{detail}")
            else:
                logger.warning(f"[WuwaTappoUID] {summary}，异常仍持续。")
            snapshot = item.model_copy()
        if should_save:
            await self._save()
            self.wake_alerts()
        return snapshot

    async def success(self, key: str) -> None:
        self.resolve_sync(key)

    def resolve_sync(self, key: str) -> None:
        self.clear_network_backoff(key)
        if key in self._failures:
            del self._failures[key]
            logger.info(f"[WuwaTappoUID] 后台阶段 {key.split(':', 1)[0]} 已恢复。")

    async def reset(self, key: str) -> None:
        """清除某阶段的失败计数，让下一轮重新尝试；不代表该阶段已恢复，所以不记恢复日志。"""
        self._failures.pop(key, None)
        self._network_backoffs.pop(key, None)

    async def reset_account(self, account_id: str) -> None:
        for key in [key for key, value in self._failures.items() if value.account_id == account_id]:
            del self._failures[key]
        for key in [key for key, value in self._network_backoffs.items() if value[2] == account_id]:
            del self._network_backoffs[key]

    async def flush_alerts(self) -> None:
        async with self._send_lock:
            if not master_alerts_enabled():
                await self._discard_alerts()
                return
            if not gss.active_bot:
                return
            for alert in list(self.state.alerts):
                if not master_alerts_enabled():
                    await self._discard_alerts()
                    return
                if alert.retry_after > time.time():
                    continue
                alert.attempts += 1
                alert.retry_after = time.time() + self.delay(alert.attempts)
                if alert.attempts > retry_limit():
                    self.state.alerts.remove(alert)
                    await self._save()
                    continue
                await self._save()
                try:
                    async with asyncio.timeout(15):
                        masters = {str(value) for value in core_config.get_config("masters")}
                        targets = {
                            f"{sub.bot_id}:{sub.user_id}": sub
                            for sub in await gs_subscribe.get_subscribe("主人用户")
                            if str(sub.user_id) in masters
                        }
                        if not targets:
                            raise RuntimeError("主人订阅不可用")
                        for target, sub in targets.items():
                            if not master_alerts_enabled():
                                await self._discard_alerts()
                                return
                            if target in alert.delivered:
                                continue
                            if await sub.send(alert.text, force_direct=True) != 0:
                                raise RuntimeError("主人消息未提交")
                            alert.delivered.append(target)
                            await self._save()
                except Exception as error:
                    if alert.attempts == 1 or alert.attempts >= retry_limit():
                        logger.warning(
                            f"[WuwaTappoUID] 主人提醒投递失败 {alert.attempts}/{retry_limit()}："
                            f"{type(error).__name__}。"
                        )
                    if alert.attempts < retry_limit():
                        continue
                    logger.error(
                        "[WuwaTappoUID] 主人提醒投递已达到上限，不再自动重发；请查看后台日志。", exc_info=False
                    )
                self.state.alerts.remove(alert)
                await self._save()
