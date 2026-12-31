"""分批归档与清理；累计入账和删除原始流水始终在同一写事务内。"""

from dataclasses import dataclass
from datetime import datetime

from gsuid_core.utils.database.base_models import with_read_session, with_session
from sqlalchemy import and_, delete, func, or_, update
from sqlalchemy.ext.asyncio import AsyncSession
from sqlmodel import col, select

from .database import (
    Account,
    AccountLink,
    Binding,
    ChestRecord,
    ChestSummary,
    ChestTask,
    LoginSession,
    Notice,
    RecoverySchedule,
    SynthesisRecord,
)
from .schema import DataError
from .statistics import CHINA, read_result

BATCH_SIZE = 100
INACTIVE_BATCH_SIZE = 20


@dataclass(frozen=True)
class ArchiveBatchResult:
    processed: int
    archived: int
    quarantined: tuple[str, ...]


@dataclass
class _SummaryDelta:
    first_at: float
    quantity: int = 0
    clicks: int = 0
    fallback_result: str = ""
    named_result: str = ""


class HistoryArchive:
    @classmethod
    @with_session
    async def archive_batch(cls, session: AsyncSession, cutoff: float, daily_cutoff: float) -> ArchiveBatchResult:
        delivered = (
            select(Notice.id)
            .where(Notice.id == ChestRecord.notice_id, col(Notice.delivery_state).in_(["submitted", "unroutable"]))
            .correlate(ChestRecord)
            .exists()
        )
        completed_notice = or_(col(ChestRecord.notice_id).in_(["legacy", "filtered"]), delivered)
        eligible = or_(
            and_(ChestRecord.state == "success", completed_notice),
            ChestRecord.state != "success",
        )
        result = await session.execute(
            select(ChestRecord)
            .where(
                ChestRecord.created_at < cutoff,
                ChestRecord.archive_error == "",
                eligible,
            )
            .order_by(col(ChestRecord.created_at), col(ChestRecord.id))
            .limit(BATCH_SIZE)
        )
        records = list(result.scalars().all())
        if not records:
            return ArchiveBatchResult(0, 0, ())
        deltas: dict[tuple[str, int, str, str], _SummaryDelta] = {}
        archived: list[str] = []
        quarantined: list[str] = []
        for record in records:
            if record.state != "success":
                archived.append(record.id)
                continue
            try:
                item = read_result(record.result) if record.result else None
            except DataError as error:
                record.archive_error = str(error)[:160]
                session.add(record)
                quarantined.append(record.id)
                continue
            archived.append(record.id)
            asset_id = str(item.asset_id) if item is not None else ""
            rarity = str(item.rarity_type) if item is not None else ""
            clicks = item.click_consume if item is not None else 0
            has_name = bool(item is not None and item.asset_name)
            day = int(
                datetime.fromtimestamp(record.created_at, CHINA)
                .replace(hour=0, minute=0, second=0, microsecond=0)
                .timestamp()
            )
            for period in (0, day) if day >= daily_cutoff else (0,):
                key = record.account_id, period, asset_id, rarity
                delta = deltas.get(key)
                if delta is None:
                    delta = _SummaryDelta(first_at=record.created_at)
                    deltas[key] = delta
                delta.quantity += 1
                delta.clicks += clicks
                delta.first_at = min(delta.first_at, record.created_at)
                if has_name:
                    delta.named_result = record.result
                elif not delta.fallback_result and record.result:
                    delta.fallback_result = record.result
        if deltas:
            rows = (
                (
                    await session.execute(
                        select(ChestSummary).where(
                            col(ChestSummary.account_id).in_({key[0] for key in deltas}),
                            col(ChestSummary.day).in_({key[1] for key in deltas}),
                            col(ChestSummary.asset_id).in_({key[2] for key in deltas}),
                        )
                    )
                )
                .scalars()
                .all()
            )
            existing = {(row.account_id, row.day, row.asset_id, row.rarity): row for row in rows}
            for key, delta in deltas.items():
                summary = existing.get(key)
                if summary is None:
                    summary = ChestSummary(
                        account_id=key[0],
                        day=key[1],
                        asset_id=key[2],
                        rarity=key[3],
                        first_at=delta.first_at,
                    )
                summary.quantity += delta.quantity
                summary.clicks += delta.clicks
                summary.first_at = min(summary.first_at, delta.first_at)
                if delta.named_result:
                    summary.result = delta.named_result
                elif not summary.result and delta.fallback_result:
                    summary.result = delta.fallback_result
                session.add(summary)
        # 写入汇总后再删除这批明细；失败或中断时整个事务回滚。
        await session.flush()
        if archived:
            await session.execute(
                delete(ChestRecord)
                .where(col(ChestRecord.id).in_(archived))
                .execution_options(synchronize_session=False)
            )
        return ArchiveBatchResult(len(records), len(archived), tuple(quarantined))

    @classmethod
    @with_session
    async def cleanup_batch(
        cls,
        session: AsyncSession,
        cutoff: float,
        daily_cutoff: float,
        stale_cutoff: float | None = None,
    ) -> int:
        stale = cutoff if stale_cutoff is None else stale_cutoff
        removed = 0
        # 保留 30 天供排查后自动清理已隔离异常开箱流水，释放关联通知和订阅。
        quarantined_ids = list(
            (
                await session.execute(
                    select(col(ChestRecord.id))
                    .where(ChestRecord.archive_error != "", ChestRecord.created_at < stale)
                    .order_by(col(ChestRecord.created_at), col(ChestRecord.id))
                    .limit(BATCH_SIZE)
                )
            )
            .scalars()
            .all()
        )
        if quarantined_ids:
            await session.execute(
                delete(ChestRecord)
                .where(col(ChestRecord.id).in_(quarantined_ids))
                .execution_options(synchronize_session=False)
            )
            removed += len(quarantined_ids)
        remaining = BATCH_SIZE - removed
        if remaining > 0:
            referenced = select(ChestRecord.id).where(ChestRecord.notice_id == Notice.id).correlate(Notice).exists()
            notice_ids = list(
                (
                    await session.execute(
                        select(col(Notice.id))
                        .where(
                            col(Notice.delivery_state).in_(["submitted", "unroutable", "superseded"]),
                            Notice.finished_at < cutoff,
                            ~referenced,
                        )
                        .order_by(col(Notice.finished_at), col(Notice.id))
                        .limit(remaining)
                    )
                )
                .scalars()
                .all()
            )
            if notice_ids:
                await session.execute(
                    delete(Notice).where(col(Notice.id).in_(notice_ids)).execution_options(synchronize_session=False)
                )
                removed += len(notice_ids)
                remaining -= len(notice_ids)
        if remaining > 0:
            synthesis_ids = list(
                (
                    await session.execute(
                        select(col(SynthesisRecord.id))
                        .where(
                            or_(
                                and_(
                                    SynthesisRecord.created_at < cutoff,
                                    col(SynthesisRecord.state).in_(["success", "rejected"]),
                                ),
                                and_(
                                    SynthesisRecord.created_at < stale,
                                    col(SynthesisRecord.state).in_(["sending", "uncertain"]),
                                ),
                            )
                        )
                        .order_by(col(SynthesisRecord.created_at), col(SynthesisRecord.id))
                        .limit(remaining)
                    )
                )
                .scalars()
                .all()
            )
            if synthesis_ids:
                await session.execute(
                    delete(SynthesisRecord)
                    .where(col(SynthesisRecord.id).in_(synthesis_ids))
                    .execution_options(synchronize_session=False)
                )
                removed += len(synthesis_ids)
                remaining -= len(synthesis_ids)
        if remaining > 0:
            daily_keys = list(
                (
                    await session.execute(
                        select(
                            col(ChestSummary.account_id),
                            col(ChestSummary.day),
                            col(ChestSummary.asset_id),
                            col(ChestSummary.rarity),
                        )
                        .where(ChestSummary.day > 0, ChestSummary.day < daily_cutoff)
                        .order_by(col(ChestSummary.day))
                        .limit(remaining)
                    )
                ).all()
            )
            if daily_keys:
                await session.execute(
                    delete(ChestSummary)
                    .where(
                        or_(
                            *(
                                and_(
                                    col(ChestSummary.account_id) == account_id,
                                    col(ChestSummary.day) == day,
                                    col(ChestSummary.asset_id) == asset_id,
                                    col(ChestSummary.rarity) == rarity,
                                )
                                for account_id, day, asset_id, rarity in daily_keys
                            )
                        )
                    )
                    .execution_options(synchronize_session=False)
                )
                removed += len(daily_keys)
        return removed

    @classmethod
    @with_read_session
    async def stale_paused_task_accounts(cls, session: AsyncSession, inactive_cutoff: float) -> list[str]:
        result = await session.execute(
            select(col(ChestTask.account_id))
            .where(
                ChestTask.status == "paused",
                col(ChestTask.paused_at).is_not(None),
                ChestTask.paused_at <= inactive_cutoff,
            )
            .order_by(col(ChestTask.paused_at), col(ChestTask.account_id))
            .limit(BATCH_SIZE)
        )
        return list(result.scalars().all())

    @classmethod
    @with_session
    async def expire_stale_paused_task(cls, session: AsyncSession, account_id: str, inactive_cutoff: float) -> bool:
        task = await session.get(ChestTask, account_id)
        if task is None or task.status != "paused" or task.paused_at is None or task.paused_at > inactive_cutoff:
            return False
        task.status = "expired"
        task.paused_at = None
        session.add(task)
        await session.execute(
            update(ChestRecord)
            .where(ChestRecord.account_id == account_id, ChestRecord.state == "success", ChestRecord.notice_id == "")
            .values(notice_id="legacy")
            .execution_options(synchronize_session=False)
        )
        return True

    @staticmethod
    def _recent_activity_exists(inactive_cutoff: float):
        active_task = (
            select(ChestTask.account_id)
            .where(
                ChestTask.account_id == Account.id,
                or_(
                    ChestTask.status == "active",
                    and_(
                        ChestTask.status == "paused",
                        func.coalesce(ChestTask.paused_at, ChestTask.expires_at) > inactive_cutoff,
                    ),
                    ChestTask.started_at >= inactive_cutoff,
                ),
            )
            .correlate(Account)
            .exists()
        )
        recent_open = (
            select(ChestRecord.id)
            .where(ChestRecord.account_id == Account.id, ChestRecord.created_at >= inactive_cutoff)
            .correlate(Account)
            .exists()
        )
        recent_synthesis = (
            select(SynthesisRecord.id)
            .where(SynthesisRecord.account_id == Account.id, SynthesisRecord.created_at >= inactive_cutoff)
            .correlate(Account)
            .exists()
        )
        active_notice = (
            select(Notice.id)
            .where(
                Notice.account_id == Account.id,
                or_(Notice.delivery_state == "pending", Notice.created_at >= inactive_cutoff),
            )
            .correlate(Account)
            .exists()
        )
        active_login = (
            select(LoginSession.id)
            .where(
                LoginSession.account_id == Account.id,
                or_(
                    col(LoginSession.status).in_(["pending", "processing", "verifying"]),
                    LoginSession.expires_at >= inactive_cutoff,
                ),
            )
            .correlate(Account)
            .exists()
        )
        return or_(active_task, recent_open, recent_synthesis, active_notice, active_login)

    @classmethod
    @with_read_session
    async def inactive_account_candidates(cls, session: AsyncSession, inactive_cutoff: float) -> list[str]:
        result = await session.execute(
            select(col(Account.id))
            .where(Account.verified_at < inactive_cutoff, ~cls._recent_activity_exists(inactive_cutoff))
            .order_by(col(Account.verified_at), col(Account.id))
            .limit(INACTIVE_BATCH_SIZE)
        )
        return list(result.scalars().all())

    @classmethod
    @with_session
    async def delete_inactive_account(
        cls, session: AsyncSession, account_id: str, inactive_cutoff: float
    ) -> tuple[bool, str]:
        row = await session.scalar(
            select(Account).where(
                Account.id == account_id,
                Account.verified_at < inactive_cutoff,
                ~cls._recent_activity_exists(inactive_cutoff),
            )
        )
        if row is None:
            return False, ""
        # 将尚未通知的陈旧成功流水转为 legacy，保留给后续归档计入累计统计后再删明细；已隔离坏记录随账号一并清理。
        await session.execute(
            update(ChestRecord)
            .where(ChestRecord.account_id == account_id, ChestRecord.state == "success", ChestRecord.notice_id == "")
            .values(notice_id="legacy")
            .execution_options(synchronize_session=False)
        )
        await session.execute(
            delete(ChestRecord)
            .where(ChestRecord.account_id == account_id, ChestRecord.archive_error != "")
            .execution_options(synchronize_session=False)
        )
        await session.execute(
            delete(SynthesisRecord)
            .where(SynthesisRecord.account_id == account_id)
            .execution_options(synchronize_session=False)
        )
        task = await session.get(ChestTask, account_id)
        if task is not None:
            await session.delete(task)
        await session.execute(
            delete(LoginSession)
            .where(LoginSession.account_id == account_id)
            .execution_options(synchronize_session=False)
        )
        await session.execute(delete(RecoverySchedule).where(RecoverySchedule.account_id == account_id))
        links = list(
            (await session.execute(select(AccountLink).where(AccountLink.account_id == account_id))).scalars().all()
        )
        owners = {link.owner_id for link in links}
        for link in links:
            await session.delete(link)
        bindings = list(
            (await session.execute(select(Binding).where(Binding.account_id == account_id))).scalars().all()
        )
        owners.update(binding.id for binding in bindings)
        await session.flush()
        for owner_id in owners:
            binding = await session.get(Binding, owner_id)
            if binding is None or binding.account_id != account_id:
                continue
            replacement = await session.scalar(
                select(AccountLink.account_id)
                .join(Account, col(Account.id) == col(AccountLink.account_id))
                .where(AccountLink.owner_id == owner_id, AccountLink.account_id != account_id)
                .order_by(col(Account.domestic), col(Account.cuid))
                .limit(1)
            )
            if replacement is not None:
                binding.account_id = replacement
                session.add(binding)
            else:
                await session.delete(binding)
        retired_token = row.token
        await session.delete(row)
        return True, retired_token
