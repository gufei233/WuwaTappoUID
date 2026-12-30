"""插件专属表和 GS 数据库会话封装。"""

import asyncio
import hashlib
import json
import time
from collections.abc import Collection
from contextlib import nullcontext
from uuid import uuid4

from gsuid_core.logger import logger
from gsuid_core.models import Event
from gsuid_core.utils.database import base_models
from gsuid_core.utils.database.base_models import with_read_session, with_session
from gsuid_core.utils.database.models import CoreUser, Subscribe
from gsuid_core.utils.database.startup import exec_list
from pydantic import ValidationError
from sqlalchemy import (
    Column,
    Connection,
    Float,
    Index,
    String,
    Text,
    delete,
    func,
    inspect,
    literal,
    or_,
    text,
    union_all,
    update,
)
from sqlalchemy.engine import CursorResult
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlmodel import Field, SQLModel, col, select

from .command_text import command_hint
from .diagnostics import timed
from .schema import DatabaseSchemaError, DataError, OpenResult, UserInfo
from .subscription import (
    UNSUBSCRIBED_MAX_BATCH,
    effective_threshold,
    short_role_names,
    subscription_label,
)


def _float64(*, nullable: bool = False) -> Column:
    return Column(Float(53), nullable=nullable)


def new_id() -> str:
    return uuid4().hex


def identity(platform: str, user_id: str) -> str:
    return hashlib.sha256(json.dumps([platform, user_id], ensure_ascii=False).encode()).hexdigest()


def scoped_key(owner_id: str, domestic: int, cuid: str) -> str:
    # 外键最长 64 字符，保留旧键的「区服:CUID」后缀供游戏账号锁使用。
    return f"{owner_id[:29]}:{domestic}:{cuid}"


def login_notice_id(key: str, phase: str) -> str:
    return hashlib.sha256(f"login:{key}:{phase}".encode()).hexdigest()[:32]


class Account(SQLModel, table=True):
    __tablename__ = "wt_account"
    __table_args__ = (
        Index("ux_wt_account_user_game", "user_id", "bot_id", "cuid", "domestic", unique=True),
        {"extend_existing": True},
    )
    id: str = Field(primary_key=True, max_length=64)
    user_id: str = Field(max_length=128)
    bot_id: str = Field(max_length=64)
    cuid: str = Field(max_length=32)
    domestic: int
    token: str = Field(default="", sa_column=Column(Text, nullable=False), repr=False)
    info: str = Field(default="", sa_column=Column(Text, nullable=False))
    verified_at: float = Field(default=0, sa_column=_float64())
    token_expires_at: float = Field(default=0, sa_column=_float64())
    token_renew_after: float = Field(default=0, sa_column=_float64())
    token_state: str = Field(default="ready", max_length=32)
    token_source: str = Field(default="", max_length=12)
    device_id: str = Field(default="", max_length=64)
    device_sleeping: bool = False
    renew_unsupported: bool = False
    pending_login: str = Field(default="", sa_column=Column(Text, nullable=False), repr=False)
    sdk_token: str = Field(default="", sa_column=Column(Text, nullable=False), repr=False)
    sdk_openid: str = Field(default="", max_length=128)
    sdk_username: str = Field(default="", max_length=128)
    sdk_expires_at: float = Field(default=0, sa_column=_float64())
    sdk_owner_id: str = Field(default="", max_length=64)
    subscribed: bool = False
    subscribe_threshold: int = 10
    subscribe_roles: str = Field(default="", sa_column=Column(Text, nullable=False))
    subscribe_role_names: str = Field(default="", sa_column=Column(Text, nullable=False))
    bag_snapshot: str = Field(default="", sa_column=Column(Text, nullable=False), repr=False)

    # 改自 XWUID / core_kuro@a00e9fb 的 WavesUserSdk.select_record（GPL-3.0），增加桌宠区服条件。
    @classmethod
    @with_read_session
    async def select_record(
        cls,
        session: AsyncSession,
        user_id: str,
        bot_id: str,
        cuid: str,
        domestic: int,
    ) -> "Account | None":
        sql = select(cls).where(
            col(cls.user_id) == user_id,
            col(cls.bot_id) == bot_id,
            col(cls.cuid) == cuid,
            col(cls.domestic) == domestic,
        )
        result = await session.execute(sql)
        return result.scalars().first()

    @classmethod
    async def key_for(cls, user_id: str, bot_id: str, cuid: str, domestic: int) -> str:
        record = await cls.select_record(user_id, bot_id, cuid, domestic)
        return record.id if record else scoped_key(identity(bot_id, user_id), domestic, cuid)

    @property
    def subscription_text(self) -> str:
        return subscription_label(self.subscribed, self.subscribe_threshold, self.subscribe_role_names)

    @property
    def plugin_device(self) -> bool:
        return self.token_source == "plugin" and self.device_id not in ("", "legacy")

    @property
    def session_label(self) -> str:
        if self.token_state == "expired":
            return "登录已失效"
        if self.token_state == "recovering" or self.pending_login:
            return "待验证"
        if self.device_sleeping:
            return "设备休眠"
        if self.renew_unsupported:
            return "可用，无法续期"
        if self.token_source == "manual":
            return "外部登录"
        return "机器人设备" if self.plugin_device else "待确认设备"

    def set_session(self, token: str, source: str, device_id: str, expires_at: float) -> None:
        self.token = token
        self.token_source = source
        self.device_id = device_id
        self.token_state = "ready"
        self.device_sleeping = self.renew_unsupported = False
        self.token_expires_at = expires_at
        self.token_renew_after = 0
        self.pending_login = ""

    def clear_sdk(self) -> None:
        self.sdk_token = self.sdk_openid = self.sdk_username = self.sdk_owner_id = ""
        self.sdk_expires_at = 0

    def can_recover(self, owner_id: str) -> bool:
        return bool(
            self.domestic == 1
            and self.token_source != "manual"
            and self.sdk_owner_id == owner_id
            and self.sdk_token
            and self.sdk_openid
            and self.sdk_username
        )

    def can_migrate(self, owner_id: str) -> bool:
        return not self.plugin_device and self.can_recover(owner_id)


class Binding(SQLModel, table=True):
    __tablename__ = "wt_binding"
    __table_args__ = {"extend_existing": True}
    id: str = Field(primary_key=True, max_length=64)
    platform: str = Field(max_length=64)
    user_id: str = Field(max_length=128)
    account_id: str = Field(index=True, max_length=64)


class AccountLink(SQLModel, table=True):
    __tablename__ = "wt_account_link"
    __table_args__ = (Index("ix_wt_account_link_account", "account_id"), {"extend_existing": True})
    owner_id: str = Field(primary_key=True, max_length=64)
    account_id: str = Field(primary_key=True, max_length=64)


class RecoverySchedule(SQLModel, table=True):
    __tablename__ = "wt_xw_recovery"
    __table_args__ = {"extend_existing": True}
    owner_id: str = Field(primary_key=True, max_length=64)
    account_id: str = Field(primary_key=True, max_length=64)
    hour: int = -1
    last_day: str = Field(default="", max_length=10)
    immediate: bool = False

    @property
    def label(self) -> str:
        if self.immediate:
            return "即时自动激活"
        return f"每天 {self.hour:02}:00 恢复" if self.hour >= 0 else "手动恢复"


class LoginSession(SQLModel, table=True):
    __tablename__ = "wt_login_session"
    __table_args__ = {"extend_existing": True}
    id: str = Field(primary_key=True, max_length=64)
    owner_id: str = Field(index=True, max_length=64)
    platform: str = Field(max_length=64)
    user_id: str = Field(max_length=128)
    subscription_id: int = Field(index=True)
    expires_at: float = Field(sa_column=_float64())
    status: str = Field(default="pending", max_length=16)
    account_id: str = Field(default="", index=True, max_length=64)
    token_digest: str = Field(default="", max_length=64, repr=False)
    message: str = Field(default="", sa_column=Column(Text, nullable=False))
    result: str = Field(default="{}", sa_column=Column(Text, nullable=False))
    submission: str = Field(default="", sa_column=Column(Text, nullable=False), repr=False)
    pending_credential: str = Field(default="", sa_column=Column(Text, nullable=False), repr=False)
    bound: bool = False

    external_url: str = Field(default="", sa_column=Column(Text, nullable=False))
    external_state: str = Field(default="", max_length=128, repr=False)
    external_poll_token: str = Field(default="", max_length=128, repr=False)
    external_synced: bool = False
    external_result_pending: bool = False


class ChestTask(SQLModel, table=True):
    __tablename__ = "wt_chest_task"
    __table_args__ = {"extend_existing": True}
    account_id: str = Field(primary_key=True, max_length=64)
    run_id: str = Field(max_length=32)
    owner_id: str = Field(max_length=64)
    subscription_id: int = Field(index=True)
    status: str = Field(default="active", max_length=16)
    pause_reason: str = Field(default="", max_length=32)
    started_at: float = Field(sa_column=_float64())
    expires_at: float = Field(sa_column=_float64())
    next_check: float = Field(sa_column=_float64())
    reminded: bool = False
    successes: int = 0
    failures: int = 0
    xw_login_notice: str = Field(default="", max_length=32)
    recovery_pending: bool = False
    last_recovery: float = Field(default=0, sa_column=_float64())
    paused_at: float | None = Field(default=None, sa_column=_float64(nullable=True))

    @property
    def timer_paused(self) -> bool:
        return self.status == "paused" and self.paused_at is not None

    def remaining(self, now: float | None = None) -> float:
        clock = self.paused_at if self.timer_paused else time.time() if now is None else now
        return self.expires_at - clock


class ChestRecord(SQLModel, table=True):
    __tablename__ = "wt_chest_record"
    __table_args__ = (
        Index("ix_wt_chest_record_pending", "state", "notice_id", "account_id"),
        Index("ix_wt_chest_record_recent", "account_id", "run_id", "side", "created_at"),
        Index("ix_wt_chest_record_history", "account_id", "created_at"),
        Index("ix_wt_chest_record_retention", "created_at"),
        Index("ix_wt_chest_record_notice", "notice_id"),
        Index("ix_wt_chest_record_archive", "archive_error", "created_at", "id"),
        {"extend_existing": True},
    )
    id: str = Field(default_factory=new_id, primary_key=True, max_length=32)
    account_id: str = Field(index=True, max_length=64)
    run_id: str = Field(index=True, max_length=32)
    subscription_id: int = Field(index=True)
    side: str = Field(max_length=8)
    created_at: float = Field(default_factory=time.time, sa_column=_float64())
    state: str = Field(default="success", index=True, max_length=16)
    before_info: str = Field(default="", sa_column=Column(Text, nullable=False))
    result: str = Field(default="", sa_column=Column(Text, nullable=False))
    fresh: bool = False
    supplement: str = Field(default="", sa_column=Column(Text, nullable=False))
    notice_id: str = Field(default="", max_length=32)
    archive_error: str = Field(default="", sa_column=Column(String(160), nullable=False, server_default=""))


class Notice(SQLModel, table=True):
    __tablename__ = "wt_notice"
    __table_args__ = (
        Index("ix_wt_notice_pending", "delivery_state", "created_at", "account_id"),
        Index("ix_wt_notice_finished", "delivery_state", "finished_at"),
        {"extend_existing": True},
    )
    id: str = Field(default_factory=new_id, primary_key=True, max_length=32)
    subscription_id: int = Field(index=True)
    account_id: str = Field(index=True, max_length=64)
    created_at: float = Field(default_factory=time.time, sa_column=_float64())
    text: str = Field(sa_column=Column(Text, nullable=False))
    # 发送时按这两项取物品图；为空就是纯文字通知。
    asset_id: str = Field(default="", max_length=32)
    rarity: str = Field(default="", max_length=32)
    submitted: bool = Field(default=False, index=True)
    submitted_at: float | None = Field(default=None, sa_column=_float64(nullable=True))
    delivery_state: str = Field(
        default="pending", sa_column=Column(String(16), nullable=False, server_default="pending")
    )
    finished_at: float | None = Field(default=None, sa_column=_float64(nullable=True))
    new_checked: bool = False
    attempts: int = 0
    last_error: str = Field(default="", max_length=160)
    record_ids: str = Field(default="", sa_column=Column(Text, nullable=False))
    available_clicks: int | None = None
    task_run_id: str = Field(default="", max_length=32)
    task_expires_at: float | None = Field(default=None, sa_column=_float64(nullable=True))


class SynthesisRecord(SQLModel, table=True):
    __tablename__ = "wt_synthesis_record"
    __table_args__ = (Index("ix_wt_synthesis_record_retention", "state", "created_at"), {"extend_existing": True})
    id: str = Field(default_factory=new_id, primary_key=True, max_length=32)
    run_id: str = Field(index=True, max_length=32)
    account_id: str = Field(index=True, max_length=64)
    created_at: float = Field(default_factory=time.time, sa_column=_float64())
    mode: str = Field(max_length=16)
    material_ids: str = Field(sa_column=Column(Text, nullable=False))
    before_quantity: int
    after_quantity: int | None = None
    state: str = Field(default="sending", max_length=16)
    result: str = Field(default="", sa_column=Column(Text, nullable=False))
    error: str = Field(default="", max_length=160)


class ChestSummary(SQLModel, table=True):
    """day=0 为累计归档；其余为北京时间零点，仅保留最近30天的按日归档。"""

    __tablename__ = "wt_chest_summary"
    __table_args__ = (Index("ix_wt_chest_summary_day", "day"), {"extend_existing": True})
    account_id: str = Field(primary_key=True, max_length=64)
    day: int = Field(primary_key=True)
    asset_id: str = Field(primary_key=True, max_length=32)
    rarity: str = Field(primary_key=True, max_length=32)
    result: str = Field(default="", sa_column=Column(Text, nullable=False))
    quantity: int = 0
    clicks: int = 0
    first_at: float = Field(sa_column=_float64())


# 按 GS 官方流程注册补列；旧数据使用默认值，不要求回填历史账号关联。
ADDED_COLUMNS = {
    "wt_login_session": {
        "submission": "TEXT NOT NULL DEFAULT ''",
        "pending_credential": "TEXT NOT NULL DEFAULT ''",
        "bound": "BOOLEAN NOT NULL DEFAULT FALSE",
        "external_url": "TEXT NOT NULL DEFAULT ''",
        "external_state": "VARCHAR(128) NOT NULL DEFAULT ''",
        "external_poll_token": "VARCHAR(128) NOT NULL DEFAULT ''",
        "external_synced": "BOOLEAN NOT NULL DEFAULT FALSE",
        "external_result_pending": "BOOLEAN NOT NULL DEFAULT FALSE",
    },
    "wt_account": {
        "user_id": "VARCHAR(128) NOT NULL DEFAULT ''",
        "bot_id": "VARCHAR(64) NOT NULL DEFAULT ''",
        "sdk_token": "TEXT NOT NULL DEFAULT ''",
        "sdk_openid": "VARCHAR(128) NOT NULL DEFAULT ''",
        "sdk_username": "VARCHAR(128) NOT NULL DEFAULT ''",
        "sdk_expires_at": "FLOAT NOT NULL DEFAULT 0",
        "sdk_owner_id": "VARCHAR(64) NOT NULL DEFAULT ''",
        "subscribed": "BOOLEAN NOT NULL DEFAULT FALSE",
        "subscribe_threshold": "INTEGER NOT NULL DEFAULT 10",
        "subscribe_roles": "TEXT NOT NULL DEFAULT ''",
        "subscribe_role_names": "TEXT NOT NULL DEFAULT ''",
        "token_expires_at": "DOUBLE PRECISION NOT NULL DEFAULT 0",
        "token_renew_after": "DOUBLE PRECISION NOT NULL DEFAULT 0",
        "token_state": "VARCHAR(32) NOT NULL DEFAULT 'ready'",
        "token_source": "VARCHAR(12) NOT NULL DEFAULT ''",
        "device_id": "VARCHAR(64) NOT NULL DEFAULT ''",
        "device_sleeping": "BOOLEAN NOT NULL DEFAULT FALSE",
        "renew_unsupported": "BOOLEAN NOT NULL DEFAULT FALSE",
        "pending_login": "TEXT NOT NULL DEFAULT ''",
        "bag_snapshot": "TEXT NOT NULL DEFAULT ''",
    },
    "wt_xw_recovery": {"immediate": "BOOLEAN NOT NULL DEFAULT FALSE"},
    "wt_chest_task": {
        "paused_at": "DOUBLE PRECISION DEFAULT NULL",
        "xw_login_notice": "VARCHAR(32) NOT NULL DEFAULT ''",
        "recovery_pending": "BOOLEAN NOT NULL DEFAULT FALSE",
        "last_recovery": "DOUBLE PRECISION NOT NULL DEFAULT 0",
    },
    # 已有记录不重新推送；新记录由模型显式写入空 notice_id。
    "wt_chest_record": {
        "notice_id": "VARCHAR(32) NOT NULL DEFAULT 'legacy'",
        "fresh": "BOOLEAN NOT NULL DEFAULT FALSE",
        "archive_error": "VARCHAR(160) NOT NULL DEFAULT ''",
    },
    "wt_notice": {
        "asset_id": "VARCHAR(32) NOT NULL DEFAULT ''",
        "rarity": "VARCHAR(32) NOT NULL DEFAULT ''",
        "record_ids": "TEXT NOT NULL DEFAULT ''",
        "available_clicks": "BIGINT DEFAULT NULL",
        "new_checked": "BOOLEAN NOT NULL DEFAULT FALSE",
        "delivery_state": "VARCHAR(16) NOT NULL DEFAULT 'pending'",
        "finished_at": "DOUBLE PRECISION DEFAULT NULL",
        "task_run_id": "VARCHAR(32) NOT NULL DEFAULT ''",
        "task_expires_at": "DOUBLE PRECISION DEFAULT NULL",
    },
}
for _table, _columns in ADDED_COLUMNS.items():
    for _name, _column_type in _columns.items():
        _sql = f"ALTER TABLE {_table} ADD COLUMN {_name} {_column_type}"
        if _sql not in exec_list:
            exec_list.append(_sql)
PLUGIN_TABLE_NAMES = (
    "wt_xw_recovery",
    "wt_account",
    "wt_binding",
    "wt_account_link",
    "wt_login_session",
    "wt_chest_task",
    "wt_chest_record",
    "wt_chest_summary",
    "wt_notice",
    "wt_synthesis_record",
)


def _add_column(connection: Connection, table: str, name: str, column_type: str) -> None:
    dialect = connection.dialect.name
    if dialect in ("mysql", "mariadb") and column_type.upper().startswith("TEXT NOT NULL DEFAULT ''"):
        connection.execute(text(f"ALTER TABLE {table} ADD COLUMN {name} TEXT NULL"))
        connection.execute(text(f"UPDATE {table} SET {name} = '' WHERE {name} IS NULL"))
        connection.execute(text(f"ALTER TABLE {table} MODIFY COLUMN {name} TEXT NOT NULL"))
        return
    ddl = column_type.replace("DOUBLE PRECISION", "DOUBLE") if dialect in ("mysql", "mariadb") else column_type
    connection.execute(text(f"ALTER TABLE {table} ADD COLUMN {name} {ddl}"))


def _migrate_account_owners(connection: Connection) -> int:
    """按旧绑定补齐归属。单用户沿用原主键，历史共享凭据不分发给任一绑定。"""
    tables = SQLModel.metadata.tables
    accounts = tables["wt_account"]
    links = tables["wt_account_link"]
    bindings = tables["wt_binding"]
    rows = connection.execute(
        text(
            "SELECT a.id, a.cuid, a.domestic, l.owner_id, b.user_id, b.platform "
            "FROM wt_account a JOIN wt_account_link l ON a.id = l.account_id "
            "LEFT JOIN wt_binding b ON b.id = l.owner_id WHERE a.user_id = ''"
        )
    )
    owners: dict[str, list] = {}
    orphans: list[tuple[str, str]] = []
    for row in rows:
        if not row.user_id or not row.platform or identity(row.platform, row.user_id) != row.owner_id:
            orphans.append((row.id, row.owner_id))
            continue
        owners.setdefault(row.id, []).append(row)
    # 先按原归属隔离无主任务。混有孤立关联的旧账号不能按单用户继承共享 token。
    orphan_accounts = {key for key, _ in orphans}
    if orphans:
        logger.warning(f"[WuwaTappoUID] 旧库有 {len(orphans)} 条无有效用户的关联，已隔离，保留历史记录。")
        task = tables["wt_chest_task"]
        for key, owner in orphans:
            connection.execute(links.delete().where(links.c.account_id == key, links.c.owner_id == owner))
            connection.execute(
                task.update()
                .where(task.c.account_id == key, task.c.owner_id == owner, task.c.status.in_(("active", "paused")))
                .values(status="stopped", recovery_pending=False, paused_at=None)
            )
            if key not in owners:
                connection.execute(accounts.update().where(accounts.c.id == key).values(token_state="expired"))
    for old_id, users in owners.items():
        if len(users) == 1 and old_id not in orphan_accounts:
            user = users[0]
            connection.execute(
                accounts.update().where(accounts.c.id == old_id).values(user_id=user.user_id, bot_id=user.platform)
            )
            continue

        # 多人共用的旧 token 无法判定来源。仅 SDK 凭据及有明确所有者的任务可随用户迁移。
        old = connection.execute(accounts.select().where(accounts.c.id == old_id)).mappings().one()
        for user in users:
            key = scoped_key(user.owner_id, user.domestic, user.cuid)
            account = Account(
                id=key,
                user_id=user.user_id,
                bot_id=user.platform,
                cuid=user.cuid,
                domestic=user.domestic,
                token_state="expired",
            )
            if old["sdk_owner_id"] == user.owner_id:
                for name in ("sdk_token", "sdk_openid", "sdk_username", "sdk_expires_at", "sdk_owner_id"):
                    setattr(account, name, old[name])
            connection.execute(accounts.insert().values(**account.model_dump()))
            connection.execute(
                bindings.update()
                .where(bindings.c.id == user.owner_id, bindings.c.account_id == old_id)
                .values(account_id=key)
            )
            for table in (links, tables["wt_xw_recovery"], tables["wt_login_session"], tables["wt_chest_task"]):
                connection.execute(
                    table.update()
                    .where(table.c.owner_id == user.owner_id, table.c.account_id == old_id)
                    .values(account_id=key)
                )
            task = tables["wt_chest_task"]
            runs = task.select().with_only_columns(task.c.run_id).where(task.c.account_id == key, task.c.run_id != "")
            routes = task.select().with_only_columns(task.c.subscription_id).where(task.c.account_id == key)
            for table, run in (("wt_chest_record", "run_id"), ("wt_notice", "task_run_id")):
                records = tables[table]
                connection.execute(
                    records.update()
                    .where(
                        records.c.account_id == old_id,
                        or_(records.c[run].in_(runs), records.c.subscription_id.in_(routes)),
                    )
                    .values(account_id=key)
                )
        # 无法归属的历史汇总留在原键下，不向新用户复制或重复计数。
        connection.execute(
            accounts.update()
            .where(accounts.c.id == old_id)
            .values(
                token="",
                token_state="expired",
                sdk_token="",
                sdk_openid="",
                sdk_username="",
                sdk_owner_id="",
                sdk_expires_at=0,
            )
        )
    return len(owners)


def _ensure_schema(connection: Connection) -> list[str]:
    tables = [SQLModel.metadata.tables[name] for name in PLUGIN_TABLE_NAMES]
    # 启动前钩子可能被其他插件的异常跳过，补建仅本插件的表。
    SQLModel.metadata.create_all(connection, tables=tables)
    changes = []
    dialect = connection.dialect.name
    for table, columns in ADDED_COLUMNS.items():
        existing = {column["name"]: column for column in inspect(connection).get_columns(table)}
        for name, column_type in columns.items():
            if name not in existing:
                _add_column(connection, table, name, column_type)
                changes.append(f"新增 {table}.{name}")
    # 0.1.66 将 subscribe_role_names 放宽为 TEXT；非 SQLite 旧库自动扩列防止长角色列表截断。
    account_columns = {column["name"]: column for column in inspect(connection).get_columns("wt_account")}
    role_col = account_columns.get("subscribe_role_names")
    if dialect != "sqlite" and role_col is not None and getattr(role_col["type"], "length", None) is not None:
        if dialect in ("mysql", "mariadb"):
            connection.execute(text("ALTER TABLE wt_account MODIFY COLUMN subscribe_role_names TEXT NOT NULL"))
        else:
            connection.execute(text("ALTER TABLE wt_account ALTER COLUMN subscribe_role_names TYPE TEXT"))
        changes.append("扩列 wt_account.subscribe_role_names")
    # 0.1.40 首装创建的旧列没有服务端默认值；删除废弃快照列，避免新账号插入触发非空约束。
    for name in ("role_info", "roles_updated_at"):
        if name in account_columns:
            connection.execute(text(f"ALTER TABLE wt_account DROP COLUMN {name}"))
            changes.append(f"删除 wt_account.{name}")
    missing = []
    inspector = inspect(connection)
    for table in tables:
        existing_names = {column["name"] for column in inspector.get_columns(table.name)}
        missing.extend(f"{table.name}.{column.name}" for column in table.columns if column.name not in existing_names)
    if missing:
        raise DatabaseSchemaError(f"插件数据库缺少字段：{'、'.join(missing)}；后台任务不会启动。")
    # 仅在确实存在旧数据时执行一次性回填 DML，避免正常热重载无意义申请 SQLite 写锁。
    if connection.execute(
        text("SELECT 1 FROM wt_notice WHERE submitted = TRUE AND delivery_state = 'pending' LIMIT 1")
    ).first():
        connection.execute(
            text(
                "UPDATE wt_notice SET delivery_state = 'submitted', "
                "finished_at = COALESCE(submitted_at, created_at) "
                "WHERE submitted = TRUE AND delivery_state = 'pending'"
            )
        )
    if connection.execute(
        text(
            "SELECT 1 FROM wt_binding b JOIN wt_account a ON a.id = b.account_id "
            "WHERE NOT EXISTS ("
            "SELECT 1 FROM wt_account_link l WHERE l.owner_id = b.id AND l.account_id = b.account_id"
            ") LIMIT 1"
        )
    ).first():
        connection.execute(
            text(
                "INSERT INTO wt_account_link (owner_id, account_id) "
                "SELECT b.id, b.account_id FROM wt_binding b JOIN wt_account a ON a.id = b.account_id "
                "WHERE NOT EXISTS ("
                "SELECT 1 FROM wt_account_link l WHERE l.owner_id = b.id AND l.account_id = b.account_id"
                ")"
            )
        )
    if connection.execute(text("SELECT 1 FROM wt_account WHERE token_state = 'login_unconfirmed' LIMIT 1")).first():
        connection.execute(
            text(
                "UPDATE wt_account SET token_state = CASE WHEN token = '' THEN 'expired' ELSE 'pending' END "
                "WHERE token_state = 'login_unconfirmed'"
            )
        )
    migrated = _migrate_account_owners(connection)
    if migrated:
        changes.append(f"按用户和平台迁移 {migrated} 个桌宠账号")
    # create_all 跳过已有表时也跳过新增索引，升级时单独创建。
    for table in tables:
        existing_indexes = {idx["name"] for idx in inspector.get_indexes(table.name)}
        for index in table.indexes:
            if index.name not in existing_indexes:
                index.create(connection, checkfirst=True)
    return changes


async def ensure_database_schema() -> None:
    gate = getattr(base_models, "sqlite_gated_write", None)
    for attempt in range(3):
        try:
            ctx = gate("WuwaTappoUID:schema") if callable(gate) else nullcontext()
            async with ctx, base_models.engine.begin() as connection:
                changes = await connection.run_sync(_ensure_schema)
            break
        except OperationalError as error:
            lowered = str(error).lower()
            if attempt < 2 and ("locked" in lowered or "busy" in lowered):
                await asyncio.sleep(0.5 * (attempt + 1))
                continue
            raise
    if changes:
        logger.info(f"[WuwaTappoUID] 数据库迁移完成：{'、'.join(changes)}")
    logger.info("[WuwaTappoUID] 数据库表结构校验通过。")


class Store:
    @classmethod
    @with_read_session
    async def login_session(cls, session: AsyncSession, key: str) -> LoginSession | None:
        return await session.get(LoginSession, key)

    @classmethod
    @with_read_session
    async def open_logins(cls, session: AsyncSession, owner_id: str | None = None) -> list[LoginSession]:
        query = select(LoginSession).where(col(LoginSession.status).in_(["pending", "processing", "verifying"]))
        if owner_id is not None:
            query = query.where(col(LoginSession.owner_id) == owner_id)
        return list((await session.execute(query)).scalars().all())

    @classmethod
    @with_read_session
    async def external_logins(cls, session: AsyncSession) -> list[LoginSession]:
        query = select(LoginSession).where(
            col(LoginSession.external_url) != "", col(LoginSession.external_synced).is_(False)
        )
        return list((await session.execute(query)).scalars().all())

    @classmethod
    @with_read_session
    async def local_logins(cls, session: AsyncSession) -> list[LoginSession]:
        query = select(LoginSession).where(col(LoginSession.external_url) == "", col(LoginSession.submission) != "")
        return list((await session.execute(query)).scalars().all())

    @classmethod
    @with_read_session
    async def login_candidates(
        cls, session: AsyncSession, now: float, *, startup: bool = False, protected_ids: tuple[str, ...] = ()
    ) -> list[LoginSession]:
        unfinished = col(LoginSession.status).in_(["pending", "verifying", "processing"])
        due = (LoginSession.expires_at <= now) & unfinished
        if startup:
            due = (
                due
                | (LoginSession.status == "processing")
                | ((LoginSession.status == "verifying") & col(LoginSession.bound).is_(True))
            )
        query = select(LoginSession).where(due)
        if protected_ids:
            query = query.where(col(LoginSession.id).not_in(protected_ids))
        result = await session.execute(query.order_by(col(LoginSession.expires_at), col(LoginSession.id)).limit(100))
        return list(result.scalars().all())

    @classmethod
    @with_session
    async def finish_login(cls, session: AsyncSession, key: str, now: float, *, startup: bool = False) -> bool:
        row = await session.get(LoginSession, key)
        if row is None or row.status not in ("pending", "verifying", "processing"):
            return False
        startup_finish = startup and (row.status == "processing" or (row.status == "verifying" and row.bound))
        if row.expires_at > now and not startup_finish:
            return False
        interrupted = row.status == "processing"
        already_bound = row.status == "verifying" and row.bound
        if already_bound:
            status = "success"
            message = row.message or "登录成功，已绑定为当前账号。"
            notice_text = message + command_hint("\n若宝箱任务未自动恢复，可发送 wt恢复。")
        else:
            status = "failed" if interrupted else "expired"
            message = (
                command_hint("登录处理已中断，请重新发送 wt登录。")
                if interrupted
                else command_hint("登录链接已过期，请重新发送 wt登录。")
            )
            notice_text = message
        deadline = LoginSession.expires_at <= now
        if startup:
            deadline = or_(
                deadline,
                LoginSession.status == "processing",
                (LoginSession.status == "verifying") & col(LoginSession.bound).is_(True),
            )
        result = await session.execute(
            update(LoginSession)
            .where(
                LoginSession.id == key,
                LoginSession.status == row.status,
                LoginSession.bound == row.bound,
                deadline,
            )
            .values(status=status, submission="", pending_credential="", message=message, external_result_pending=False)
            .execution_options(synchronize_session=False)
        )
        if not isinstance(result, CursorResult):
            raise TypeError("登录结束更新没有返回数据库写入结果")
        if result.rowcount != 1:
            return False
        notice_id = login_notice_id(key, status)
        if await session.get(Notice, notice_id) is None:
            session.add(
                Notice(id=notice_id, subscription_id=row.subscription_id, account_id=row.account_id, text=notice_text)
            )
        return True

    @classmethod
    @with_read_session
    async def login_cleanup_candidates(cls, session: AsyncSession, now: float) -> list[LoginSession]:
        pending = (
            select(Notice.id)
            .where(Notice.subscription_id == LoginSession.subscription_id, Notice.delivery_state == "pending")
            .correlate(LoginSession)
            .exists()
        )
        result = await session.execute(
            select(LoginSession)
            .where(
                LoginSession.expires_at < now - 24 * 3600,
                col(LoginSession.status).not_in(["pending", "verifying", "processing"]),
                ~pending,
            )
            .order_by(col(LoginSession.expires_at), col(LoginSession.id))
            .limit(100)
        )
        return list(result.scalars().all())

    @classmethod
    @with_session
    async def cleanup_login(cls, session: AsyncSession, key: str, now: float) -> bool:
        row = await session.get(LoginSession, key)
        if row is None or row.expires_at >= now - 24 * 3600 or row.status in ("pending", "verifying", "processing"):
            return False
        pending = await session.scalar(
            select(Notice.id)
            .where(Notice.subscription_id == row.subscription_id, Notice.delivery_state == "pending")
            .limit(1)
        )
        if pending is not None:
            return False
        await session.delete(row)
        return True

    @classmethod
    @with_read_session
    async def statistics(cls, session: AsyncSession) -> tuple[int, int, int]:
        bound_people = await session.scalar(select(func.count()).select_from(Binding))
        task_people = await session.scalar(
            select(func.count(col(ChestTask.owner_id).distinct())).where(
                col(ChestTask.status).in_(["active", "paused"]),
                col(ChestTask.expires_at) > func.coalesce(col(ChestTask.paused_at), time.time()),
            )
        )
        recent = select(func.count()).select_from(ChestRecord).where(col(ChestRecord.state) == "success")
        archived = select(func.coalesce(func.sum(col(ChestSummary.quantity)), 0)).where(col(ChestSummary.day) == 0)
        total_chests = await session.scalar(select(recent.scalar_subquery() + archived.scalar_subquery()))
        return bound_people, task_people, total_chests

    @classmethod
    @with_read_session
    async def operational_statistics(cls, session: AsyncSession) -> dict[str, int | float | None]:
        result: dict[str, int | float | None] = dict.fromkeys(
            ("active", "manual", "auth", "device", "clicks", "failure", "route", "pending", "unroutable"), 0
        )
        result["oldest"] = None
        tasks = await session.execute(
            select(ChestTask.status, ChestTask.pause_reason, func.count())
            .where(
                col(ChestTask.status).in_(["active", "paused"]),
                ChestTask.expires_at > func.coalesce(ChestTask.paused_at, time.time()),
            )
            .group_by(ChestTask.status, ChestTask.pause_reason)
        )
        for status, reason, count in tasks.all():
            name = "active" if status == "active" else reason
            result[name] = int(result.get(name) or 0) + count
        notices = await session.execute(
            select(Notice.delivery_state, func.count(), func.min(Notice.created_at))
            .where(col(Notice.delivery_state).in_(["pending", "unroutable"]))
            .group_by(Notice.delivery_state)
        )
        for state, count, oldest in notices.all():
            result[state] = count
            if state == "pending":
                result["oldest"] = oldest
        return result

    @classmethod
    @with_session
    async def delete_link(cls, session: AsyncSession, owner_id: str, account_id: str) -> tuple[list[str], str | None]:
        account = await session.get(Account, account_id)
        if account is not None and account.sdk_owner_id == owner_id:
            account.clear_sdk()
        rule = await session.get(RecoverySchedule, (owner_id, account_id))
        if rule is not None:
            await session.delete(rule)
        link = await session.get(AccountLink, (owner_id, account_id))
        if link is not None:
            await session.delete(link)
        await session.flush()
        replacement: str | None = None
        binding = await session.get(Binding, owner_id)
        if binding is not None and binding.account_id == account_id:
            replacement = await session.scalar(
                select(AccountLink.account_id)
                .join(Account, col(Account.id) == col(AccountLink.account_id))
                .where(AccountLink.owner_id == owner_id, AccountLink.account_id != account_id)
                .order_by(col(Account.domestic), col(Account.cuid))
                .limit(1)
            )
            if replacement is None:
                await session.delete(binding)
            else:
                binding.account_id = replacement
                session.add(binding)
        await session.flush()
        links = await session.scalar(
            select(func.count()).select_from(AccountLink).where(col(AccountLink.account_id) == account_id)
        )
        current_bindings = await session.scalar(
            select(func.count()).select_from(Binding).where(col(Binding.account_id) == account_id)
        )
        if not links and not current_bindings:
            account = await session.get(Account, account_id)
            if account is not None:
                account.set_session("", "", "", 0)
                account.clear_sdk()
                account.token_state = "expired"
            result = await session.execute(
                select(ChestRecord)
                .where(
                    col(ChestRecord.account_id) == account_id,
                    col(ChestRecord.state) == "success",
                    col(ChestRecord.notice_id) == "",
                )
                .order_by(col(ChestRecord.created_at), col(ChestRecord.id))
            )
            grouped: dict[tuple[str, int], list[ChestRecord]] = {}
            for record in result.scalars().all():
                grouped.setdefault((record.run_id, record.subscription_id), []).append(record)
            role_prefix = (
                f"{short} · "
                if account is not None
                and account.subscribed
                and (short := short_role_names(account.subscribe_role_names))
                else ""
            )
            changed: list[str] = []
            for (_, subscription_id), records in grouped.items():
                notice = Notice(
                    account_id=account_id,
                    subscription_id=subscription_id,
                    text=f"{role_prefix}本次 {len(records)} 个 · 账号已解绑，未判定物品不标 NEW",
                    record_ids=json.dumps([record.id for record in records]),
                    new_checked=True,
                )
                session.add(notice)
                for record in records:
                    record.notice_id = notice.id
                changed.append(notice.id)
            result = await session.execute(
                select(Notice).where(
                    col(Notice.account_id) == account_id,
                    col(Notice.delivery_state) == "pending",
                    col(Notice.new_checked).is_(False),
                    col(Notice.record_ids) != "",
                )
            )
            # 主动解除最后绑定后无法再读取背包；保留已判定的 fresh，不猜测剩余物品的 NEW。
            for notice in result.scalars().all():
                notice.new_checked = True
                count = len(json.loads(notice.record_ids))
                existing_head, sep, _ = notice.text.partition("本次 ")
                head = existing_head if sep else role_prefix
                notice.text = f"{head}本次 {count} 个 · 账号已解绑，未判定物品不标 NEW"
                changed.append(notice.id)
            return changed, replacement
        return [], replacement

    @classmethod
    @with_read_session
    async def sender_profile(cls, session: AsyncSession, event: Event) -> tuple[str, str]:
        result = await session.execute(
            select(CoreUser)
            .where(col(CoreUser.user_id) == event.user_id, col(CoreUser.bot_id) == event.bot_id)
            .order_by((col(CoreUser.group_id) == event.group_id).desc().nulls_last(), col(CoreUser.id).desc())
            .limit(1)
        )
        row = result.scalars().first()
        if row is None:
            return "", ""
        name = row.user_name if row.user_name not in (None, "1") else ""
        avatar = row.user_icon if row.user_icon not in (None, "1") else ""
        return name, avatar

    @classmethod
    @with_read_session
    async def result_accounts(cls, session: AsyncSession) -> list[str]:
        """仅返回存在需要立刻汇总/过滤记录的账号，避免巡检每分钟对未满批活跃账号做 N+1 空查。"""
        counts = (
            select(
                col(ChestRecord.account_id).label("account_id"),
                col(ChestRecord.run_id).label("run_id"),
                func.count().label("qty"),
            )
            .where(col(ChestRecord.state) == "success", col(ChestRecord.notice_id) == "")
            .group_by(col(ChestRecord.account_id), col(ChestRecord.run_id))
            .subquery()
        )
        result = await session.execute(
            select(
                counts.c.account_id,
                counts.c.run_id,
                counts.c.qty,
                Account.token,
                Account.token_state,
                Account.subscribed,
                Account.subscribe_threshold,
                Account.subscribe_roles,
                ChestTask.run_id,
                ChestTask.status,
            )
            .outerjoin(Account, col(Account.id) == counts.c.account_id)
            .outerjoin(ChestTask, col(ChestTask.account_id) == counts.c.account_id)
        )
        ready: list[str] = []
        seen: set[str] = set()
        for (
            acc_id,
            rec_run_id,
            qty,
            token,
            token_state,
            subscribed,
            threshold,
            roles,
            task_run_id,
            task_status,
        ) in result.all():
            if acc_id in seen:
                continue
            unbound = token is None or (not token and token_state == "expired")
            inactive = task_status != "active" or task_run_id != rec_run_id
            limit = effective_threshold(threshold or 10) if subscribed else UNSUBSCRIBED_MAX_BATCH
            if unbound or inactive or bool(subscribed and roles) or qty >= limit:
                seen.add(acc_id)
                ready.append(acc_id)
        return ready

    @classmethod
    @with_read_session
    async def linked_accounts(cls, session: AsyncSession, owner_id: str) -> list[Account]:
        result = await session.execute(
            select(Account)
            .join(AccountLink, col(AccountLink.account_id) == col(Account.id))
            .join(Binding, col(Binding.id) == col(AccountLink.owner_id))
            .where(
                col(AccountLink.owner_id) == owner_id,
                col(Account.user_id) == col(Binding.user_id),
                col(Account.bot_id) == col(Binding.platform),
            )
            .order_by(col(Account.domestic), col(Account.cuid))
        )
        return list(result.scalars().all())

    @classmethod
    @with_read_session
    async def account_owners(cls, session: AsyncSession, account_id: str) -> list[str]:
        links = await session.execute(select(col(AccountLink.owner_id)).where(AccountLink.account_id == account_id))
        bindings = await session.execute(select(col(Binding.id)).where(Binding.account_id == account_id))
        return list({*links.scalars().all(), *bindings.scalars().all()})

    @classmethod
    @with_session
    async def rebind_pending_records(
        cls, session: AsyncSession, account_id: str, old_sub_id: int, new_sub_id: int
    ) -> None:
        if old_sub_id == new_sub_id:
            return
        await session.execute(
            update(ChestRecord)
            .where(
                ChestRecord.account_id == account_id,
                ChestRecord.subscription_id == old_sub_id,
                ChestRecord.notice_id == "",
            )
            .values(subscription_id=new_sub_id)
            .execution_options(synchronize_session=False)
        )

    @classmethod
    @with_read_session
    async def pending_results(cls, session: AsyncSession, account_id: str) -> list[ChestRecord]:
        result = await session.execute(
            select(ChestRecord)
            .where(
                col(ChestRecord.account_id) == account_id,
                col(ChestRecord.state) == "success",
                col(ChestRecord.notice_id) == "",
            )
            .order_by(col(ChestRecord.created_at), col(ChestRecord.id))
        )
        return list(result.scalars().all())

    @classmethod
    @with_read_session
    async def records(cls, session: AsyncSession, ids: list[str], *, strict: bool = True) -> list[ChestRecord]:
        result = await session.execute(select(ChestRecord).where(col(ChestRecord.id).in_(ids)))
        rows = {row.id: row for row in result.scalars().all()}
        if strict:
            return [rows[key] for key in ids]
        return [rows[key] for key in ids if key in rows]

    @classmethod
    @with_session
    async def prepare_new_items(
        cls, session: AsyncSession, account_id: str, notice_ids: list[str], owned: set[str] | None
    ) -> None:
        if owned is None:
            return
        account = await session.get(Account, account_id)
        if account is None:
            raise DataError("开箱通知对应的账号不存在。")
        result = await session.execute(
            select(Notice).where(
                Notice.account_id == account_id,
                col(Notice.id).in_(notice_ids),
                col(Notice.new_checked).is_(False),
                Notice.delivery_state == "pending",
            )
        )
        notices = list(result.scalars().all())
        if not notices:
            return
        ids = {key for notice in notices for key in json.loads(notice.record_ids)}
        result = await session.execute(
            select(ChestRecord)
            .where(ChestRecord.account_id == account_id, col(ChestRecord.id).in_(ids))
            .order_by(col(ChestRecord.created_at), col(ChestRecord.id))
        )
        # 首次通知仅建立基线；积压的多组结果一起比较，避免更新快照后漏掉后续组的NEW。
        new_ids = owned - set(json.loads(account.bag_snapshot)) if account.bag_snapshot else set()
        for record in result.scalars().all():
            asset_id = ""
            if record.result:
                try:
                    asset_id = str(OpenResult.model_validate_json(record.result).asset_id)
                except (ValidationError, ValueError) as error:
                    logger.warning(
                        f"[WuwaTappoUID] 开箱流水 {record.id} 解析失败，跳过本条 NEW 判定：{type(error).__name__}"
                    )
            record.fresh = bool(asset_id) and asset_id in new_ids
            if asset_id:
                new_ids.discard(asset_id)
            session.add(record)
        account.bag_snapshot = json.dumps(sorted(owned), separators=(",", ":"))
        session.add(account)
        for notice in notices:
            notice.new_checked = True
            session.add(notice)

    @classmethod
    @with_read_session
    async def chest_history(
        cls, session: AsyncSession, account_id: str, since: float, until: float
    ) -> tuple[float | None, list[tuple[str, int, int | None]]]:
        conditions = (col(ChestRecord.account_id) == account_id, col(ChestRecord.state) == "success")
        starts = union_all(
            select(func.min(col(ChestRecord.created_at)).label("first_at")).where(*conditions),
            select(func.min(col(ChestSummary.first_at))).where(
                col(ChestSummary.account_id) == account_id, col(ChestSummary.day) == 0
            ),
        ).subquery()
        first_at = await session.scalar(select(func.min(starts.c.first_at)))
        recent = (
            select(
                col(ChestRecord.result).label("result"), func.count().label("quantity"), literal(None).label("clicks")
            )
            .where(*conditions, col(ChestRecord.created_at) >= since, col(ChestRecord.created_at) <= until)
            .group_by(col(ChestRecord.result))
        )
        archive_days = (
            col(ChestSummary.day) == 0
            if since == 0
            else (col(ChestSummary.day) >= since) & (col(ChestSummary.day) <= until)
        )
        archived = select(col(ChestSummary.result), col(ChestSummary.quantity), col(ChestSummary.clicks)).where(
            col(ChestSummary.account_id) == account_id, archive_days
        )
        # 同一条SELECT同时读取原始流水和归档，归档事务提交前后都不会漏计或重复计数。
        history = union_all(recent, archived).subquery()
        result = await session.execute(
            select(history.c.result, history.c.quantity, history.c.clicks).order_by(history.c.result)
        )
        return first_at, [(payload, count, clicks) for payload, count, clicks in result.all()]

    @classmethod
    @with_read_session
    async def binding(cls, session: AsyncSession, identity: str) -> Binding | None:
        return await session.get(Binding, identity)

    @classmethod
    @with_read_session
    async def account(cls, session: AsyncSession, account_id: str) -> Account | None:
        return await session.get(Account, account_id)

    @classmethod
    @with_session
    async def touch_account(cls, session: AsyncSession, account_id: str, now: float) -> None:
        account = await session.get(Account, account_id)
        if account is not None and account.verified_at < now:
            account.verified_at = now
            session.add(account)

    @classmethod
    @with_read_session
    async def task(cls, session: AsyncSession, account_id: str) -> ChestTask | None:
        return await session.get(ChestTask, account_id)

    @classmethod
    @with_read_session
    async def other_task_running(cls, session: AsyncSession, account: Account) -> bool:
        # 同一游戏账号只允许一轮有效任务，防止不同绑定反复切换活跃设备。
        result = await session.execute(
            select(ChestTask.account_id)
            .join(Account, col(Account.id) == col(ChestTask.account_id))
            .where(
                col(Account.cuid) == account.cuid,
                col(Account.domestic) == account.domestic,
                col(Account.id) != account.id,
                col(ChestTask.status).in_(["active", "paused"]),
                col(ChestTask.expires_at) > func.coalesce(col(ChestTask.paused_at), time.time()),
            )
            .limit(1)
        )
        return result.first() is not None

    @classmethod
    @with_read_session
    async def due_recoveries(cls, session: AsyncSession, hour: int, day: str) -> list[ChestTask]:
        result = await session.execute(
            select(ChestTask)
            .join(RecoverySchedule, col(RecoverySchedule.account_id) == col(ChestTask.account_id))
            .where(
                col(RecoverySchedule.owner_id) == col(ChestTask.owner_id),
                RecoverySchedule.hour == hour,
                RecoverySchedule.last_day != day,
                col(ChestTask.status).in_(["active", "paused"]),
            )
        )
        return list(result.scalars().all())

    @classmethod
    @with_read_session
    async def recovery_rule(cls, session: AsyncSession, owner_id: str, account_id: str) -> RecoverySchedule | None:
        return await session.get(RecoverySchedule, (owner_id, account_id))

    @classmethod
    @with_read_session
    async def active_tasks(cls, session: AsyncSession) -> list[ChestTask]:
        result = await session.execute(select(ChestTask).where(col(ChestTask.status).in_(["active", "paused"])))
        return list(result.scalars().all())

    @classmethod
    @with_read_session
    async def renewable_accounts(cls, session: AsyncSession, deadline: float, now: float) -> list[str]:
        result = await session.execute(
            select(col(Account.id)).where(
                Account.token_state == "ready",
                col(Account.renew_unsupported).is_(False),
                Account.token != "",
                or_(Account.token_expires_at == 0, Account.token_expires_at <= deadline),
                Account.token_renew_after <= now,
            )
        )
        return list(result.scalars().all())

    @classmethod
    @with_read_session
    async def notice_accounts(
        cls, session: AsyncSession, until: float, limit: int = 100, after: tuple[float, str] | None = None
    ) -> list[tuple[str, float]]:
        first_at = func.min(col(Notice.created_at))
        query = (
            select(Notice.account_id, first_at)
            .where(Notice.delivery_state == "pending", Notice.created_at <= until)
            .group_by(col(Notice.account_id))
        )
        if after is not None:
            created_at, account_id = after
            query = query.having(
                or_(first_at > created_at, (first_at == created_at) & (Notice.account_id > account_id))
            )
        result = await session.execute(query.order_by(first_at, col(Notice.account_id)).limit(limit))
        return [(account_id, created_at) for account_id, created_at in result.all()]

    @classmethod
    @with_read_session
    async def notices(
        cls, session: AsyncSession, account_id: str | None = None, subscription_id: int | None = None
    ) -> list[Notice]:
        query = select(Notice).where(Notice.delivery_state == "pending")
        if account_id is not None:
            query = query.where(Notice.account_id == account_id)
        if subscription_id is not None:
            query = query.where(Notice.subscription_id == subscription_id)
        result = await session.execute(query.order_by(col(Notice.created_at), col(Notice.id)))
        return list(result.scalars().all())

    @classmethod
    @with_session
    async def mark_unroutable(cls, session: AsyncSession, subscription_id: int) -> list[Notice]:
        subscription = await session.get(Subscribe, subscription_id)
        if subscription is not None and subscription.WS_BOT_ID:
            return []
        result = await session.execute(
            select(Notice).where(Notice.subscription_id == subscription_id, Notice.delivery_state == "pending")
        )
        rows = list(result.scalars().all())
        now = time.time()
        for row in rows:
            row.delivery_state = "unroutable"
            row.finished_at = now
            row.last_error = "通知订阅已删除" if subscription is None else "通知订阅缺少机器人标识"
            session.add(row)
        return rows

    @classmethod
    @timed("database-write", slow=2)
    @with_session
    async def notice_attempts(cls, session: AsyncSession, ids: list[str]) -> None:
        await session.execute(
            update(Notice)
            .where(col(Notice.id).in_(ids), Notice.delivery_state == "pending")
            .values(attempts=col(Notice.attempts) + 1)
            .execution_options(synchronize_session=False)
        )

    @classmethod
    @timed("database-write", slow=2)
    @with_session
    async def mark_submitted(cls, session: AsyncSession, ids: list[str]) -> None:
        now = time.time()
        await session.execute(
            update(Notice)
            .where(col(Notice.id).in_(ids), Notice.delivery_state == "pending")
            .values(submitted=True, submitted_at=now, delivery_state="submitted", finished_at=now, last_error="")
            .execution_options(synchronize_session=False)
        )

    @classmethod
    @timed("database-write", slow=2)
    @with_session
    async def mark_superseded(
        cls, session: AsyncSession, ids: list[str], reason: str = "提醒已失效", *, reset_reminded: bool = True
    ) -> set[str]:
        if not ids:
            return set()
        now = time.time()
        result = await session.execute(
            select(Notice).where(col(Notice.id).in_(ids), Notice.delivery_state == "pending")
        )
        rows = list(result.scalars().all())
        if not rows:
            return set()
        affected: set[tuple[str, str]] = set()
        for row in rows:
            row.delivery_state = "superseded"
            row.finished_at = now
            row.last_error = reason[:160]
            session.add(row)
            if reset_reminded and row.account_id and row.task_run_id and not row.id.startswith("xwla"):
                affected.add((row.account_id, row.task_run_id))
        await session.flush()
        reset_accounts: set[str] = set()
        for account_id, run_id in affected:
            task = await session.get(ChestTask, account_id)
            if task is None or task.run_id != run_id or not task.reminded or task.status not in ("active", "paused"):
                continue
            existing = await session.execute(
                select(Notice.task_expires_at).where(
                    Notice.account_id == account_id,
                    Notice.task_run_id == run_id,
                    col(Notice.delivery_state).in_(["pending", "submitted"]),
                )
            )
            already_covered = any(
                expires is not None and abs(task.expires_at - expires) <= 1.0 for expires in existing.scalars().all()
            )
            if not already_covered:
                task.reminded = False
                session.add(task)
                reset_accounts.add(account_id)
        return reset_accounts

    @classmethod
    @timed("database-write", slow=2)
    @with_session
    async def record_chest_open(
        cls, session: AsyncSession, account_id: str, info_json: str, verified_at: float, record: ChestRecord
    ) -> bool:
        """原子写入开箱流水并累增同轮任务成功数；按流水主键幂等，防止补写重复计数。"""
        if await session.get(ChestRecord, record.id) is not None:
            return False
        session.add(record)
        account = await session.get(Account, account_id)
        if account is not None:
            merged = UserInfo.model_validate_json(info_json).merge_saved(account.info)
            account.info = merged.model_dump_json()
            account.verified_at = max(account.verified_at, verified_at)
            session.add(account)
        task = await session.get(ChestTask, account_id)
        if task is not None and task.run_id == record.run_id:
            task.successes += 1
            session.add(task)
        return True

    @classmethod
    @timed("database-write", slow=2)
    @with_session
    async def notice_error(cls, session: AsyncSession, ids: list[str], message: str) -> None:
        await session.execute(
            update(Notice)
            .where(col(Notice.id).in_(ids), Notice.delivery_state == "pending")
            .values(last_error=message[:160])
            .execution_options(synchronize_session=False)
        )

    @classmethod
    @with_read_session
    async def _orphaned_subscription_ids(
        cls,
        session: AsyncSession,
        subscription_ids: list[int] | None,
        protected_ids: Collection[int],
        limit: int,
    ) -> list[int]:
        references = or_(
            *(
                select(model.subscription_id).where(model.subscription_id == Subscribe.id).correlate(Subscribe).exists()
                for model in (ChestTask, ChestRecord, Notice, LoginSession)
            )
        )
        query = select(Subscribe.id).where(
            col(Subscribe.task_name).in_(["WuwaTappo宝箱", "WuwaTappo登录"]), ~references
        )
        if subscription_ids is not None:
            query = query.where(col(Subscribe.id).in_(subscription_ids))
        if protected_ids:
            query = query.where(col(Subscribe.id).not_in(protected_ids))
        result = await session.execute(query.order_by(col(Subscribe.id)).limit(limit))
        return list(result.scalars().all())

    @classmethod
    @with_session
    async def _delete_orphaned_subscriptions(
        cls,
        session: AsyncSession,
        subscription_ids: list[int] | None,
        protected_ids: Collection[int],
        limit: int,
    ) -> int:
        references = or_(
            *(
                select(model.subscription_id).where(model.subscription_id == Subscribe.id).correlate(Subscribe).exists()
                for model in (ChestTask, ChestRecord, Notice, LoginSession)
            )
        )
        query = select(Subscribe.id).where(
            col(Subscribe.task_name).in_(["WuwaTappo宝箱", "WuwaTappo登录"]), ~references
        )
        if subscription_ids is not None:
            query = query.where(col(Subscribe.id).in_(subscription_ids))
        if protected_ids:
            query = query.where(col(Subscribe.id).not_in(protected_ids))
        result = await session.execute(query.order_by(col(Subscribe.id)).limit(limit))
        ids = list(result.scalars().all())
        if ids:
            await session.execute(
                delete(Subscribe).where(col(Subscribe.id).in_(ids)).execution_options(synchronize_session=False)
            )
        return len(ids)

    @classmethod
    async def cleanup_subscriptions(
        cls,
        subscription_ids: list[int] | None = None,
        limit: int = 100,
        *,
        protected_ids: Collection[int] = (),
    ) -> int:
        # 先走只读预检，无孤儿订阅时跳过写锁，减少每分钟巡检对 SQLite 写锁的争用。
        if not await cls._orphaned_subscription_ids(subscription_ids, protected_ids, 1):
            return 0
        return await cls._delete_orphaned_subscriptions(subscription_ids, protected_ids, limit)

    @classmethod
    @with_read_session
    async def subscription(cls, session: AsyncSession, subscription_id: int) -> Subscribe | None:
        return await session.get(Subscribe, subscription_id)

    @classmethod
    @timed("database-write", slow=2)
    @with_session
    async def save(cls, session: AsyncSession, *rows: SQLModel) -> None:
        # 一次调用内保存任务、开箱结果和待发通知，同一事务提交。
        for row in rows:
            await session.merge(row)
