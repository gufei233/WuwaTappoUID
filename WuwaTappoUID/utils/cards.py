"""真实开箱结果和分类背包到 Pillow 卡片的数据适配。"""

import asyncio
import hashlib
import re
import time
from collections import OrderedDict
from dataclasses import dataclass, replace
from datetime import datetime
from pathlib import Path

from gsuid_core.logger import logger
from gsuid_core.models import Event
from pydantic import BaseModel

from .api import WuwaAPI
from .atlas_card import RARITIES as ATLAS_RARITIES
from .atlas_card import AtlasGroup, AtlasItem, render_atlas_card
from .backpack import ATLAS_USAGE, BAG_USAGE, BagFilter
from .chest_card import Card, render_chest_card
from .database import Account, ChestRecord, ChestTask, Store, identity
from .formatting import mask_cuid
from .render_cache import LocalImage, render_in_thread
from .render_common import Header, Progress
from .reply_card import PetShowcase, TaskSnapshot, render_account, render_clicks, render_task
from .resources import Resources
from .role_names import match_series_id, resolve_roles, resolve_series
from .schema import (
    ApiError,
    DataError,
    Item,
    NetworkError,
    OpenResult,
    OperationStopped,
    SynthesisResult,
    UserInfo,
    WuwaError,
)
from .statistics import CHINA, ChestStatistics, StatisticsPeriod
from .statistics_card import render_statistics

KINDS = {"character": "角色", "accessory": "配件", "emote": "表情"}
RESULT_PAGE_SIZE = 40
AVATAR_CACHE_BYTES = 16 * 1024 * 1024
AVATAR_CACHE_ITEMS = 256
CATALOG_PATH = Path(__file__).parent.parent / "assets" / "tappo" / "catalog.json"
ROLE_SKIN_ASSET = re.compile(r"role_(\d+)_(\d+)", re.I)
ROLE_EMOTE_ASSET = re.compile(r"emote_(\d+)_[a-z0-9]+", re.I)


def asset_role(role_id: str | int, asset_name: str | None) -> str:
    """对齐官方 resolveAtlasRoleId：优先非0 role_id，否则从角色皮肤或专属表情文件名提取。"""
    role = str(role_id or "").strip()
    if role and role != "0":
        return role
    stem = re.sub(r"\.png$", "", (asset_name or "").strip(), flags=re.I)
    match = ROLE_SKIN_ASSET.fullmatch(stem) or ROLE_EMOTE_ASSET.fullmatch(stem)
    return match[1] if match else "0"


def asset_series(series_name: str | int, series_id: str | int, asset_name: str | None) -> str:
    """对齐官方 resolveAtlasSeriesName：优先 series_name/series_id，否则从角色皮肤文件名提取。"""
    series = str(series_name or series_id or "").strip()
    if series:
        return series
    stem = re.sub(r"\.png$", "", (asset_name or "").strip(), flags=re.I)
    match = ROLE_SKIN_ASSET.fullmatch(stem)
    return match[2] if match else ""


class CatalogEntry(BaseModel):
    asset: int | str
    name: str
    type: str
    rarity: str
    role: int | str = 0
    series: str = ""


class BundledCatalog(BaseModel):
    items: list[CatalogEntry]
    roles: dict[str, str]
    series: dict[str, str] = {}


class SenderProfile(BaseModel):
    nickname: str | None = None
    avatar: str | None = None


@dataclass
class ResultContext:
    header: Header
    progress: list[Progress] | None


@dataclass
class AvatarRequest:
    lock: asyncio.Lock
    users: int = 0


class Cards:
    def __init__(self, api: WuwaAPI, resources: Resources) -> None:
        self.api = api
        self.resources = resources
        catalog = BundledCatalog.model_validate_json(CATALOG_PATH.read_bytes())
        self._bundled_catalog = {str(item.asset): item for item in catalog.items}
        self._bundled_roles = catalog.roles
        self._bundled_series = catalog.series
        self._catalog_source: tuple[int, int] | None = None
        self._catalog_map: dict[str, CatalogEntry] = {}
        self._catalog_types: dict[str, list[CatalogEntry]] = {}
        self._catalog_rarities: dict[tuple[str, str], list[CatalogEntry]] = {}
        self._avatars: OrderedDict[str, tuple[float, bytes]] = OrderedDict()
        self._avatar_bytes = 0
        self._avatar_lock = asyncio.Lock()
        self._avatar_requests: dict[str, AvatarRequest] = {}
        self._cache_cleanup_after = 0.0

    async def prune_caches(self) -> None:
        if self._cache_cleanup_after > time.time():
            return
        async with self._avatar_lock:
            await self.resources.disk(Resources.prune_files, self.resources.root / "avatars")
        await self.resources.prune_generated()
        self._cache_cleanup_after = time.time() + 86400

    def _cache_avatar(self, url: str, face: bytes) -> None:
        old = self._avatars.pop(url, None)
        if old is not None:
            self._avatar_bytes -= len(old[1])
        if len(face) > AVATAR_CACHE_BYTES:
            return
        while self._avatars and (
            self._avatar_bytes + len(face) > AVATAR_CACHE_BYTES or len(self._avatars) >= AVATAR_CACHE_ITEMS
        ):
            _, old = self._avatars.popitem(last=False)
            self._avatar_bytes -= len(old[1])
        self._avatars[url] = (time.time() + 3600, face)
        self._avatar_bytes += len(face)

    async def avatar(self, url: str) -> bytes:
        request = self._avatar_requests.setdefault(url, AvatarRequest(asyncio.Lock()))
        request.users += 1
        try:
            async with request.lock:
                return await self._avatar(url)
        finally:
            request.users -= 1
            if not request.users:
                del self._avatar_requests[url]

    @staticmethod
    def _read_fresh_avatar(path: Path, max_age: float = 3600) -> bytes | None:
        try:
            if path.stat().st_mtime > time.time() - max_age:
                raw = path.read_bytes()
                path.touch()
                return raw
        except OSError:
            return None
        return None

    async def _avatar(self, url: str) -> bytes:
        cached = self._avatars.get(url)
        if cached is not None and cached[0] > time.time():
            self._avatars.move_to_end(url)
            return cached[1]
        path = self.resources.root / "avatars" / (hashlib.sha256(url.encode()).hexdigest() + ".png")
        async with self._avatar_lock:
            face = await self.resources.disk(self._read_fresh_avatar, path)
            if face is not None:
                self._cache_avatar(url, face)
                return face
        face = await self.api.fetch_bytes(url)
        async with self._avatar_lock:
            await self.resources.disk(self.resources._write_file, path, face)
        self._cache_avatar(url, face)
        return face

    def _refresh_catalog(self) -> None:
        live = self.resources.catalog
        source = (id(live), id(self.resources.dictionary))
        if source == self._catalog_source:
            return
        if live is None:
            self._catalog_map = self._bundled_catalog
        else:
            self._catalog_map = {
                str(item.asset_id): CatalogEntry(
                    asset=item.asset_id,
                    name=self.resources.name(item.asset_name, item.asset_id),
                    type="character" if item.asset_type == "character_skin" else item.asset_type,
                    rarity=str(item.rarity).lower(),
                    role=asset_role(item.role_id, item.asset_name),
                    series=asset_series(item.series_name, item.series_id, item.asset_name),
                )
                for item in live.items
            }
        self._catalog_types = {}
        self._catalog_rarities = {}
        for entry in self._catalog_map.values():
            self._catalog_types.setdefault(entry.type, []).append(entry)
            self._catalog_rarities.setdefault((entry.type, entry.rarity), []).append(entry)
        self._catalog_source = source

    @property
    def catalog(self) -> dict[str, CatalogEntry]:
        self._refresh_catalog()
        return self._catalog_map

    def catalog_group(self, kind: str, rarity: str | None = None) -> list[CatalogEntry]:
        self._refresh_catalog()
        if rarity is None:
            return self._catalog_types[kind] if kind in self._catalog_types else []
        key = (kind, rarity)
        return self._catalog_rarities[key] if key in self._catalog_rarities else []

    def kind(self, asset_id: str | int, raw: str = "") -> str:
        key = str(asset_id)
        manifest = self.resources.manifest
        if manifest is not None:
            for group, kind in (
                (manifest.character_skin, "character"),
                (manifest.accessory, "accessory"),
                (manifest.emote, "emote"),
            ):
                if key in group:
                    return kind
        catalog = self.catalog
        if key in catalog:
            return catalog[key].type
        return "character" if raw == "character_skin" else raw

    @staticmethod
    def _read_images(paths: dict[str, Path]) -> dict[str, bytes]:
        loaded: dict[str, bytes] = {}
        for key, path in paths.items():
            try:
                loaded[key] = path.read_bytes()
            except OSError:
                continue
        return loaded

    def item_name(self, asset_id: str | int, raw: str | None = None) -> str:
        entry = self.catalog.get(str(asset_id))
        return entry.name if entry is not None and entry.name else self.resources.name(raw, asset_id)

    async def item_cards(self, items: list[Item], *, lazy: bool = False) -> list[Card]:
        if lazy:
            return await self._item_cards(items, lazy=True)
        async with self.resources.raw_cache_lock:
            return await self._item_cards(items, lazy=False)

    async def _item_cards(self, items: list[Item], *, lazy: bool) -> list[Card]:
        catalog = self.catalog
        manifest = self.resources.manifest
        paths: dict[str, Path] = {}
        cards = []
        for item in items:
            key = str(item.asset_id)
            entry = catalog[key] if key in catalog else None
            name = self.item_name(item.asset_id, item.asset_name)
            rarity = str(item.rarity or (entry.rarity if entry is not None else "common")).lower()
            cards.append(Card(name=name, rarity=rarity, kind=self.kind(key, item.asset_type)))
            if manifest is not None:
                relative = manifest.lookup(key)
                if relative:
                    paths[key] = self.resources._raw_path(self.resources._image_url(relative))
        if lazy:
            for item, card in zip(items, cards, strict=True):
                path = paths.get(str(item.asset_id))
                card.image = (
                    LocalImage(path, self.resources.revision, self.resources.atlas_tile_dir)
                    if path is not None
                    else None
                )
            return cards
        # 一批图片只进入一次线程池；同批重复物品共用一次文件读取。
        images = await self.resources.disk(self._read_images, paths) if paths else {}
        for item, card in zip(items, cards, strict=True):
            key = str(item.asset_id)
            card.image = images[key] if key in images else None
        return cards

    async def header(self, account: Account, available: int | None, event: Event) -> Header:
        # 与原项目一致：昵称和头像属于消息发送者；UID 属于绑定的鸣潮角色。
        cached_name, cached_avatar = await Store.sender_profile(event)
        sender = SenderProfile.model_validate(event.sender or {})
        nickname = sender.nickname or cached_name or "漂泊者"
        avatar_url = sender.avatar or cached_avatar
        if not avatar_url.startswith(("http://", "https://")):
            if event.bot_id == "onebot":
                avatar_url = f"https://q1.qlogo.cn/g?b=qq&nk={event.user_id}&s=640"
            elif event.bot_id == "qqgroup":
                avatar_url = f"https://q.qlogo.cn/qqapp/{event.bot_self_id}/{event.user_id}/100"
            else:
                avatar_url = ""
        face = None
        if avatar_url:
            try:
                async with asyncio.timeout(12):
                    face = await self.avatar(avatar_url)
            except OperationStopped:
                raise
            except (WuwaError, TimeoutError, OSError) as error:
                logger.warning(f"[WuwaTappoUID] 聊天头像暂不可用：{type(error).__name__}")
        info = UserInfo.parse_saved(account.info)
        uid = str(info.player_id) if info and info.player_id else ""
        return Header(nickname=nickname, uid=uid if uid != "0" else "", available=available, avatar=face)

    def entry_in_scope(
        self,
        entry: CatalogEntry,
        rarity: str | None = None,
        roles: set[str] | None = None,
        series: str | None = None,
    ) -> bool:
        if rarity and entry.rarity != rarity:
            return False
        if series and entry.series != series:
            return False
        return roles is None or str(entry.role) in roles

    def catalog_count(
        self,
        kind: str,
        rarity: str | None = None,
        roles: set[str] | None = None,
        series: str | None = None,
    ) -> int:
        entries = self.catalog_group(kind, rarity)
        if roles is None and not series:
            return len(entries)
        return sum(self.entry_in_scope(entry, None, roles, series) for entry in entries)

    def progress(
        self,
        items: list[Item],
        rarity: str | None = None,
        roles: set[str] | None = None,
        series: str | None = None,
    ) -> list[Progress]:
        """三类收集进度；给出稀有度、角色或系列时，已有和总数都只统计该范围。"""
        owned: dict[str, set[str]] = {kind: set() for kind in KINDS}
        for item in items:
            if item.quantity > 0 and self.in_scope(item, rarity, roles, series):
                kind = self.kind(item.asset_id, item.asset_type)
                if kind in owned:
                    owned[kind].add(str(item.asset_id))
        return [
            Progress(label, len(owned[kind]), self.catalog_count(kind, rarity, roles, series))
            for kind, label in KINDS.items()
        ]

    async def draw(
        self, header: Header, title: str, cards: list[Card], note: str, progress: list[Progress] | None = None
    ) -> bytes:
        return await render_in_thread(render_chest_card, header, title, cards, note, progress)

    @staticmethod
    def task_snapshot(task: ChestTask, subscription_text: str) -> TaskSnapshot:
        return TaskSnapshot(
            task.status,
            task.pause_reason,
            task.started_at,
            task.expires_at,
            task.paused_at,
            task.successes,
            subscription_text,
        )

    async def pet_showcase(self, info: UserInfo, *, sleeping: bool = False) -> PetShowcase:
        head: bytes | None = None
        body: bytes | None = None
        accessory: bytes | None = None
        offset: tuple[float, float] = (0.0, 0.0)
        character_name = ""
        accessory_name = ""
        if info.character is not None and info.character.equipped:
            character_name = self.item_name(info.character.id, info.character.name)
            try:
                head, body, offset = await self.resources.character_layers(info.character, sleeping=sleeping)
            except OperationStopped:
                raise
            except (WuwaError, OSError) as error:
                detail = (
                    error.details
                    if isinstance(error, (ApiError, NetworkError))
                    else str(error)
                    if isinstance(error, WuwaError)
                    else type(error).__name__
                )
                logger.warning(f"[WuwaTappoUID] 桌宠立绘暂不可用，使用占位：{detail}。")
        if info.accessory is not None and info.accessory.equipped:
            accessory_name = self.item_name(info.accessory.id, info.accessory.name)
            try:
                accessory = await self.resources.desktop_asset_image(info.accessory, "accessory")
            except OperationStopped:
                raise
            except (WuwaError, OSError):
                accessory = None
        emotes: list[tuple[bytes | None, str]] = []
        for item in info.equipped_emotes[:5]:
            raw: bytes | None = None
            try:
                raw = await self.resources.desktop_asset_image(item, "emote")
            except OperationStopped:
                raise
            except (WuwaError, OSError):
                raw = None
            emotes.append((raw, self.item_name(item.id, item.name)))
        return PetShowcase(
            head=head,
            body=body,
            accessory=accessory,
            accessory_offset=offset,
            character_name=character_name,
            accessory_name=accessory_name,
            emotes=emotes,
        )

    async def account_summary(
        self,
        account: Account,
        task: ChestTask | None,
        event: Event,
    ) -> bytes:
        info = UserInfo.parse_saved(account.info)
        if info is None:
            raise DataError("账号快照暂不可用，请重试。")
        label = account.subscription_text
        snapshot = self.task_snapshot(task, label) if task is not None else None
        profile = await self.header(account, None, event)
        showcase = await self.pet_showcase(info, sleeping=account.device_sleeping)
        rule = await Store.recovery_rule(identity(event.bot_id, event.user_id), account.id)
        recovery_text = rule.label if rule else "手动恢复"
        if account.device_sleeping:
            recovery_text = f"缓存数据 · {recovery_text}"
        return await render_in_thread(
            render_account,
            profile,
            info,
            mask_cuid(account.cuid),
            snapshot,
            label,
            showcase,
            account.session_label,
            recovery_text,
            account.device_sleeping,
        )

    async def click_summary(
        self,
        account: Account,
        event: Event,
        requested: int | None = None,
        delta: int = 0,
    ) -> bytes:
        info = UserInfo.parse_saved(account.info)
        if info is None:
            raise DataError("账号快照暂不可用，请重试。")
        profile = await self.header(account, None, event)
        return await render_in_thread(
            render_clicks,
            profile,
            info,
            requested,
            delta,
        )

    async def task_summary(self, account: Account, task: ChestTask, event: Event) -> bytes:
        snapshot = self.task_snapshot(task, account.subscription_text)
        profile = await self.header(account, None, event)
        return await render_in_thread(render_task, profile, snapshot)

    async def results(
        self, records: list[ChestRecord], available: int | None, note: str, context: ResultContext
    ) -> tuple[bytes, ...]:
        pages = (len(records) + RESULT_PAGE_SIZE - 1) // RESULT_PAGE_SIZE
        images = []
        for offset in range(0, len(records), RESULT_PAGE_SIZE):
            page_note = f"{note} · 第 {offset // RESULT_PAGE_SIZE + 1}/{pages} 页" if pages > 1 else note
            images.append(
                await self.result_page(records[offset : offset + RESULT_PAGE_SIZE], available, page_note, context)
            )
        return tuple(images)

    async def result_page(
        self, records: list[ChestRecord], available: int | None, note: str, context: ResultContext
    ) -> bytes:
        results = [OpenResult.model_validate_json(record.result) for record in records if record.result]
        loaded = iter(
            await self.item_cards(
                [
                    Item(asset_id=result.asset_id, asset_name=result.asset_name, rarity=result.rarity_type)
                    for result in results
                ]
            )
        )
        cards = [
            next(loaded) if record.result else Card(name="物品信息未收到", rarity="common", kind="未知")
            for record in records
        ]
        for card, record in zip(cards, records, strict=True):
            card.fresh = record.fresh and bool(record.result)
        header = replace(context.header, available=available)
        return await self.draw(header, "开箱结果", cards, note, context.progress)

    def item_role(self, item: Item) -> str:
        role = asset_role(item.role_id, item.asset_name)
        if role != "0":
            return role
        entry = self.catalog.get(str(item.asset_id))
        return str(entry.role) if entry is not None else "0"

    def item_series(self, item: Item) -> str:
        series = asset_series(item.series_name, item.series_id, item.asset_name)
        if series:
            return series
        entry = self.catalog.get(str(item.asset_id))
        return entry.series if entry is not None else ""

    def _role_table(self) -> dict[str, str]:
        # 仅保留共鸣者数字角色 ID，排除 dict_zh.character 中混存的 .png 服饰键与无效 2000（阿布）。
        roles = {
            str(key): value
            for key, value in self._bundled_roles.items()
            if str(key).isdigit() and str(key) not in ("0", "2000") and value
        }
        if self.resources.dictionary is not None:
            for key, value in self.resources.dictionary.character.items():
                if str(key).isdigit() and str(key) not in ("0", "2000") and value:
                    roles[str(key)] = value
        return roles

    def _series_table(self) -> dict[str, str]:
        series = dict(self._bundled_series)
        if self.resources.dictionary is not None:
            for key, value in self.resources.dictionary.series.items():
                key_str = str(key).strip()
                if key_str and value and key_str not in series:
                    series[key_str] = value if "系列" in value else f"{value}系列"
        return series

    def role_ids(self, name: str) -> set[str] | None:
        if not name:
            return None
        return resolve_roles(name, self._role_table())

    def resolve_subscribe_roles(self, names: tuple[str, ...] | list[str]) -> tuple[set[str], str]:
        if not names:
            return set(), ""
        table = self._role_table()
        ids: set[str] = set()
        labels: list[str] = []
        for raw in names:
            matched = resolve_roles(raw, table, command="订阅")
            ids.update(matched)
            for key in sorted(matched):
                label = table.get(key, "")
                if label and label not in labels:
                    labels.append(label)
        return ids, "、".join(labels)

    def resolve_filter_scope(
        self, filters: BagFilter, *, atlas: bool = False
    ) -> tuple[set[str] | None, str | None, str]:
        command = "图鉴" if atlas else "背包"
        usage = ATLAS_USAGE if atlas else BAG_USAGE
        series_table = self._series_table()
        role_table = self._role_table()
        series_id: str | None = None
        series_label = ""
        role_tokens = list(filters.roles)
        if filters.series:
            series_id, series_label = resolve_series(filters.series, series_table)
        else:
            remaining: list[str] = []
            for token in role_tokens:
                if (
                    token not in filters.explicit_roles
                    and series_id is None
                    and match_series_id(token, series_table) is not None
                ):
                    series_id, series_label = resolve_series(token, series_table)
                else:
                    remaining.append(token)
            role_tokens = remaining
        roles: set[str] | None = None
        role_labels: list[str] = []
        if role_tokens:
            roles = set()
            for token in role_tokens:
                matched = resolve_roles(token, role_table, command=command, fallback_usage=usage)
                roles.update(matched)
                for key in sorted(matched):
                    label = role_table.get(key, "")
                    if label and label not in role_labels:
                        role_labels.append(label)
        if series_id and filters.kind in ("accessory", "emote"):
            raise WuwaError("系列筛选仅适用于角色外观（配件与表情无系列区分）。")
        if roles is not None and filters.kind == "accessory":
            raise WuwaError("配件属于通用收集物，不区分角色。")
        description = filters.format_description(series_label=series_label, role_label="、".join(role_labels))
        return roles, series_id, description

    def in_scope(
        self,
        item: Item,
        rarity: str | None,
        roles: set[str] | None,
        series: str | None = None,
    ) -> bool:
        if rarity:
            entry = self.catalog.get(str(item.asset_id))
            if str(item.rarity or (entry.rarity if entry is not None else "")).strip().lower() != rarity:
                return False
        if series and self.item_series(item) != series:
            return False
        return roles is None or self.item_role(item) in roles

    def filter_bag(
        self,
        items: list[Item],
        filters: BagFilter,
        roles: set[str] | None,
        series: str | None = None,
    ) -> list[Item]:
        selected = []
        for item in items:
            if item.quantity <= (1 if filters.duplicates else 0):
                continue
            if filters.favorites and not item.is_collect:
                continue
            if filters.kind and self.kind(item.asset_id, item.asset_type) != filters.kind:
                continue
            if self.in_scope(item, filters.rarity, roles, series):
                selected.append(item)
        return selected

    async def backpack(
        self, account: Account, items: list[Item], event: Event, filters: BagFilter | None = None
    ) -> list[bytes]:
        filters = filters or BagFilter()
        roles, series, description = self.resolve_filter_scope(filters, atlas=False)
        selected = self.filter_bag(items, filters, roles, series)
        if description and not selected:
            raise WuwaError(f"没有符合条件的背包物品：{description}。")
        info = UserInfo.parse_saved(account.info)
        header = await self.header(account, info.remaining if info is not None else None, event)
        # 数量跟随筛选范围：稀有度、角色、系列限定三类进度和各稀有度的总数，分类再限定右上角的已收集；
        # “重复”与“收藏”只决定显示哪些格子，不改变收集口径。
        progress = self.progress(items, filters.rarity, roles, series)
        counted = [row for kind, row in zip(KINDS, progress, strict=True) if filters.kind in (None, kind)]
        header.available = None
        header.collected = (sum(row.owned for row in counted), sum(row.total for row in counted))
        groups: dict[str, list[Item]] = {name: [] for name in KINDS} if filters.kind is None else {filters.kind: []}
        for item in selected:
            groups.setdefault(self.kind(item.asset_id, item.asset_type), []).append(item)
        if description:
            groups = {kind: entries for kind, entries in groups.items() if entries}
        images = []
        for kind, entries in groups.items():
            async with self.resources.raw_cache_lock:
                loaded_cards = await self.item_cards(entries, lazy=True)
            cards = [
                AtlasItem(
                    card.name,
                    card.rarity if card.rarity in ATLAS_RARITIES else "common",
                    card.image,
                    item.quantity,
                    bool(item.is_collect),
                )
                for item, card in zip(entries, loaded_cards, strict=True)
            ]
            cards.sort(
                key=lambda card: (
                    ATLAS_RARITIES.index(card.rarity),
                    not card.collected,
                    card.name,
                )
            )
            rarity_groups = [
                AtlasGroup(
                    rarity,
                    selection,
                    len(selection),
                    self.catalog_count(kind, rarity, roles, series),
                )
                for rarity in ATLAS_RARITIES
                if (selection := [card for card in cards if card.rarity == rarity])
            ]
            duplicates = sum(card.quantity - 1 for card in cards)
            note = f"共 {len(cards)} 项    重复 {duplicates} 项"
            if description:
                note = f"筛选：{description}    {note}"
            images.append(
                await self.draw_atlas(
                    header,
                    f"背包 · {KINDS.get(kind, kind or '其他')}",
                    rarity_groups,
                    progress,
                    note,
                )
            )
        return images

    async def redeemed(self, account: Account, items: list[Item], event: Event) -> list[bytes]:
        info = UserInfo.parse_saved(account.info)
        info_header = await self.header(account, info.remaining if info is not None else None, event)
        cards = await self.item_cards(items)
        for card, item in zip(cards, items, strict=True):
            card.quantity = item.quantity
        return [
            await self.draw(
                info_header, "兑换获得", cards[offset : offset + RESULT_PAGE_SIZE], "兑换前后背包增加的物品"
            )
            for offset in range(0, len(cards), RESULT_PAGE_SIZE)
        ]

    async def chest_statistics(
        self, account: Account, event: Event, period: StatisticsPeriod, stats: ChestStatistics, first_at: float | None
    ) -> bytes:
        info_header = await self.header(account, None, event)
        top = [
            (self.item_name(item.asset_id, item.asset_name), str(item.rarity_type).strip().lower(), count)
            for item, count in stats.top
        ]
        coverage = "仅统计本插件记录"
        if first_at is not None:
            coverage += f" · 记录始于 {datetime.fromtimestamp(first_at, CHINA):%Y.%m.%d}"
        return await render_in_thread(render_statistics, info_header, period.caption(first_at), stats, top, coverage)

    async def draw_atlas(
        self, header: Header, title: str, groups: list[AtlasGroup], progress: list[Progress], note: str = ""
    ) -> bytes:
        return await render_in_thread(render_atlas_card, header, title, groups, progress, note)

    async def atlas(
        self,
        account: Account,
        items: list[Item],
        event: Event,
        filters: BagFilter | None = None,
    ) -> list[bytes]:
        filters = filters or BagFilter()
        roles, series, description = self.resolve_filter_scope(filters, atlas=True)
        quantities = {str(item.asset_id): item.quantity for item in items}
        collected_ids = {str(item.asset_id) for item in items if item.quantity > 0 and item.is_collect}
        progress = self.progress(items, filters.rarity, roles, series)
        counted = [row for kind, row in zip(KINDS, progress, strict=True) if filters.kind in (None, kind)]
        total_in_scope = sum(row.total for row in counted)
        if description and total_in_scope == 0:
            raise WuwaError(f"图鉴中没有符合条件的条目：{description}。")
        info = UserInfo.parse_saved(account.info)
        header = await self.header(account, info.remaining if info is not None else None, event)
        header.available = None
        header.collected = (sum(row.owned for row in counted), total_in_scope)
        candidate_kinds = list(KINDS) if filters.kind is None else [filters.kind]
        if description and filters.kind is None:
            candidate_kinds = [kind for kind, row in zip(KINDS, progress, strict=True) if row.total > 0]
        images: list[bytes] = []
        for name in candidate_kinds:
            page = await self.atlas_kind(
                header,
                quantities,
                collected_ids,
                progress,
                name,
                filters=filters,
                roles=roles,
                series=series,
                description=description if description != KINDS.get(filters.kind or "", "") else "",
            )
            if page is not None:
                images.append(page)
        if not images and filters.unowned:
            raise WuwaError(f"已全部收集：{description}。")
        return images

    async def atlas_kind(
        self,
        header: Header,
        quantities: dict[str, int],
        collected_ids: set[str],
        progress: list[Progress],
        kind: str,
        *,
        filters: BagFilter | None = None,
        roles: set[str] | None = None,
        series: str | None = None,
        description: str = "",
    ) -> bytes | None:
        active = filters or BagFilter()
        async with self.resources.raw_cache_lock:
            entries = [
                entry
                for entry in self.catalog_group(kind, active.rarity)
                if self.entry_in_scope(entry, None, roles, series)
            ]
            loaded = await self.item_cards(
                [Item(asset_id=entry.asset, asset_type=kind, rarity=entry.rarity) for entry in entries], lazy=True
            )
        groups = []
        missing_total = 0
        for rarity in ATLAS_RARITIES:
            scoped = [
                AtlasItem(
                    card.name,
                    rarity,
                    card.image,
                    quantities.get(str(entry.asset), 0),
                    str(entry.asset) in collected_ids,
                )
                for entry, card in zip(entries, loaded, strict=True)
                if (card.rarity if card.rarity in ATLAS_RARITIES else "common") == rarity
            ]
            if not scoped:
                continue
            owned_count = sum(card.quantity > 0 for card in scoped)
            total_count = len(scoped)
            visible = [card for card in scoped if card.quantity == 0] if active.unowned else scoped
            if not visible:
                continue
            # 对齐官方图鉴排序：已拥有在前，已收藏优先，再按名称稳定排列。
            visible.sort(key=lambda card: (card.quantity == 0, not card.collected, card.name))
            missing_total += sum(card.quantity == 0 for card in visible)
            groups.append(AtlasGroup(rarity, visible, owned_count, total_count))
        if active.unowned and not groups:
            return None
        notes = []
        if description:
            notes.append(f"筛选：{description}")
        if active.unowned:
            notes.append(f"待收集 {missing_total} 项")
        return await self.draw_atlas(header, f"图鉴 · {KINDS[kind]}", groups, progress, "    ".join(notes))

    async def synthesis(
        self,
        account: Account,
        results: list[SynthesisResult],
        items: list[Item] | None,
        event: Event,
        note: str,
        owned_before: set[str],
    ) -> list[bytes]:
        if not results:
            return []
        info = UserInfo.parse_saved(account.info)
        header = await self.header(account, info.remaining if info is not None else None, event)
        cards = await self.item_cards(
            [
                Item(asset_id=r.asset_id, asset_name=r.asset_name, asset_type=r.asset_type, rarity=r.rarity_type)
                for r in results
            ]
        )
        seen = set(owned_before)
        for card, result in zip(cards, results, strict=True):
            key = str(result.asset_id)
            card.fresh = key not in seen
            seen.add(key)
        pages = (len(cards) + RESULT_PAGE_SIZE - 1) // RESULT_PAGE_SIZE
        progress = self.progress(items) if items is not None else None
        return [
            await self.draw(
                header,
                "合成结果",
                cards[i * RESULT_PAGE_SIZE : (i + 1) * RESULT_PAGE_SIZE],
                f"{note} · 第 {i + 1}/{pages} 页" if pages > 1 else note,
                progress,
            )
            for i in range(pages)
        ]
