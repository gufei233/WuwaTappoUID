"""名称和完整物品图库：普通更新同步差异，强制更新逐文件覆盖。"""

import asyncio
import hashlib
import re
import time
from collections.abc import Callable
from pathlib import Path
from typing import ParamSpec, TypeVar
from urllib.parse import urlsplit
from uuid import uuid4

from gsuid_core.logger import logger
from PIL import Image
from pydantic import BaseModel, ValidationError

from .api import JSON, Download, WuwaAPI, parse
from .command_text import command_hint
from .item_image import render_tile
from .render_cache import RenderConfig, render_in_thread
from .schema import (
    AssetEntry,
    AssetManifest,
    DataError,
    DesktopAsset,
    DesktopCharacter,
    Dictionary,
    Item,
    MaintenanceError,
    OperationStopped,
    WuwaError,
)
from .settings import retry_limit

DEFAULT_HOST = "https://mc-wuwatappo.kurogames-global.com"
TEMP_FAILURE_COOLDOWN = 3600.0
CacheModel = TypeVar("CacheModel", bound=BaseModel)
DiskResult = TypeVar("DiskResult")
DiskArgs = ParamSpec("DiskArgs")


class Activity(BaseModel):
    assets_host: str = DEFAULT_HOST


class DictHost(BaseModel):
    url: dict[str, str]


class AssetHost(BaseModel):
    url: str


class CacheHeaders(BaseModel):
    etag: str = ""
    last_modified: str = ""


class FailedAsset(BaseModel):
    reason: str = ""
    retry_after: float = 0.0
    permanent: bool = False


class ResourceState(BaseModel):
    assets_host: str = DEFAULT_HOST
    headers: dict[str, CacheHeaders] = {}
    sources: dict[str, str] = {}
    failed_urls: dict[str, FailedAsset] = {}


class Catalog(BaseModel):
    items: list[Item]


class Resources:
    def __init__(self, api: WuwaAPI, root: Path) -> None:
        self.api = api
        self.root = root
        self.catalog_path = root / "catalog_live.json"
        self.catalog: Catalog | None = None
        self.path = root / "dict_zh.json"
        self.manifest_path = root / "appearance_asset.json"
        self.manifest_host_path = root / "appearance_asset_host.json"
        self.state_path = root / "resource_state.json"
        self.raw_dir = root / "item_originals"
        self.image_dir = root / "item_images"
        self.dictionary: Dictionary | None = None
        self.manifest: AssetManifest | None = None
        self.state = ResourceState()
        self.revision = 0
        self._update: asyncio.Task[str] | None = None
        self._update_force = False
        self._needs_retry = True
        self.raw_cache_lock = asyncio.Lock()
        self.image_cache_lock = asyncio.Lock()

    @property
    def assets_host(self) -> str:
        return self.state.assets_host

    @property
    def next_retry_at(self) -> float | None:
        times = [entry.retry_after for entry in self.state.failed_urls.values() if not entry.permanent]
        return min(times) if times else None

    async def load(self) -> None:
        state = await self._load_cache(self.state_path, ResourceState)
        if state is not None:
            self.state = state
        self.manifest = await self._load_cache(self.manifest_path, AssetManifest)
        self.dictionary = await self._load_cache(self.path, Dictionary)
        self.catalog = await self._load_cache(self.catalog_path, Catalog)

    @staticmethod
    def _read_cache(path: Path, model: type[CacheModel]) -> CacheModel | None:
        if not path.exists():
            return None
        return model.model_validate_json(path.read_bytes())

    async def _load_cache(self, path: Path, model: type[CacheModel]) -> CacheModel | None:
        try:
            return await self.disk(self._read_cache, path, model)
        except (OSError, ValidationError):
            logger.warning(f"[WuwaTappoUID] 缓存 {path.name} 无法读取，将在更新资源时重建。")
            return None

    @property
    def core_ready(self) -> bool:
        return self.dictionary is not None and self.manifest is not None and self.catalog is not None

    @property
    def incomplete(self) -> bool:
        return not self.core_ready or self._needs_retry

    async def update(self, force: bool = False, *, compact_log: bool = False) -> str:
        if self._update is not None and not self._update.done():
            running_force = self._update_force
            result = await asyncio.shield(self._update)
            # 强制请求不能被正在进行的普通更新吞掉，等它结束后再完整执行。
            if force and not running_force:
                return await self.update(force=True, compact_log=compact_log)
            return result
        self._update_force = force
        self._update = asyncio.create_task(self._download(force, compact_log=compact_log))
        return await asyncio.shield(self._update)

    async def close(self) -> None:
        if self._update is not None and not self._update.done():
            self._update.cancel()
            await asyncio.gather(self._update, return_exceptions=True)

    @staticmethod
    async def disk(
        operation: Callable[DiskArgs, DiskResult], *args: DiskArgs.args, **kwargs: DiskArgs.kwargs
    ) -> DiskResult:
        worker = asyncio.create_task(asyncio.to_thread(operation, *args, **kwargs))
        try:
            return await asyncio.shield(worker)
        except asyncio.CancelledError:
            try:
                await worker
            finally:
                raise

    @staticmethod
    def prune_files(directory: Path, *, keep: set[str] | None = None, limit: int = 128 * 1024 * 1024) -> None:
        if not directory.exists():
            return
        files = []
        cutoff = time.time() - 7 * 86400
        for path in directory.iterdir():
            if not path.is_file() or re.fullmatch(r"[0-9a-f]{64}\.png", path.name) is None:
                continue
            stat = path.stat()
            if keep is not None:
                if path.name not in keep:
                    path.unlink()
            elif stat.st_mtime < cutoff:
                path.unlink()
            else:
                files.append((stat.st_mtime, stat.st_size, path))
        if keep is None:
            size = sum(entry[1] for entry in files)
            for _, length, path in sorted(files):
                if size <= limit:
                    break
                path.unlink()
                size -= length

    async def prune_generated(self) -> None:
        async with self.image_cache_lock:
            await self.disk(self.prune_files, self.image_dir)

    async def _json_file(self, url: str, path: Path, force: bool) -> Download:
        headers = self.state.headers.get(url, CacheHeaders())
        exists = await self.disk(path.exists) if not force else False
        use_cache = not force and exists and self.state.sources.get(path.name) == url
        response = await self.api.download(
            url,
            etag=headers.etag if use_cache else "",
            last_modified=headers.last_modified if use_cache else "",
        )
        if response.not_modified:
            response.body = await self.disk(path.read_bytes)
        return response

    async def _fetch_validated_json(
        self, url: str, path: Path, force: bool, model: type[CacheModel]
    ) -> tuple[Download, CacheModel]:
        response = await self._json_file(url, path, force)
        try:
            parsed = parse(model, JSON.validate_json(response.body))
        except (DataError, ValidationError, OSError):
            if not response.not_modified:
                raise
            # 本地缓存损坏但远端返回 304 时，清理缓存头和坏文件后强制重拉一次，避免永久死锁。
            self.state.headers.pop(url, None)
            self.state.sources.pop(path.name, None)
            await self.disk(path.unlink, True)
            response = await self._json_file(url, path, True)
            parsed = parse(model, JSON.validate_json(response.body))
        return response, parsed

    async def _commit_json(self, url: str, path: Path, response: Download) -> None:
        if not response.not_modified:
            await self.disk(self._write_file, path, response.body)
        self.state.headers[url] = CacheHeaders(etag=response.etag, last_modified=response.last_modified)
        self.state.sources[path.name] = url

    async def _download(self, force: bool, *, compact_log: bool = False) -> str:
        self._needs_retry = True
        problems = []
        messages = []
        meta_changed = False
        updated = skipped = failed = deferred = cooldown = permanent_failed = 0
        host = self.assets_host
        try:
            activity = parse(Activity, await self.api.request("/api/common/activity-config", "GET"))
            host = activity.assets_host.rstrip("/") or DEFAULT_HOST
        except (MaintenanceError, OperationStopped):
            raise
        except WuwaError as error:
            problems.append(f"活动配置未更新：{error} 继续使用已有资源站。")
        try:
            config_url = host + "/app/json-host/dict_host.json"
            config_path = self.root / "dict_host.json"
            response, config = await self._fetch_validated_json(config_url, config_path, force, DictHost)
            if "zh" not in config.url:
                raise DataError("字典地址配置缺少中文地址。")
            await self._commit_json(config_url, config_path, response)
            url = config.url["zh"]
            response, fresh = await self._fetch_validated_json(
                url, self.path, force or self.dictionary is None, Dictionary
            )
            if not fresh.character:
                raise DataError("远端中文角色字典为空。")
            await self._commit_json(url, self.path, response)
            self.dictionary = fresh
            meta_changed = meta_changed or not response.not_modified
            messages.append("中文名称未变化。" if response.not_modified else "中文名称资源已更新。")
        except (MaintenanceError, OperationStopped):
            raise
        except (WuwaError, OSError, ValidationError) as error:
            problems.append(self._error("中文名称更新", error))
        try:
            config_url = host + "/app/json-host/appearance_asset_host.json"
            response, config = await self._fetch_validated_json(config_url, self.manifest_host_path, force, AssetHost)
            await self._commit_json(config_url, self.manifest_host_path, response)
            url = config.url
            response, fresh_manifest = await self._fetch_validated_json(
                url, self.manifest_path, force or self.manifest is None, AssetManifest
            )
            if not fresh_manifest.images():
                raise DataError("远端物品图清单为空。")
            await self._commit_json(url, self.manifest_path, response)
            self.manifest = fresh_manifest
            self.state.assets_host = host
            meta_changed = meta_changed or not response.not_modified
            messages.append(
                f"物品图清单{'未变化' if response.not_modified else '已更新'}（{len(fresh_manifest.images())} 项）。"
            )
        except (MaintenanceError, OperationStopped):
            raise
        except (WuwaError, OSError, ValidationError) as error:
            problems.append(self._error("物品图清单更新", error))
        if self.manifest is not None:
            try:
                atlas_groups = {
                    "character_skin": (self.manifest.character_skin_atlas, self.manifest.character_skin),
                    "accessory": (self.manifest.accessory_atlas, self.manifest.accessory),
                    "emote": (self.manifest.emote_atlas, self.manifest.emote),
                }
                items = []
                for entry in await self.api.atlas(fresh=True):
                    kind = entry.asset_type.removesuffix("_atlas")
                    if kind not in atlas_groups:
                        raise DataError("图鉴包含未识别的品类，保留原图鉴目录。")
                    mapping, images = atlas_groups[kind]
                    atlas_id = str(entry.asset_id)
                    # 同一批配件的图鉴与图片清单曾分批切换 ID，优先采用清单中的原始映射。
                    if kind == "accessory" and atlas_id not in mapping:
                        atlas_id = {
                            ("1583", "accessory_1108.png"): "3222",
                            ("1584", "accessory_1109.png"): "3225",
                        }.get((atlas_id, entry.asset_name or ""), atlas_id)
                    mapped = mapping.get(atlas_id)
                    if mapped is None or mapped.height_light_id is None:
                        raise DataError("图鉴条目缺少实际物品 ID 映射，保留原图鉴目录。")
                    asset_id = mapped.height_light_id
                    if str(asset_id) not in images:
                        raise DataError("图鉴物品未出现在图片清单中，保留原图鉴目录。")
                    items.append(entry.model_copy(update={"asset_id": asset_id, "asset_type": kind}))
                if not items:
                    raise DataError("远端图鉴为空，保留原图鉴目录。")
                catalog = Catalog(items=items)
                if self.catalog is None or self.catalog.items != catalog.items:
                    meta_changed = True
                await self.disk(self._write_file, self.catalog_path, catalog.model_dump_json().encode())
                self.catalog = catalog
                messages.append(f"图鉴目录已同步（{len(items)} 项）。")
            except (MaintenanceError, OperationStopped):
                raise
            except (WuwaError, OSError) as error:
                problems.append(self._error("图鉴目录更新", error))
            updated, skipped, failed, deferred, repaired, cooldown, permanent_failed = await self._sync_images(force)
            detail = (
                f"物品图：下载 {updated}（损坏修复 {repaired}），跳过 {skipped}，失败 {failed}，待补齐 {deferred}"
                + (f"，冷却待重试 {cooldown}" if cooldown else "")
                + (f"，永久失效 {permanent_failed}" if permanent_failed else "")
                + "。"
            )
            messages.append(detail)
            if failed or deferred:
                problems.append("部分图片下载失败，后续普通更新会继续补齐。")
        if not problems:
            active_urls = set(self.state.sources.values())
            self.state.headers = {url: headers for url, headers in self.state.headers.items() if url in active_urls}
        try:
            await self.disk(self._write_file, self.state_path, self.state.model_dump_json().encode())
        except OSError:
            problems.append("资源索引写入失败，下次更新将重新核对。")
        if not problems and self.manifest is not None:
            urls = (
                *self.manifest.images().values(),
                *self.manifest.body_images().values(),
                *self.manifest.head_images().values(),
                *self.manifest.sleep_head_images().values(),
            )
            keep = {self._raw_path(self._image_url(relative)).name for relative in urls}
            async with self.raw_cache_lock:
                await self.disk(self.prune_files, self.raw_dir, keep=keep)
        self._needs_retry = bool(problems)
        self.revision += 1
        mode = "强制资源更新" if force else "资源增量更新"
        if (
            compact_log
            and not force
            and not problems
            and not meta_changed
            and updated == 0
            and failed == 0
            and deferred == 0
            and cooldown == 0
            and permanent_failed == 0
        ):
            count = len(self.catalog.items) if self.catalog is not None else 0
            return f"资源增量检查完成：名称与图鉴目录无变化（{count} 项），本地图片跳过 {skipped} 张。"
        separator = " " if compact_log else "\n"
        return mode + ("未全部完成。" if problems else "完成。") + separator + separator.join(messages + problems)

    @staticmethod
    def _error(action: str, error: Exception) -> str:
        if isinstance(error, WuwaError):
            reason = str(error)
        elif isinstance(error, OSError):
            reason = "缓存文件无法读写"
        else:
            reason = "资源不是有效 JSON"
        return f"{action}失败：{reason}。保留已有缓存。"

    def _image_url(self, relative: str) -> str:
        # 清单部分新条目的 body1/head2 会带测试域绝对地址；统一归一化到当前资源站域名。
        value = relative.strip()
        if value.startswith(("http://", "https://")):
            parsed = urlsplit(value)
            path = parsed.path.lstrip("/")
            value = f"{path}?{parsed.query}" if parsed.query else path
        return f"{self.assets_host.rstrip('/')}/{value.lstrip('/')}"

    def _raw_path(self, url: str) -> Path:
        # 清单 URL 带版本参数；地址或版本变化就对应新文件，未变化的图片直接复用。
        return self.raw_dir / f"{hashlib.sha256(url.encode()).hexdigest()}.png"

    async def _sync_images(self, force: bool) -> tuple[int, int, int, int, int, int, int]:
        assert self.manifest is not None
        images = (
            *self.manifest.images().values(),
            *self.manifest.body_images().values(),
            *self.manifest.head_images().values(),
            *self.manifest.sleep_head_images().values(),
        )
        urls = sorted({self._image_url(relative) for relative in images})
        url_set = set(urls)
        if force:
            self.state.failed_urls.clear()
        else:
            self.state.failed_urls = {url: entry for url, entry in self.state.failed_urls.items() if url in url_set}
        semaphore = asyncio.Semaphore(4)
        consecutive_failures = 0

        async def sync(url: str) -> str:
            nonlocal consecutive_failures
            async with semaphore:
                path = self._raw_path(url)
                try:
                    damaged = False
                    if not force:
                        status = await self.disk(self._check_local_image, path)
                        if status == "ok":
                            self.state.failed_urls.pop(url, None)
                            return "skipped"
                        damaged = status == "damaged"
                    if not force and url in self.state.failed_urls:
                        entry = self.state.failed_urls[url]
                        if entry.permanent:
                            return "permanent_failed"
                        if entry.retry_after > time.time():
                            return "cooldown"
                    # 资源站连续临时故障达到上限后再中止本轮剩余下载；单张失效或拒绝不阻塞其他素材。
                    if consecutive_failures >= retry_limit():
                        return "deferred"
                    raw = await self.api.fetch_bytes(url)
                    await self.disk(self._verify_image, raw)
                    async with self.raw_cache_lock:
                        await self.disk(self._write_file, path, raw)
                    self.state.failed_urls.pop(url, None)
                    consecutive_failures = 0
                    return "repaired" if damaged else "updated"
                except DataError as error:
                    if error.permanent:
                        self.state.failed_urls[url] = FailedAsset(reason=str(error), permanent=True)
                        logger.warning(f"[WuwaTappoUID] {self._error('物品图永久失效已跳过', error)}")
                        return "permanent_failed"
                    self.state.failed_urls[url] = FailedAsset(
                        reason=str(error), retry_after=time.time() + TEMP_FAILURE_COOLDOWN, permanent=False
                    )
                    logger.warning(f"[WuwaTappoUID] {self._error('物品图临时异常已进入冷却', error)}")
                    return "cooldown"
                except OperationStopped:
                    raise
                except (WuwaError, OSError, ValueError) as error:
                    self.state.failed_urls[url] = FailedAsset(
                        reason=str(error), retry_after=time.time() + TEMP_FAILURE_COOLDOWN, permanent=False
                    )
                    consecutive_failures += 1
                    if consecutive_failures == 1:
                        logger.warning(f"[WuwaTappoUID] {self._error('物品图下载', error)}")
                    elif consecutive_failures == retry_limit():
                        logger.warning("[WuwaTappoUID] 资源站连续失败达到上限，本轮剩余图片等待后续补齐。")
                    return "failed"

        tasks = [asyncio.create_task(sync(url)) for url in urls]
        try:
            results = await asyncio.gather(*tasks)
        except BaseException:
            for task in tasks:
                if not task.done():
                    task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            raise
        return (
            results.count("updated") + results.count("repaired"),
            results.count("skipped"),
            results.count("failed"),
            results.count("deferred"),
            results.count("repaired"),
            results.count("cooldown"),
            results.count("permanent_failed"),
        )

    @staticmethod
    def _check_local_image(path: Path) -> str:
        """线程内原子检查本地图片：missing / damaged / ok。"""
        try:
            raw = path.read_bytes()
        except FileNotFoundError:
            return "missing"
        if not raw:
            return "damaged"
        try:
            Resources._verify_image(raw)
        except DataError:
            return "damaged"
        return "ok"

    @staticmethod
    def _verify_image(raw: bytes) -> None:
        from io import BytesIO

        try:
            with Image.open(BytesIO(raw)) as image:
                image.verify()
        except (OSError, ValueError, SyntaxError, Image.DecompressionBombError):
            raise DataError("远端物品图无法解析。") from None

    @staticmethod
    def _write_file(path: Path, data: bytes) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        temp = path.with_name(f".{path.name}.{uuid4().hex[:8]}.tmp")
        try:
            temp.write_bytes(data)
            temp.replace(path)
        except BaseException:
            temp.unlink(missing_ok=True)
            raise

    def _character_entry(self, character: DesktopCharacter) -> AssetEntry:
        manifest = self.manifest
        if manifest is None:
            raise DataError(command_hint("桌宠头像资源清单尚未加载，请发送 wt更新资源 后重试。"))
        key = str(character.id)
        if key not in manifest.character_skin and key in manifest.character_skin_atlas:
            key = str(manifest.character_skin_atlas[key].height_light_id)
        entry = manifest.character_skin.get(key)
        if entry is None and self.catalog is not None and character.name:
            name = character.name.removesuffix(".png")
            item = next(
                (
                    item
                    for item in self.catalog.items
                    if item.asset_type == "character_skin"
                    and item.asset_name is not None
                    and item.asset_name.removesuffix(".png") == name
                ),
                None,
            )
            if item is not None:
                entry = manifest.character_skin.get(str(item.asset_id))
        if entry is None:
            raise DataError(command_hint("当前桌宠角色未出现在资源清单中，请发送 wt更新资源 后重试。"))
        return entry

    async def character_head(self, character: DesktopCharacter, *, sleeping: bool = False) -> bytes:
        async with self.raw_cache_lock:
            return await self._character_head(character, sleeping=sleeping)

    @staticmethod
    def _read_optional(path: Path) -> bytes | None:
        try:
            return path.read_bytes()
        except FileNotFoundError:
            return None

    async def _read_verified_relative(self, relative: str) -> bytes | None:
        path = self._raw_path(self._image_url(relative))
        raw = await self.disk(self._read_optional, path)
        if raw is None:
            return None
        try:
            await self.disk(self._verify_image, raw)
        except DataError:
            await self.disk(path.unlink, True)
            logger.warning("[WuwaTappoUID] 本地桌宠素材缓存损坏，资源更新时重新下载。")
            return None
        return raw

    async def _character_head(self, character: DesktopCharacter, *, sleeping: bool = False) -> bytes:
        """只读本地头像；休眠优先使用闭眼 head2，缺失时依次回退 head1 与主图。"""
        entry = self._character_entry(character)
        images: list[str] = []
        if sleeping and entry.head2 is not None:
            images.append(entry.head2.url)
        if entry.head1 is not None:
            images.append(entry.head1.url)
        images.append(entry.url)
        for relative in images:
            raw = await self._read_verified_relative(relative)
            if raw is not None:
                return raw
        raise DataError(command_hint("本地角色图片尚未缓存，请发送 wt更新资源 补齐。"))

    def _resolve_asset_entry(self, asset: DesktopAsset, kind: str) -> tuple[str, AssetEntry] | None:
        manifest = self.manifest
        if manifest is None:
            return None
        groups = {
            "character_skin": (manifest.character_skin, manifest.character_skin_atlas),
            "accessory": (manifest.accessory, manifest.accessory_atlas),
            "emote": (manifest.emote, manifest.emote_atlas),
        }
        primary, atlas = groups[kind]
        key = str(asset.id)
        if key not in primary and key in atlas and atlas[key].height_light_id is not None:
            key = str(atlas[key].height_light_id)
        entry = primary.get(key)
        if entry is not None:
            return key, entry
        if self.catalog is not None and asset.name:
            target = asset.name.removesuffix(".png")
            catalog_kind = "character" if kind == "character_skin" else kind
            matched = next(
                (
                    item
                    for item in self.catalog.items
                    if item.asset_type in (kind, catalog_kind)
                    and item.asset_name is not None
                    and item.asset_name.removesuffix(".png") == target
                ),
                None,
            )
            if matched is not None:
                resolved_key = str(matched.asset_id)
                resolved_entry = primary.get(resolved_key)
                if resolved_entry is not None:
                    return resolved_key, resolved_entry
        return None

    async def character_layers(
        self, character: DesktopCharacter, *, sleeping: bool = False
    ) -> tuple[bytes | None, bytes | None, tuple[float, float]]:
        """只读本地桌宠角色分层：(头部/主图, 身体前爪, 配件偏移)；未更新 body1 时自动回退完整主图。"""
        async with self.raw_cache_lock:
            resolved = self._resolve_asset_entry(character, "character_skin")
            if resolved is None:
                offset = (float(character.x or 0.0), float(character.y or 0.0))
                return None, None, offset
            _, entry = resolved
            offset = (entry.offset_x, entry.offset_y)
            body = await self._read_verified_relative(entry.body1.url) if entry.body1 is not None else None
            if sleeping and entry.head2 is not None:
                head2 = await self._read_verified_relative(entry.head2.url)
                if head2 is not None:
                    return head2, body, offset
            if body is not None and entry.head1 is not None:
                head1 = await self._read_verified_relative(entry.head1.url)
                if head1 is not None:
                    return head1, body, offset
            full = await self._read_verified_relative(entry.url)
            if full is not None:
                return full, None, offset
            if entry.head1 is not None:
                head1 = await self._read_verified_relative(entry.head1.url)
                if head1 is not None:
                    return head1, None, offset
            return None, None, offset

    async def desktop_asset_image(self, asset: DesktopAsset, kind: str) -> bytes | None:
        """只读本地配件或表情原图，缺失时返回 None。"""
        async with self.raw_cache_lock:
            resolved = self._resolve_asset_entry(asset, kind)
            if resolved is None:
                return None
            _, entry = resolved
            return await self._read_verified_relative(entry.url)

    async def item_image(self, asset_id: str | int, rarity: str) -> bytes | None:
        """只读本地原图，推送过程不等待网络下载。"""
        try:
            async with self.raw_cache_lock:
                if self.manifest is None:
                    return None
                relative = self.manifest.lookup(str(asset_id))
                if not relative:
                    return None
                path = self._raw_path(self._image_url(relative))
                raw = await self.disk(self._read_optional, path)
                if not raw:
                    return None
            # 内容参与缓存键，强制覆盖同一个 URL 后也会重新绘制通知图。
            config = RenderConfig.capture()
            key = hashlib.sha256(raw + rarity.encode() + b"footer-v1" + config.bot_name.encode()).hexdigest()
            cached = self.image_dir / f"{key}.png"
            async with self.image_cache_lock:
                tile = await self.disk(self._read_optional, cached)
                if tile:
                    try:
                        await self.disk(self._verify_image, tile)
                    except DataError:
                        await self.disk(cached.unlink, True)
                    else:
                        await self.disk(cached.touch)
                        return tile
                tile = await render_in_thread(render_tile, raw, rarity, config=config)
                await self.disk(self._write_file, cached, tile)
                return tile
        except (OSError, ValueError, SyntaxError, Image.DecompressionBombError):
            logger.warning("[WuwaTappoUID] 本地物品图无法读取或绘制，本条只发文字；可强制更新资源修复。")
            return None

    def name(self, raw: str | None, asset_id: str | int) -> str:
        if not raw:
            return f"资源 ID {asset_id}"
        dictionary = self.dictionary
        if dictionary is None:
            return raw
        filename = raw.strip()
        base = re.sub(r"\.png$", "", filename, flags=re.I)
        categories = (dictionary.character, dictionary.series, dictionary.accessory, dictionary.emote)
        for category in categories:
            # 史诗服饰和阿布表情的字典键保留 .png，不能只查询去后缀的名称。
            for key in (filename, base, base + ".png"):
                if key in category:
                    return category[key]
        role = re.fullmatch(r"role_(\d+)_(\d+)", base, re.I)
        emote = re.fullmatch(r"emote_(\d+)_([a-z0-9]+)", base, re.I)
        accessory = re.fullmatch(r"accessory_(\d+)", base, re.I)
        if role or emote:
            match = role or emote
            assert match is not None
            names = dictionary.series if role else dictionary.emote
            # 只命中一部分时保留原名，避免不同资源被展示为同一个名字。
            if match[1] not in dictionary.character or match[2] not in names:
                return raw
            return " · ".join((dictionary.character[match[1]], names[match[2]]))
        if accessory:
            return dictionary.accessory.get(accessory[1], raw)
        return raw
