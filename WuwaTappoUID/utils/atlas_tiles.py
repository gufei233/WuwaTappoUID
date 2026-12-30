"""图鉴和背包共用的彩色格子。磁盘按原图时间失效，内存沿用绘图缓存预算。"""

import os
import re
import time
from collections.abc import Iterable
from concurrent.futures import ThreadPoolExecutor
from contextlib import suppress
from functools import cache
from pathlib import Path
from uuid import uuid4

from gsuid_core.logger import logger
from PIL import Image, ImageChops

from .command_text import command_text
from .render_cache import LocalImage, images
from .render_common import asset, image_key, prepared_sprite, s

VERSION = "v1"
SIZE = (s(86), s(76))
Tile = tuple[bytes | LocalImage | None, str]


def prune_tiles(directory: Path, keep: set[str]) -> None:
    """每轮资源更新只扫描一次，覆盖同地址原图时由读取端检查时间戳。"""
    cutoff = time.time() - 3600
    pattern = re.compile(r"([0-9a-f]{64})_[a-z]+_\d+x\d+_(v\d+)\.png")
    with suppress(OSError):
        for path in directory.iterdir():
            with suppress(OSError):
                match = pattern.fullmatch(path.name)
                if match and (match[1] not in keep or match[2] != VERSION):
                    path.unlink()
                elif path.name.startswith(".") and path.suffix == ".tmp" and path.stat().st_mtime < cutoff:
                    path.unlink()


@cache
def _background(rarity: str) -> Image.Image:
    return asset(f"tile_{rarity}.webp").resize(SIZE, Image.Resampling.LANCZOS)


@cache
def _mask() -> Image.Image:
    return asset("tile_mask.png").getchannel("A").resize(SIZE, Image.Resampling.LANCZOS)


@cache
def _placeholder(rarity: str) -> Image.Image:
    tile = _background(rarity).copy()
    tile.putalpha(ImageChops.multiply(tile.getchannel("A"), _mask()))
    return tile


def _load(path: Path, modified: int) -> Image.Image | None:
    try:
        if path.stat().st_mtime_ns == modified:
            with Image.open(path) as opened:
                if opened.size == SIZE and opened.mode == "RGBA":
                    return opened.copy()
    except (OSError, ValueError, SyntaxError, Image.DecompressionBombError):
        pass
    return None


def _save(path: Path, modified: int, tile: Image.Image) -> None:
    temp = path.with_name(f".{path.name}.{uuid4().hex[:8]}.tmp")
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        tile.save(temp, format="PNG", compress_level=1)
        # 写入本次读取的原图时间。即使生成期间原图被替换，下次也不会命中旧图。
        os.utime(temp, ns=(modified, modified))
        temp.replace(path)
    except OSError:
        with suppress(OSError):
            temp.unlink(missing_ok=True)


def _build(item: Tile) -> Image.Image | None:
    source, rarity = item
    if source is None:
        return None
    path = None
    modified = 0
    try:
        if isinstance(source, LocalImage) and source.tile_dir is not None:
            path = source.tile_dir / f"{source.path.stem}_{rarity}_{SIZE[0]}x{SIZE[1]}_{VERSION}.png"
            modified = source.path.stat().st_mtime_ns
            baked = _load(path, modified)
            if baked is not None:
                return baked

        tile = _background(rarity).copy()
        with prepared_sprite(source, s(92), s(92), retain=False) as picture:
            tile.alpha_composite(picture, ((tile.width - picture.width) // 2, s(-4) + (s(92) - picture.height) // 2))
    except (OSError, ValueError, SyntaxError, Image.DecompressionBombError):
        return None
    tile.putalpha(ImageChops.multiply(tile.getchannel("A"), _mask()))
    if path is not None:
        _save(path, modified, tile)
    return tile


def prepare_tiles(items: Iterable[Tile]) -> dict[Tile, Image.Image]:
    """工作线程只合成。由绘图线程写缓存，失败的占位图仅在当前页使用。"""
    page = {}
    missing = {}
    for item in dict.fromkeys(items):
        source, rarity = item
        if source is None:
            page[item] = _placeholder(rarity)
            continue
        key = ("tile", image_key(source), SIZE, rarity)
        cached = images.get(key)
        if cached is None:
            missing[item] = key
        else:
            page[item] = cached

    if not missing:
        return page
    _mask()
    for rarity in {rarity for _, rarity in missing}:
        _background(rarity)

    def collect(tiles: Iterable[Image.Image | None]) -> None:
        failed = 0
        for item, tile in zip(missing, tiles, strict=True):
            if tile is None:
                failed += 1
                page[item] = _placeholder(item[1])
            else:
                page[item] = images.put(missing[item], tile)
        if failed:
            logger.warning(
                f"[WuwaTappoUID] {failed} 张物品图读取失败，已使用占位图，请发送 {command_text('更新资源')} 修复。"
            )

    workers = min(4, os.cpu_count() or 1)
    if workers == 1 or len(missing) < 8:
        collect(map(_build, missing))
    else:
        with ThreadPoolExecutor(max_workers=workers) as executor:
            collect(executor.map(_build, missing))
    return page
