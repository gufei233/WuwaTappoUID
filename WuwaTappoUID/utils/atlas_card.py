"""按 XWUIDCollection wwtappo 图鉴的小图格样式绘制图鉴与背包。"""

import io
import math
from dataclasses import dataclass

from PIL import Image, ImageDraw, ImageOps

from .atlas_tiles import prepare_tiles
from .render_cache import LocalImage
from .render_common import (
    BG,
    BROWN,
    SOFT,
    Header,
    Progress,
    background,
    composite,
    draw_text,
    ellipsize,
    footer,
    header,
    progress_box,
    s,
)

CELL_W = 94
ROW_H = 122
RARITIES = ("epic", "rare", "uncommon", "common")
RARITY_LABELS = {"epic": "史诗", "rare": "稀有", "uncommon": "珍稀", "common": "普通"}
DOT_COLORS = {
    "epic": (240, 148, 96),
    "rare": (199, 138, 224),
    "uncommon": (127, 159, 224),
    "common": (156, 199, 122),
}


@dataclass
class AtlasItem:
    name: str
    rarity: str
    image: bytes | LocalImage | None
    quantity: int = 0
    collected: bool = False


@dataclass
class AtlasGroup:
    rarity: str
    items: list[AtlasItem]
    owned: int
    total: int


_UNOWNED_BRIGHT_LUT = tuple(min(255, round(value * 1.12)) for value in range(256))
_UNOWNED_ALPHA_LUT = tuple(round(value * 0.38) for value in range(256))


def _dim_tile(color_tile: Image.Image) -> Image.Image:
    """对内存中的彩色小瓦片做查表灰化与降透，免去未拥有状态额外占一份内存缓存。"""
    gray = ImageOps.grayscale(color_tile).point(_UNOWNED_BRIGHT_LUT)
    alpha = color_tile.getchannel("A").point(_UNOWNED_ALPHA_LUT)
    try:
        return Image.merge("RGBA", (gray, gray, gray, alpha))
    finally:
        gray.close()
        alpha.close()


def _star_points(cx: float, cy: float, outer: float, inner: float) -> list[tuple[float, float]]:
    points: list[tuple[float, float]] = []
    for index in range(10):
        angle = -math.pi / 2 + index * math.pi / 5
        radius = outer if index % 2 == 0 else inner
        points.append((cx + math.cos(angle) * radius, cy + math.sin(angle) * radius))
    return points


def draw_tile(
    canvas: Image.Image, draw: ImageDraw.ImageDraw, item: AtlasItem, tile: Image.Image, x: float, y: float
) -> None:
    if item.quantity > 0:
        composite(canvas, tile, (s(x + 4), s(y)))
    else:
        dimmed = _dim_tile(tile)
        try:
            composite(canvas, dimmed, (s(x + 4), s(y)))
        finally:
            dimmed.close()

    head, _, tail = item.name.partition(" · ")
    name_color = BROWN if item.quantity else (201, 183, 164)
    tail_color = SOFT if item.quantity else (214, 199, 182)
    draw_text(draw, x + CELL_W / 2, y + 80, 17, ellipsize(head, 13, 90), 13, name_color, align="center")
    draw_text(draw, x + CELL_W / 2, y + 97, 15, ellipsize(tail, 11, 90), 11, tail_color, align="center")
    if item.collected and item.quantity > 0:
        cx, cy = s(x + 15), s(y + 11)
        r = s(8)
        draw.ellipse((cx - r, cy - r, cx + r, cy + r), fill=(253, 246, 226), outline=(226, 172, 78), width=max(1, s(1)))
        draw.polygon(_star_points(cx, cy, s(5.2), s(2.3)), fill=(232, 158, 56))
    if item.quantity > 1:
        label = str(item.quantity)
        badge_w = max(24, len(label) * 9 + 10)
        left, top = x + CELL_W - 4 - badge_w, y + 56
        draw.rounded_rectangle(
            (s(left), s(top), s(left + badge_w), s(top + 18)),
            radius=s(9),
            fill=(253, 249, 237),
        )
        draw_text(draw, left + badge_w / 2, top, 18, label, 13, (142, 123, 106), align="center")


def render_atlas_card(
    info: Header, title: str, groups: list[AtlasGroup], progress: list[Progress], note: str = ""
) -> bytes:
    """绘制一张按稀有度分组的 JPEG；未拥有项保留位置并灰化。"""
    columns = 12 if sum(len(group.items) for group in groups) > 300 else 9
    width = columns * CELL_W + 72
    progress_top = 136
    cursor = progress_top + 75 + 18 + (32 if note else 0)
    for group in groups:
        cursor += 36 + math.ceil(len(group.items) / columns) * ROW_H + 18
    if not groups:
        cursor += 70
    footer_top = cursor + 8
    height = footer_top + 26 + 24
    canvas = Image.new("RGB", (s(width), s(height)), BG)
    background(canvas, width)
    draw = ImageDraw.Draw(canvas)
    header(canvas, draw, info, width, title=title)
    progress_box(canvas, draw, progress_top, progress, width)
    cursor = progress_top + 75 + 18
    if note:
        draw_text(draw, width / 2, cursor, 20, note, 15, SOFT, align="center")
        cursor += 32
    if not groups:
        draw_text(draw, width / 2, cursor + 16, 28, "尚未收集", 18, SOFT, align="center")
    tiles = prepare_tiles(
        (item.image, group.rarity if group.rarity in RARITIES else "common") for group in groups for item in group.items
    )
    for group in groups:
        rarity = group.rarity if group.rarity in RARITIES else "common"
        dot = DOT_COLORS[rarity]
        draw.ellipse((s(40), s(cursor + 7), s(50), s(cursor + 17)), fill=dot)
        label = RARITY_LABELS.get(group.rarity, group.rarity)
        x = draw_text(draw, 56, cursor, 24, label, 20, BROWN)
        draw_text(draw, x + 10, cursor + 4, 20, f"{group.owned}/{group.total}", 15, SOFT)
        grid_top = cursor + 36
        for index, item in enumerate(group.items):
            row, col = divmod(index, columns)
            draw_tile(canvas, draw, item, tiles[item.image, rarity], 36 + col * CELL_W, grid_top + row * ROW_H)
        cursor = grid_top + math.ceil(len(group.items) / columns) * ROW_H + 18
    footer(draw, footer_top, width)
    output = io.BytesIO()
    # 大画布跳过 JPEG 二次优化扫描。
    canvas.save(output, "JPEG", quality=90)
    canvas.close()
    return output.getvalue()
