"""账号、点击和宝箱任务图片；只绘制调用方提供的数据快照。"""

import io
import math
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from functools import cache

from PIL import Image, ImageDraw, ImageFilter

from .command_text import command_hint
from .render_common import (
    ACCENT,
    BG,
    BROWN,
    SCALE,
    SOFT,
    Color,
    Header,
    asset,
    background,
    draw_text,
    ellipsize,
    header,
    rounded_mask,
    runs,
    s,
    shadow,
    width_of,
)
from .render_common import (
    footer as draw_footer,
)
from .schema import CHEST_COOLDOWN, UserInfo

GREEN = (107, 142, 106)
PALE_GREEN = (231, 239, 216)
AMBER = (206, 126, 56)
PALE_AMBER = (249, 228, 200)
SAGE_TINT = (238, 244, 226)
SAGE_BORDER = (204, 221, 188)
LINE = (235, 214, 185)
CREAM = (255, 250, 239)
WARM_BORDER = (238, 217, 189)
SPINE_FILL = (238, 212, 184)
SPINE_BORDER = (228, 194, 159)
CARD_FILL = (255, 245, 226)
CARD_BORDER = (244, 225, 200)
ARC_TRACK_RIM = (230, 207, 178)
ARC_TRACK_BG = (245, 232, 210)
ARC_READY_START = (251, 212, 122)
ARC_READY_END = (238, 158, 68)
ARC_READY_GLOW = (254, 206, 122)
ARC_COOL_START = (242, 192, 130)
ARC_COOL_END = (218, 136, 78)
CLICK_ARC_START = (246, 178, 134)
CLICK_ARC_END = (214, 116, 78)
CLICK_ARC_GLOW = (248, 184, 140)
ARC_SLEEP_FILL = (176, 172, 168)
ARC_SLEEP_TRACK = (226, 222, 216)
CHINA = timezone(timedelta(hours=8))
PAUSE_LABELS = {
    "manual": "手动暂停",
    "auth": "登录态失效",
    "device": "设备休眠",
    "conflict": "连接冲突",
    "clicks": "点击不足",
    "failure": "连续失败",
    "route": "通知路由失效",
}
RGB = tuple[int, int, int]


@dataclass
class TaskSnapshot:
    status: str
    pause_reason: str
    started_at: float
    expires_at: float
    paused_at: float | None
    successes: int
    subscription_text: str

    def remaining(self, now: float) -> float:
        return self.expires_at - (self.paused_at if self.paused_at is not None else now)

    def state(self, now: float) -> str:
        if self.status not in ("active", "paused"):
            return "未开启"
        if self.remaining(now) <= 0:
            return "已到期"
        return "运行中" if self.status == "active" else "已暂停"

    def label(self, now: float) -> str:
        state = self.state(now)
        if state == "已暂停" and self.pause_reason:
            reason = PAUSE_LABELS[self.pause_reason] if self.pause_reason in PAUSE_LABELS else self.pause_reason
            return f"{state} · {reason}"
        return state


@dataclass
class PetShowcase:
    head: bytes | None = None
    body: bytes | None = None
    accessory: bytes | None = None
    accessory_offset: tuple[float, float] = (0.0, 0.0)
    character_name: str = ""
    accessory_name: str = ""
    emotes: list[tuple[bytes | None, str]] = field(default_factory=list)


def duration(seconds: float, *, seconds_in_hours: bool = False) -> str:
    hours, rest = divmod(max(0, math.ceil(seconds)), 3600)
    minutes, sec = divmod(rest, 60)
    if hours:
        return f"{hours}小时{minutes:02d}分" + (f"{sec:02d}秒" if seconds_in_hours else "")
    return f"{minutes}分{sec:02d}秒" if minutes else f"{sec}秒"


def stamp(value: float, *, clock: bool = False) -> str:
    return datetime.fromtimestamp(value, CHINA).strftime("%H:%M:%S" if clock else "%m-%d %H:%M")


def text(
    draw: ImageDraw.ImageDraw,
    x: float,
    y: float,
    value: str,
    size: int = 18,
    color: Color = BROWN,
    *,
    line: float | None = None,
    align: str = "left",
    weight: int = 520,
    rounded: bool = True,
    limit: float | None = None,
) -> float:
    if limit is not None:
        while size > 11 and width_of(runs(value, size, rounded=rounded, weight=weight)) > s(limit):
            size -= 1
    return draw_text(
        draw,
        x,
        y,
        line if line is not None else size * 1.45,
        value,
        size,
        color,
        align=align,
        rounded=rounded,
        weight=weight,
    )


def panel(canvas: Image.Image, x: float, y: float, width: float, height: float, fill: Color = CREAM) -> None:
    mask = rounded_mask((s(width), s(height)), s(22))
    shadow(canvas, mask, (s(x), s(y + 2)), (156, 104, 69, 14), 5)
    border = Image.new("RGBA", mask.size, LINE + (255,))
    border.putalpha(mask)
    canvas.alpha_composite(border, (s(x), s(y)))
    inner = rounded_mask((s(width - 2), s(height - 2)), s(21))
    layer = Image.new("RGBA", inner.size, fill)
    layer.putalpha(inner)
    canvas.alpha_composite(layer, (s(x + 1), s(y + 1)))


def pill(canvas: Image.Image, draw: ImageDraw.ImageDraw, x: float, y: float, value: str, active: bool = True) -> float:
    width = width_of(runs(value, 14)) / SCALE + 26
    draw.rounded_rectangle((s(x), s(y), s(x + width), s(y + 29)), s(14.5), fill=PALE_GREEN if active else LINE)
    text(draw, x + width / 2, y + 3, value, 14, GREEN if active else BROWN, line=23, align="center")
    return x + width


def rule(draw: ImageDraw.ImageDraw, x1: float, y1: float, x2: float, y2: float) -> None:
    draw.line((s(x1), s(y1), s(x2), s(y2)), fill=LINE, width=s(1))


def base(info: Header, title: str, height: float) -> tuple[Image.Image, ImageDraw.ImageDraw]:
    canvas = Image.new("RGBA", (s(900), s(height)), BG + (255,))
    background(canvas)
    draw = ImageDraw.Draw(canvas)
    header(canvas, draw, info, title=title)
    return canvas, draw


def footer(draw: ImageDraw.ImageDraw, y: float) -> None:
    rule(draw, 36, y - 10, 864, y - 10)
    draw_footer(draw, y)


def finish(canvas: Image.Image) -> bytes:
    output = io.BytesIO()
    canvas.convert("RGB").save(output, "JPEG", quality=90, optimize=True)
    return output.getvalue()


def stats(canvas: Image.Image, draw: ImageDraw.ImageDraw, y: float, info: UserInfo) -> None:
    panel(canvas, 36, y, 828, 126)
    text(draw, 64, y + 14, "剩余可用点击", 15, SOFT)
    text(draw, 62, y + 40, f"{info.remaining:,}", 44, ACCENT, line=61, limit=272)
    rule(draw, 364, y + 25, 364, y + 101)
    for x, label, value in ((398, "累计点击", info.total_click_count), (644, "已消耗点击", info.total_click_consume)):
        text(draw, x, y + 19, label, 15, SOFT)
        text(draw, x, y + 54, f"{value:,}", 29, BROWN, line=40, limit=194)


def _grayscale_rgba(image: Image.Image) -> Image.Image:
    alpha = image.getchannel("A")
    gray = image.convert("L").convert("RGBA")
    gray.putalpha(alpha)
    return gray


def _scale_alpha(image: Image.Image, opacity: float) -> Image.Image:
    out = image.copy()
    out.putalpha(out.getchannel("A").point(lambda v: round(v * opacity)))
    return out


def _lerp_color(c1: RGB, c2: RGB, t: float) -> RGB:
    return (
        round(c1[0] + (c2[0] - c1[0]) * t),
        round(c1[1] + (c2[1] - c1[1]) * t),
        round(c1[2] + (c2[2] - c1[2]) * t),
    )


def _drop_shadow_rgba(image: Image.Image, dy: float, color: RGB, alpha: int, blur: float) -> tuple[Image.Image, int]:
    pad = max(4, math.ceil(blur * 2.5 + abs(dy)))
    canvas = Image.new("RGBA", (image.width + pad * 2, image.height + pad * 2), (0, 0, 0, 0))
    mask = Image.new("L", canvas.size, 0)
    mask.paste(image.getchannel("A"), (pad, pad + round(dy)))
    if blur > 0:
        mask = mask.filter(ImageFilter.GaussianBlur(blur))
    mask = mask.point(lambda v: v * alpha // 255)
    tint = Image.new("RGBA", canvas.size, color + (0,))
    tint.putalpha(mask)
    canvas.alpha_composite(tint)
    canvas.alpha_composite(image, (pad, pad))
    return canvas, pad


def _asymmetric_rounded_mask(size: tuple[int, int], radii: tuple[int, int, int, int]) -> Image.Image:
    w, h = size
    tl, tr, br, bl = (r * 2 for r in radii)
    hi_w, hi_h = w * 2, h * 2
    mask = Image.new("L", (hi_w, hi_h), 255)
    draw = ImageDraw.Draw(mask)
    if tl > 0:
        draw.rectangle((0, 0, tl, tl), fill=0)
        draw.pieslice((0, 0, tl * 2, tl * 2), 180, 270, fill=255)
    if tr > 0:
        draw.rectangle((hi_w - tr, 0, hi_w, tr), fill=0)
        draw.pieslice((hi_w - tr * 2, 0, hi_w, tr * 2), 270, 360, fill=255)
    if br > 0:
        draw.rectangle((hi_w - br, hi_h - br, hi_w, hi_h), fill=0)
        draw.pieslice((hi_w - br * 2, hi_h - br * 2, hi_w, hi_h), 0, 90, fill=255)
    if bl > 0:
        draw.rectangle((0, hi_h - bl, bl, hi_h), fill=0)
        draw.pieslice((0, hi_h - bl * 2, bl * 2, hi_h), 90, 180, fill=255)
    return mask.resize((w, h), Image.LANCZOS)


def _soft_strip(
    canvas: Image.Image,
    x: float,
    y: float,
    w: float,
    h: float,
    *,
    fill: RGB = CREAM,
    border: RGB = WARM_BORDER,
    radius: float = 18,
) -> None:
    mask = rounded_mask((s(w), s(h)), s(radius))
    edge = Image.new("RGBA", mask.size, border + (255,))
    edge.putalpha(mask)
    canvas.alpha_composite(edge, (s(x), s(y)))
    inner_mask = rounded_mask((s(w - 2), s(h - 2)), s(max(1.0, radius - 1)))
    inner = Image.new("RGBA", inner_mask.size, fill + (242,))
    inner.putalpha(inner_mask)
    canvas.alpha_composite(inner, (s(x + 1), s(y + 1)))


def _draw_scrapbook_shell(
    canvas: Image.Image, x: float, y: float, w: float, h: float
) -> tuple[float, float, float, float]:
    """手账双层底卡：左书脊圆角 + 菱格暗纹 + 左下波纹 + 顶栏斜纹 + 右下角暗印。"""
    radii = (s(18), s(44), s(44), s(44))
    outer_mask = _asymmetric_rounded_mask((s(w), s(h)), radii)
    shadow(canvas, outer_mask, (s(x), s(y + 5)), (156, 104, 69, 34), 11)
    outer = Image.new("RGBA", outer_mask.size, SPINE_BORDER + (255,))
    outer.putalpha(outer_mask)
    canvas.alpha_composite(outer, (s(x), s(y)))

    inner_radii = tuple(max(0, r - s(2)) for r in radii)
    spine_mask = _asymmetric_rounded_mask(
        (s(w - 4), s(h - 4)), (inner_radii[0], inner_radii[1], inner_radii[2], inner_radii[3])
    )
    spine = Image.new("RGBA", spine_mask.size, SPINE_FILL + (255,))
    spine.putalpha(spine_mask)
    canvas.alpha_composite(spine, (s(x + 2), s(y + 2)))

    ix, iy, iw, ih = x + 8, y, w - 8, h
    card_mask = _asymmetric_rounded_mask((s(iw), s(ih)), radii)
    border = Image.new("RGBA", card_mask.size, CARD_BORDER + (255,))
    border.putalpha(card_mask)
    canvas.alpha_composite(border, (s(ix), s(iy)))

    cm_in = _asymmetric_rounded_mask(
        (s(iw - 4), s(ih - 4)), (inner_radii[0], inner_radii[1], inner_radii[2], inner_radii[3])
    )
    card = Image.new("RGBA", cm_in.size, CARD_FILL + (255,))

    tile = _scale_alpha(asset("card_diamond.webp").resize((s(64), s(64)), Image.LANCZOS), 0.72)
    for ty in range(0, card.height, tile.height):
        for tx in range(0, card.width, tile.width):
            card.alpha_composite(tile, (tx, ty))

    wave = asset("card_wave.webp")
    ww, wh = s(360), round(s(360) * wave.height / wave.width)
    card.alpha_composite(_scale_alpha(wave.resize((ww, wh), Image.LANCZOS), 0.34), (0, card.height - wh))

    ribbon = asset("card_ribbon.webp")
    rh = s(36)
    rw = round(rh * ribbon.width / ribbon.height)
    rib_tile = _scale_alpha(ribbon.resize((rw, rh), Image.LANCZOS), 0.92)
    for tx in range(0, card.width, rw):
        card.alpha_composite(rib_tile, (tx, 0))

    corner = _scale_alpha(asset("card_corner.webp").resize((s(110), s(110)), Image.LANCZOS), 0.55)
    card.alpha_composite(corner, (card.width - s(112), card.height - s(112)))

    card.putalpha(cm_in)
    canvas.alpha_composite(card, (s(ix + 2), s(iy + 2)))
    return ix + 2, iy + 2, iw - 4, ih - 4


def _draw_arc_gradient(
    image: Image.Image,
    cx: float,
    cy: float,
    radius: float,
    deg_start: float,
    deg_end: float,
    thickness: float,
    color_start: RGB,
    color_end: RGB,
    steps: int = 200,
) -> None:
    draw = ImageDraw.Draw(image)
    cap = thickness / 2.0
    for i in range(steps + 1):
        t = i / max(1, steps)
        angle = math.radians(deg_start + (deg_end - deg_start) * t)
        px = cx + radius * math.cos(angle)
        py = cy + radius * math.sin(angle)
        col = _lerp_color(color_start, color_end, t) + (255,)
        draw.ellipse((px - cap, py - cap, px + cap, py + cap), fill=col)


@cache
def _render_chibi_paw_thumb(diameter: float, sleeping: bool) -> tuple[Image.Image, int]:
    """圆润肉球小手手滑块（4 倍超采样，按尺寸与休眠态缓存）。"""
    ss = 4
    d_1x = round(diameter * SCALE)
    d = d_1x * ss
    paw = Image.new("RGBA", (d, d), (0, 0, 0, 0))
    pd = ImageDraw.Draw(paw)
    pad, top_pad, bot_pad = round(d * 0.03), round(d * 0.06), round(d * 0.04)
    box = (pad, top_pad, d - 1 - pad, d - 1 - bot_pad)

    outline_w = max(2, round(d * 0.085))
    pd.ellipse(box, fill=(58, 46, 44, 255))

    in_box = (box[0] + outline_w, box[1] + outline_w, box[2] - outline_w, box[3] - outline_w)
    inner_mask = Image.new("L", (d, d), 0)
    ImageDraw.Draw(inner_mask).ellipse(in_box, fill=255)

    fill_layer = Image.new("RGBA", (d, d), (254, 239, 238, 255))
    blush = Image.new("RGBA", (d, d), (0, 0, 0, 0))
    cx, cy, rx, ry = d * 0.54, d * 0.88, d * 0.44, d * 0.27
    ImageDraw.Draw(blush).ellipse((cx - rx, cy - ry, cx + rx, cy + ry), fill=(236, 186, 182, 240))
    blush = blush.rotate(-14, resample=Image.BICUBIC, center=(d * 0.50, d * 0.52))
    fill_layer.alpha_composite(blush)
    ImageDraw.Draw(fill_layer).ellipse((d * 0.24, d * 0.20, d * 0.46, d * 0.34), fill=(255, 252, 250, 175))
    fill_layer.putalpha(inner_mask)
    paw.alpha_composite(fill_layer)

    out = paw.resize((d_1x, d_1x), Image.LANCZOS)
    if sleeping:
        out = _grayscale_rgba(out)
    return _drop_shadow_rgba(out, 1.8 * SCALE, (118, 78, 52), 58, 2.2 * SCALE)


@cache
def _render_chest_thumb(diameter: float, ready: bool, sleeping: bool) -> tuple[Image.Image, int]:
    """4 倍超采样绝对居中的官方迷你宝箱圆徽滑块（按状态缓存）。"""
    ss = 4
    d_1x = round(diameter * SCALE)
    d = d_1x * ss
    coin = Image.new("RGBA", (d, d), (0, 0, 0, 0))
    cd = ImageDraw.Draw(coin)

    if sleeping:
        c_border, c_fill = (172, 168, 164, 255), (238, 236, 232, 255)
    elif ready:
        c_border, c_fill = (240, 168, 72, 255), (255, 224, 148, 255)
    else:
        c_border, c_fill = (218, 184, 148, 255), (255, 250, 240, 255)

    cd.ellipse((0, 0, d - 1, d - 1), fill=c_border)
    inset = round(2.2 * SCALE * ss)
    cd.ellipse((inset, inset, d - 1 - inset, d - 1 - inset), fill=c_fill)

    body = asset("pet_chest_body.webp")
    lid = asset("pet_chest_lid.webp")
    combined = Image.new("RGBA", body.size, (0, 0, 0, 0))
    combined.alpha_composite(body)
    combined.alpha_composite(lid)
    bbox = combined.getbbox()
    if bbox is not None:
        combined = combined.crop(bbox)

    target_w = round(d * 0.58)
    target_h = round(target_w * combined.height / combined.width)
    icon = combined.resize((target_w, target_h), Image.LANCZOS)
    if sleeping:
        icon = _scale_alpha(_grayscale_rgba(icon), 0.78)
    elif not ready:
        icon = _scale_alpha(icon, 0.82)
    coin.alpha_composite(icon, (round((d - target_w) / 2.0), round((d - target_h) / 2.0)))
    return _drop_shadow_rgba(coin.resize((d_1x, d_1x), Image.LANCZOS), 1.8 * SCALE, (124, 82, 52), 58, 2.2 * SCALE)


@cache
def _orbital_track_layer(arc_r: float, sleeping: bool) -> tuple[Image.Image, int, int, int, int]:
    """预渲染并缓存三条同心空轨道与阴影底图（2 倍超采样 + 1x 模糊，避免每次重复重绘）。"""
    ss = 2
    span = arc_r + 30
    half_w = math.ceil(span)
    half_h = math.ceil(arc_r * math.sin(math.radians(52.0)) + 30)
    out_w = max(1, round(half_w * 2 * SCALE))
    out_h = max(1, round(half_h * 2 * SCALE))
    pw, ph = out_w * ss, out_h * ss
    lcx_1x, lcy_1x = out_w / 2.0, out_h / 2.0
    lcx, lcy = lcx_1x * ss, lcy_1x * ss
    lr_1x = arc_r * SCALE
    lr = lr_1x * ss
    rim_1x = 15.5 * SCALE
    rim_thick = rim_1x * ss
    thickness = 11.5 * SCALE * ss

    base_1x = Image.new("RGBA", (out_w, out_h), (0, 0, 0, 0))
    # 1x 软阴影（相比 4x 模糊快 16 倍且边缘一致柔和）
    sh_mask = Image.new("L", (out_w, out_h), 0)
    sd = ImageDraw.Draw(sh_mask)
    r_sh = rim_1x / 2.0
    for deg_a, deg_b, cnt in ((130.0, 230.0, 72), (-50.0, -8.0, 44), (8.0, 50.0, 44)):
        for i in range(cnt):
            t = i / (cnt - 1)
            angle = math.radians(deg_a + (deg_b - deg_a) * t)
            px = lcx_1x + lr_1x * math.cos(angle)
            py = lcy_1x + lr_1x * math.sin(angle) + 2.0 * SCALE
            sd.ellipse((px - r_sh, py - r_sh, px + r_sh, py + r_sh), fill=255)
    sh_mask = sh_mask.filter(ImageFilter.GaussianBlur(2.4 * SCALE)).point(lambda v: v * 34 // 255)
    sh_layer = Image.new("RGBA", (out_w, out_h), (138, 92, 62, 0))
    sh_layer.putalpha(sh_mask)
    base_1x.alpha_composite(sh_layer)

    # 2x 超采样平滑轨道底槽
    patch = Image.new("RGBA", (pw, ph), (0, 0, 0, 0))
    rim_col = (212, 208, 202) if sleeping else ARC_TRACK_RIM
    bg_col = ARC_SLEEP_TRACK if sleeping else ARC_TRACK_BG
    for deg_a, deg_b, steps in ((130.0, 230.0, 100), (-50.0, -8.0, 64), (8.0, 50.0, 64)):
        _draw_arc_gradient(patch, lcx, lcy, lr, deg_a, deg_b, rim_thick, rim_col, rim_col, steps=steps)
        _draw_arc_gradient(patch, lcx, lcy, lr, deg_a, deg_b, thickness, bg_col, bg_col, steps=steps)
    base_1x.alpha_composite(patch.resize((out_w, out_h), Image.LANCZOS))
    return base_1x, out_w, out_h, half_w, half_h


def _format_click_pct(remaining: int, total: int, ratio: float) -> str:
    if total <= 0:
        return "0%"
    if remaining >= total:
        return "100%"
    if ratio >= 0.99:
        return f"{min(99.9, ratio * 100):.1f}%"
    if 0 < ratio < 0.01:
        return "<1%"
    return f"{round(ratio * 100)}%"


def _draw_orbital_gauges(
    canvas: Image.Image,
    draw: ImageDraw.ImageDraw,
    stage_cx: float,
    stage_cy: float,
    arc_r: float,
    info: UserInfo,
    now: float,
    sleeping: bool,
) -> None:
    """左点击余额弧（小手手滑块）+ 右双宝箱充能弧（居中宝箱滑块），复用缓存底轨 + 2x 超采样填充。"""
    track_base, out_w, out_h, _, _ = _orbital_track_layer(arc_r, sleeping)
    ox_phys = s(stage_cx) - out_w // 2
    oy_phys = s(stage_cy) - out_h // 2
    canvas.alpha_composite(track_base, (ox_phys, oy_phys))

    ss = 2
    pw, ph = out_w * ss, out_h * ss
    lcx_1x, lcy_1x = out_w / 2.0, out_h / 2.0
    lcx, lcy = lcx_1x * ss, lcy_1x * ss
    lr_1x = arc_r * SCALE
    lr = lr_1x * ss
    thick_1x = 11.5 * SCALE
    thickness = thick_1x * ss

    def composite_glow(deg_a: float, deg_b: float, color: RGB, alpha: int, radius_scale: float) -> None:
        gm = Image.new("L", (out_w, out_h), 0)
        gd = ImageDraw.Draw(gm)
        gr = (thick_1x * radius_scale) / 2.0
        for i in range(60):
            t = i / 59
            angle = math.radians(deg_a + (deg_b - deg_a) * t)
            px = lcx_1x + lr_1x * math.cos(angle)
            py = lcy_1x + lr_1x * math.sin(angle)
            gd.ellipse((px - gr, py - gr, px + gr, py + gr), fill=255)
        gm = gm.filter(ImageFilter.GaussianBlur(3.5 * SCALE)).point(lambda v: v * alpha // 255)
        gl = Image.new("RGBA", (out_w, out_h), color + (0,))
        gl.putalpha(gm)
        canvas.alpha_composite(gl, (ox_phys, oy_phys))

    patch = Image.new("RGBA", (pw, ph), (0, 0, 0, 0))

    # 左侧：点击余额弧（+130° 自下而上到 +230°）
    l_deg_bot, l_deg_top = 130.0, 230.0
    total_clicks = max(0, info.total_click_count)
    rem_clicks = max(0, info.remaining)
    click_ratio = min(1.0, rem_clicks / total_clicks) if total_clicks > 0 else 0.0
    paw_deg = l_deg_bot + (l_deg_top - l_deg_bot) * click_ratio

    if click_ratio > 0:
        if sleeping:
            cc0, cc1 = ARC_SLEEP_FILL, (156, 152, 148)
        else:
            cc0, cc1 = CLICK_ARC_START, CLICK_ARC_END
            if click_ratio >= 0.85:
                composite_glow(l_deg_bot, paw_deg, CLICK_ARC_GLOW, 85, 1.12)
        _draw_arc_gradient(
            patch, lcx, lcy, lr, l_deg_bot, paw_deg, thickness * 0.94, cc0, cc1, steps=max(24, round(100 * click_ratio))
        )

    # 右侧：上弧右箱（-50°..-8°）、下弧左箱（+8°..+50°）
    chest_specs = (
        ("右箱", info.cooldown("right"), -50.0, -8.0),
        ("左箱", info.cooldown("left"), 8.0, 50.0),
    )
    chest_thumbs: list[tuple[str, float, float, bool, float, float, float]] = []
    for side_label, avail_at, deg_a, deg_b in chest_specs:
        rem = max(0.0, avail_at - now)
        ready = rem <= 0.0
        progress = 1.0 if ready else min(0.99, max(0.0, 1.0 - rem / CHEST_COOLDOWN))
        f_end = deg_b - (deg_b - deg_a) * progress

        if progress > 0:
            if sleeping:
                c0, c1 = ARC_SLEEP_FILL, (156, 152, 148)
            elif ready:
                c0, c1 = ARC_READY_START, ARC_READY_END
                composite_glow(deg_b, f_end, ARC_READY_GLOW, 108, 1.15)
            else:
                c0, c1 = ARC_COOL_START, ARC_COOL_END
            _draw_arc_gradient(
                patch, lcx, lcy, lr, deg_b, f_end, thickness * 0.94, c0, c1, steps=max(16, round(68 * progress))
            )
        chest_thumbs.append((side_label, avail_at, rem, ready, deg_a, deg_b, f_end))

    canvas.alpha_composite(patch.resize((out_w, out_h), Image.LANCZOS), (ox_phys, oy_phys))

    # 骑在进度条顶端的滑块徽章
    paw_rad = math.radians(paw_deg)
    paw_img, paw_pad = _render_chibi_paw_thumb(26.0, sleeping)
    paw_d = paw_img.width - paw_pad * 2
    canvas.alpha_composite(
        paw_img,
        (
            s(stage_cx + arc_r * math.cos(paw_rad)) - paw_d // 2 - paw_pad,
            s(stage_cy + arc_r * math.sin(paw_rad)) - paw_d // 2 - paw_pad,
        ),
    )

    for _, _, _, ready, _, _, thumb_deg in chest_thumbs:
        rad = math.radians(thumb_deg)
        coin_img, coin_pad = _render_chest_thumb(26.0, ready, sleeping)
        coin_d = coin_img.width - coin_pad * 2
        canvas.alpha_composite(
            coin_img,
            (
                s(stage_cx + arc_r * math.cos(rad)) - coin_d // 2 - coin_pad,
                s(stage_cy + arc_r * math.sin(rad)) - coin_d // 2 - coin_pad,
            ),
        )

    # 左侧点击文字
    lx_edge = stage_cx - (arc_r + 22.0)
    text(draw, lx_edge, stage_cy - 31, "可用点击", 11, SOFT, line=15, align="right")
    text(
        draw,
        lx_edge,
        stage_cy - 14,
        f"{rem_clicks:,}",
        18,
        (142, 138, 134) if sleeping else ACCENT,
        line=23,
        align="right",
        limit=96,
    )
    text(draw, lx_edge, stage_cy + 11, f"总 {total_clicks:,}", 11, SOFT, line=15, align="right", limit=96)
    text(
        draw,
        lx_edge,
        stage_cy + 27,
        f"剩余 {_format_click_pct(rem_clicks, total_clicks, click_ratio)}",
        10,
        SOFT,
        line=14,
        align="right",
    )

    # 右侧宝箱文字
    for side_label, avail_at, rem, ready, deg_a, deg_b, _ in chest_thumbs:
        ang_m = math.radians((deg_a + deg_b) / 2.0)
        tx = stage_cx + arc_r * math.cos(ang_m) + 22.0
        ny = stage_cy + (arc_r + 4.0) * math.sin(ang_m)
        if ready:
            text(draw, tx, ny - 17, side_label, 11, SOFT, line=15)
            text(draw, tx, ny - 2, "可开启", 15, (148, 144, 140) if sleeping else GREEN, line=20)
        else:
            sec = max(0, math.ceil(rem))
            mins, secs = divmod(sec, 60)
            hrs, mins = divmod(mins, 60)
            cd_str = f"{hrs}:{mins:02d}:{secs:02d}" if hrs else f"{mins:02d}:{secs:02d}"
            text(draw, tx, ny - 20, side_label, 11, SOFT, line=15)
            text(draw, tx, ny - 5, cd_str, 16, (148, 144, 140) if sleeping else BROWN, line=20)
            text(draw, tx, ny + 14, stamp(avail_at, clock=True) + "可开", 10, SOFT, line=13)


def _draw_status_pill(
    canvas: Image.Image,
    draw: ImageDraw.ImageDraw,
    right_x: float,
    top_y: float,
    label: str,
    dot_color: RGB,
    fill_color: RGB,
    text_color: RGB,
) -> float:
    """右上角设备状态胶囊：4 倍超采样圆点与中文实际字形上下边界精确居中。"""
    h = 26.0
    font_size = 13
    tw = width_of(runs(label, font_size)) / SCALE
    pad_l, dot_d, gap, pad_r = 11.0, 7.0, 6.5, 12.0
    w = pad_l + dot_d + gap + tw + pad_r
    x0 = right_x - w

    ss = 4
    pw, ph = round(w * SCALE * ss), round(h * SCALE * ss)
    pill_im = Image.new("RGBA", (pw, ph), (0, 0, 0, 0))
    pd = ImageDraw.Draw(pill_im)
    pd.rounded_rectangle((0, 0, pw - 1, ph - 1), radius=ph / 2.0, fill=fill_color + (255,))
    dcx, dcy, dr = (pad_l + dot_d / 2.0) * SCALE * ss, ph / 2.0, (dot_d / 2.0) * SCALE * ss
    pd.ellipse((dcx - dr, dcy - dr, dcx + dr, dcy + dr), fill=dot_color + (255,))
    canvas.alpha_composite(pill_im.resize((round(w * SCALE), round(h * SCALE)), Image.LANCZOS), (s(x0), s(top_y)))

    parts = runs(label, font_size)
    min_top, max_bot = 0.0, 0.0
    for font, chunk in parts:
        bb = draw.textbbox((0, 0), chunk, font=font, anchor="ls")
        min_top = min(min_top, bb[1])
        max_bot = max(max_bot, bb[3])
    base_y = s(top_y) + round(h * SCALE) / 2.0 - (min_top + max_bot) / 2.0
    cur_x = float(s(x0 + pad_l + dot_d + gap))
    for font, chunk in parts:
        draw.text((cur_x, base_y), chunk, font=font, fill=text_color, anchor="ls")
        cur_x += font.getlength(chunk)
    return x0


def _session_pill_palette(session_label: str, sleeping: bool) -> tuple[RGB, RGB, RGB]:
    if sleeping or session_label in ("设备休眠", "可用，无法续期", "待验证", "待确认设备", "登录已失效"):
        return AMBER, PALE_AMBER, AMBER
    if session_label == "外部登录":
        return SOFT, (245, 232, 212), BROWN
    return GREEN, PALE_GREEN, GREEN


@cache
def _emote_orb_assets(
    diameter: float,
) -> tuple[Image.Image, Image.Image, Image.Image, Image.Image, Image.Image, int]:
    """预渲染并缓存表情珍珠圆珠的底壳、阴影、内裁切蒙版、零蒙版与高光层。"""
    d_px = s(diameter)
    ss = 2
    orb = Image.new("RGBA", (d_px * ss, d_px * ss), (0, 0, 0, 0))
    od = ImageDraw.Draw(orb)
    od.ellipse((0, 0, d_px * ss - 1, d_px * ss - 1), fill=(238, 216, 188, 255))
    bdr = max(2, round(2.2 * SCALE * ss))
    od.ellipse((bdr, bdr, d_px * ss - 1 - bdr, d_px * ss - 1 - bdr), fill=(255, 251, 243, 255))
    orb_base = orb.resize((d_px, d_px), Image.LANCZOS)
    orb_base.alpha_composite(asset("emote_dot_before.webp").resize((d_px, d_px), Image.LANCZOS))

    clip_m = Image.new("L", (d_px * ss, d_px * ss), 0)
    ImageDraw.Draw(clip_m).ellipse((bdr, bdr, d_px * ss - 1 - bdr, d_px * ss - 1 - bdr), fill=255)
    clip_1x = clip_m.resize((d_px, d_px), Image.LANCZOS)
    after = _scale_alpha(asset("emote_dot_after.webp").resize((d_px, d_px), Image.LANCZOS), 0.85)
    empty = Image.new("L", (d_px, d_px), 0)

    # 阴影仅由固定圆轮廓决定，预先缓存免去每颗表情珠重复高斯模糊。
    blur = 4.2 * SCALE
    dy = 3.0 * SCALE
    pad = max(4, math.ceil(blur * 2.5 + abs(dy)))
    sh_size = (d_px + pad * 2, d_px + pad * 2)
    sh_mask = Image.new("L", sh_size, 0)
    sh_mask.paste(orb_base.getchannel("A"), (pad, pad + round(dy)))
    sh_mask = sh_mask.filter(ImageFilter.GaussianBlur(blur)).point(lambda v: v * 46 // 255)
    sh_canvas = Image.new("RGBA", sh_size, (142, 96, 66, 0))
    sh_canvas.putalpha(sh_mask)
    return orb_base, clip_1x, empty, after, sh_canvas, pad


def _draw_emote_orb(
    canvas: Image.Image,
    draw: ImageDraw.ImageDraw,
    cx: float,
    cy: float,
    diameter: float,
    emote_bytes: bytes | None,
    label: str,
) -> None:
    orb_base, clip_1x, empty, after, sh_layer, op = _emote_orb_assets(diameter)
    d_px = orb_base.width
    orb_1x = orb_base.copy()

    drawn = False
    if emote_bytes is not None:
        try:
            with Image.open(io.BytesIO(emote_bytes)) as opened, opened.convert("RGBA") as em:
                bbox = em.getbbox()
                cropped = em.crop(bbox) if bbox is not None else em
                inner_max = round(d_px * 0.88)
                ratio = min(inner_max / cropped.width, inner_max / cropped.height)
                ew, eh = max(1, round(cropped.width * ratio)), max(1, round(cropped.height * ratio))
                resized = cropped.resize((ew, eh), Image.LANCZOS)
                layer = Image.new("RGBA", (d_px, d_px), (0, 0, 0, 0))
                layer.alpha_composite(resized, ((d_px - ew) // 2, (d_px - eh) // 2 - round(d_px * 0.03)))
                layer.putalpha(Image.composite(layer.getchannel("A"), empty, clip_1x))
                orb_1x.alpha_composite(layer)
                drawn = True
        except (OSError, ValueError, SyntaxError, Image.DecompressionBombError):
            drawn = False

    orb_1x.alpha_composite(after)
    px, py = s(cx) - d_px // 2, s(cy) - d_px // 2
    canvas.alpha_composite(sh_layer, (px - op, py - op))
    canvas.alpha_composite(orb_1x, (px, py))

    if not drawn:
        text(draw, cx, cy - 9, "表情", 13, SOFT, line=18, align="center")

    if label:
        short = label.split("·")[-1].strip() if "·" in label else label.strip()
        if len(short) > 5:
            short = short[:4] + "…"
        fsize = 11 if diameter <= 94 else 12
        pw = max(44.0, width_of(runs(short, fsize)) / SCALE + 18)
        ph = 20.0 if diameter <= 94 else 22.0
        px0, py0 = cx - pw / 2.0, cy + diameter / 2.0 - ph * 0.36
        _soft_strip(canvas, px0, py0, pw, ph, fill=CREAM, border=LINE, radius=ph / 2.0)
        text(draw, cx, py0 + 1.5, short, fsize, BROWN, line=ph - 3, align="center")


def _draw_adaptive_emotes(
    canvas: Image.Image,
    draw: ImageDraw.ImageDraw,
    rx: float,
    top_y: float,
    rw: float,
    avail_h: float,
    emotes: list[tuple[bytes | None, str]],
) -> None:
    """1~5 个快捷表情自适应排版（始终保持全彩）。"""
    items = emotes[:5]
    n = len(items)

    canvas.alpha_composite(asset("title_sparkle.webp").resize((s(12), s(12)), Image.LANCZOS), (s(rx), s(top_y + 4)))
    text(draw, rx + 18, top_y, "当前表情", 14, BROWN, line=20)
    text(draw, rx + rw, top_y + 1, f"{n}/5" if n else "未设置", 13, SOFT, line=18, align="right")

    box_y, box_h = top_y + 24, avail_h - 24
    mid_x, mid_y = rx + rw / 2.0, box_y + box_h / 2.0 - 4

    if n == 0:
        _soft_strip(canvas, rx, box_y + 22, rw, 84, fill=CREAM, border=WARM_BORDER, radius=18)
        text(draw, mid_x, box_y + 52, "暂未设置桌宠快捷表情", 14, SOFT, line=22, align="center")
        return

    if n == 1:
        diam = 132.0
        coords = [(mid_x, mid_y)]
    elif n == 2:
        diam = 122.0
        coords = [(mid_x - 86, mid_y - 10), (mid_x + 86, mid_y + 12)]
    elif n == 3:
        diam = 112.0
        coords = [(rx + rw * 0.175, mid_y - 18), (rx + rw * 0.50, mid_y + 20), (rx + rw * 0.825, mid_y - 12)]
    elif n == 4:
        diam = 96.0
        coords = [
            (rx + rw * 0.13, mid_y - 20),
            (rx + rw * 0.377, mid_y + 20),
            (rx + rw * 0.623, mid_y - 20),
            (rx + rw * 0.87, mid_y + 20),
        ]
    else:
        diam = 90.0
        top_row_y, bot_row_y = box_y + 48, box_y + box_h - 48
        coords = [
            (rx + rw * 0.16, top_row_y),
            (rx + rw * 0.50, top_row_y - 5),
            (rx + rw * 0.84, top_row_y),
            (rx + rw * 0.325, bot_row_y),
            (rx + rw * 0.675, bot_row_y),
        ]

    if n >= 2:
        order = [0, 3, 1, 4, 2] if n == 5 else list(range(n))
        for i in range(len(order) - 1):
            x1, y1 = coords[order[i]]
            x2, y2 = coords[order[i + 1]]
            steps = max(2, int(math.hypot(x2 - x1, y2 - y1) / 12))
            for step in range(1, steps):
                t = step / steps
                px, py = x1 + (x2 - x1) * t, y1 + (y2 - y1) * t
                draw.ellipse((s(px - 1.2), s(py - 1.2), s(px + 1.2), s(py + 1.2)), fill=(232, 206, 174))

    for (ox, oy), (ebytes, elabel) in zip(coords, items, strict=True):
        _draw_emote_orb(canvas, draw, ox, oy, diam, ebytes, elabel)


@cache
def _account_static_backdrop(sleeping: bool) -> tuple[Image.Image, float, float, float, float]:
    """预渲染并缓存账号名片静态底图（格子底纹、手账底卡、左侧光环圆拱底座与点状分割线）。"""
    width, height = 980, 584
    canvas = Image.new("RGBA", (s(width), s(height)), BG + (255,))
    gingham = asset("card_gingham.webp")
    ratio = max(s(width) / gingham.width, s(height) / gingham.height)
    bg_grid = gingham.resize((math.ceil(gingham.width * ratio), math.ceil(gingham.height * ratio)), Image.LANCZOS)
    canvas.alpha_composite(_scale_alpha(bg_grid.crop((0, 0, s(width), s(height))), 0.42), (0, 0))
    background(canvas, width)

    cx, cy, cw, ch = _draw_scrapbook_shell(canvas, 24, 90, 932, 440)
    stage_cx, stage_cy = cx + 266, cy + 216
    if not sleeping:
        rays = asset("rays_epic.webp").resize((s(320), s(320)), Image.LANCZOS)
        canvas.alpha_composite(_scale_alpha(rays, 0.30), (s(stage_cx - 160), s(stage_cy - 160)))
    circle_deco = asset("pet_circle.webp").resize((s(284), s(284)), Image.LANCZOS)
    canvas.alpha_composite(
        _scale_alpha(circle_deco, 0.44 if not sleeping else 0.24), (s(stage_cx - 142), s(stage_cy - 142))
    )

    dome = asset("pet_dome.webp")
    dome_w = 256.0
    dome_r = dome_w / 2.0
    dome_h = round(dome_w * dome.height / dome.width)
    dome_im = dome.resize((s(dome_w), s(dome_h)), Image.LANCZOS)
    dome_im = _scale_alpha(_grayscale_rgba(dome_im), 0.65) if sleeping else _scale_alpha(dome_im, 0.92)
    dome_sh, dp = _drop_shadow_rgba(dome_im, 4 * SCALE, (168, 120, 78), 32, 6 * SCALE)
    canvas.alpha_composite(dome_sh, (s(stage_cx - dome_r) - dp, s(stage_cy - dome_r) - dp))

    if not sleeping:
        confetti = asset("pet_confetti.webp")
        cd_w = 290
        cd_h = round(cd_w * confetti.height / confetti.width)
        canvas.alpha_composite(
            _scale_alpha(confetti.resize((s(cd_w), s(cd_h)), Image.LANCZOS), 0.56),
            (s(stage_cx - cd_w / 2), s(stage_cy - cd_h / 2 - 18)),
        )
        stars = asset("stars_epic.webp")
        st_w = 272
        st_h = round(st_w * stars.height / stars.width)
        canvas.alpha_composite(
            _scale_alpha(stars.resize((s(st_w), s(st_h)), Image.LANCZOS), 0.68),
            (s(stage_cx - st_w / 2), s(stage_cy - st_h / 2 - 12)),
        )

    draw = ImageDraw.Draw(canvas)
    div_x = cx + 506
    for dy in range(int(cy + 54), int(cy + ch - 26), 10):
        draw.ellipse((s(div_x - 1.2), s(dy), s(div_x + 1.2), s(dy + 2.4)), fill=(228, 198, 162))
    return canvas, cx, cy, cw, ch


def render_account(
    profile: Header,
    info: UserInfo,
    cuid: str,
    task: TaskSnapshot | None,
    subscription_text: str,
    pet: PetShowcase,
    session_label: str = "机器人设备",
    recovery_sub: str = "",
    sleeping: bool = False,
) -> bytes:
    now = time.time()
    width, height = 980, 584
    backdrop, cx, cy, cw, ch = _account_static_backdrop(sleeping)
    canvas = backdrop.copy()
    draw = ImageDraw.Draw(canvas)

    # 顶栏：左侧原生 Logo + 居中「账号信息」标题胶囊与渐隐线 + 右侧原样式账号信息
    header(canvas, draw, profile, width, "账号信息", compact=True)

    stage_cx, stage_cy = cx + 266, cy + 216
    dome_r = 128.0

    # 桌宠分层合成：head1/head2 -> body1 -> accessory
    k = 1.44
    pet_size = s(200 * k)
    cat_left = stage_cx - (200 * k) / 2.0 - 3
    cat_top = stage_cy - (200 * k) / 2.0 - 4
    pad_p = s(46)
    drawn_pet = False
    if pet.head is not None:
        try:
            pet_canvas = Image.new("RGBA", (pet_size + pad_p * 2, pet_size + pad_p * 2), (0, 0, 0, 0))
            with Image.open(io.BytesIO(pet.head)) as opened, opened.convert("RGBA") as head_im:
                pet_canvas.alpha_composite(head_im.resize((pet_size, pet_size), Image.LANCZOS), (pad_p, pad_p))
            if pet.body is not None:
                with Image.open(io.BytesIO(pet.body)) as opened, opened.convert("RGBA") as body_im:
                    pet_canvas.alpha_composite(body_im.resize((pet_size, pet_size), Image.LANCZOS), (pad_p, pad_p))
            if pet.accessory is not None:
                try:
                    with Image.open(io.BytesIO(pet.accessory)) as opened, opened.convert("RGBA") as acc_im:
                        ax = round(pet.accessory_offset[0] * k * SCALE)
                        ay = round(pet.accessory_offset[1] * k * SCALE)
                        pet_canvas.alpha_composite(
                            acc_im.resize((pet_size, pet_size), Image.LANCZOS), (pad_p + ax, pad_p + ay)
                        )
                except (OSError, ValueError, SyntaxError, Image.DecompressionBombError):
                    pass
            if sleeping:
                pet_canvas = _grayscale_rgba(pet_canvas)
            canvas.alpha_composite(pet_canvas, (s(cat_left) - pad_p, s(cat_top) - pad_p))
            drawn_pet = True
        except (OSError, ValueError, SyntaxError, Image.DecompressionBombError):
            drawn_pet = False

    if not drawn_pet:
        placeholder = "立绘暂不可用" if info.character is not None else "未设置桌宠"
        text(draw, stage_cx, stage_cy - 12, placeholder, 15, SOFT, line=24, align="center")

    if drawn_pet and sleeping:
        z_raw = asset("pet_sleep_z.webp")
        base_x, base_y = stage_cx - 64, stage_cy - 102
        for dx, dy, sc_z, alpha in ((0, 0, 1.08, 1.0), (15, 15, 0.82, 0.92), (26, 27, 0.60, 0.84)):
            zw = max(1, round(18 * sc_z * k * SCALE))
            zh = max(1, round(zw * z_raw.height / z_raw.width))
            z_sh, zp = _drop_shadow_rgba(
                z_raw.resize((zw, zh), Image.LANCZOS), 1.5 * SCALE, (124, 96, 78), round(140 * alpha), 2.2 * SCALE
            )
            if alpha < 1.0:
                z_sh = _scale_alpha(z_sh, alpha)
            canvas.alpha_composite(z_sh, (s(base_x + dx * k) - zp, s(base_y + dy * k) - zp))

    _draw_orbital_gauges(canvas, draw, stage_cx, stage_cy, dome_r + 17.0, info, now, sleeping)

    # 底部当前装扮铭牌
    outfit_parts = [part for part in (pet.character_name, pet.accessory_name) if part]
    outfit_text = "  ·  ".join(outfit_parts) if outfit_parts else "未穿戴装扮"
    tag_y0 = cy + ch - 52
    tw_out = min(350.0, width_of(runs(outfit_text, 14)) / SCALE + 54)
    tx0 = stage_cx - tw_out / 2.0
    _soft_strip(canvas, tx0, tag_y0, tw_out, 32, fill=(255, 251, 243), border=(238, 214, 182), radius=16)
    crown = asset("pet_crown.webp")
    cw_c, ch_c = s(17), round(s(17) * crown.height / crown.width)
    canvas.alpha_composite(crown.resize((cw_c, ch_c), Image.LANCZOS), (s(tx0 + 13), s(tag_y0 + 7)))
    text(draw, tx0 + 36, tag_y0 + 5, outfit_text, 14, BROWN, line=22, limit=tw_out - 48)

    # 右侧：账号与设备胶囊 -> 自动开箱 -> 自适应快捷表情
    rx = cx + 524
    rw = (cx + cw - 24) - rx
    iy0 = cy + 50

    dot_c, fill_c, text_c = _session_pill_palette(session_label, sleeping)
    pill_x0 = _draw_status_pill(canvas, draw, rx + rw, iy0 + 6, session_label, dot_c, fill_c, text_c)
    text(draw, rx, iy0, info.display_name, 29, BROWN, line=36, rounded=False, weight=700, limit=pill_x0 - rx - 10)

    sub_y = iy0 + 42
    cuid_r = text(draw, rx, sub_y, f"CUID {cuid}", 14, BROWN, line=20)
    if recovery_sub:
        text(
            draw,
            cuid_r + 8,
            sub_y,
            f"·  {recovery_sub}",
            13,
            AMBER if sleeping else SOFT,
            line=20,
            limit=rx + rw - (cuid_r + 8),
        )

    ty = iy0 + 74
    state = task.state(now) if task is not None else "未开启"
    active = state == "运行中"
    _soft_strip(
        canvas,
        rx,
        ty,
        rw,
        84,
        fill=SAGE_TINT if active else CREAM,
        border=SAGE_BORDER if active else WARM_BORDER,
        radius=18,
    )
    text(draw, rx + 18, ty + 13, "自动开箱", 15, BROWN, line=22)
    label = task.label(now) if task is not None else state
    pill_right = pill(canvas, draw, rx + 94, ty + 10, label, active)
    text(
        draw,
        rx + rw - 16,
        ty + 15,
        ellipsize(subscription_text, 13, rx + rw - pill_right - 24),
        13,
        SOFT,
        align="right",
    )
    if task is not None and state in ("运行中", "已暂停"):
        text(
            draw,
            rx + 18,
            ty + 50,
            f"剩余 {duration(task.remaining(now))} · 成功 {task.successes}个",
            14,
            BROWN,
            line=22,
            limit=214,
        )
        deadline = "恢复后计算到期" if task.paused_at is not None else stamp(task.expires_at) + " 到期"
        text(draw, rx + rw - 16, ty + 51, deadline, 13, SOFT, line=20, align="right", limit=136)
    else:
        text(draw, rx + 18, ty + 50, command_hint("发送 wt宝箱 开启新任务"), 14, SOFT, line=22)

    rule(draw, rx, ty + 98, rx + rw, ty + 98)
    emote_top = ty + 108
    _draw_adaptive_emotes(canvas, draw, rx, emote_top, rw, (cy + ch - 16) - emote_top, pet.emotes)

    draw_footer(draw, height - 38, width)
    return finish(canvas)


def render_clicks(
    profile: Header,
    info: UserInfo,
    requested: int | None = None,
    delta: int = 0,
) -> bytes:
    changing = requested is not None
    canvas, draw = base(profile, "点击统计", 542 if changing else 357)
    top = 329 if changing else 144
    if requested is not None:
        panel(canvas, 36, 144, 828, 168, (251, 250, 234))
        text(draw, 63, 162, "本次实际增加" if delta >= 0 else "本次实际变化", 16, SOFT)
        right = text(draw, 60, 193, f"{delta:+,}", 50, GREEN if delta > 0 else BROWN, line=70, limit=580)
        text(draw, right + 15, 223, "次点击", 18, SOFT)
        pill(canvas, draw, 729, 165, "增加成功" if delta == requested else "已回读", delta > 0)
        text(draw, 65, 277, f"请求增加 {requested:,} 次", 15, SOFT)
    stats(canvas, draw, top, info)
    footer(draw, top + 161)
    return finish(canvas)


def render_task(profile: Header, task: TaskSnapshot) -> bytes:
    now = time.time()
    state = task.state(now)
    paused = task.paused_at is not None
    canvas, draw = base(profile, "宝箱任务", 522)
    panel(canvas, 36, 144, 828, 170)
    pill(canvas, draw, 62, 163, task.label(now), state == "运行中")
    text(draw, 836, 167, task.subscription_text, 15, SOFT, align="right", limit=560)
    text(draw, 63, 206, "剩余有效期" + (" · 已冻结" if paused else ""), 15, SOFT)
    text(draw, 60, 234, duration(task.remaining(now)), 40, line=57, limit=456)
    rule(draw, 556, 213, 556, 288)
    text(draw, 604, 205, "本轮成功", 15, SOFT)
    right = text(draw, 602, 233, str(task.successes), 43, ACCENT, line=57, limit=154)
    text(draw, right + 18, 254, "个宝箱", 16, SOFT)
    panel(canvas, 36, 330, 828, 110)
    text(draw, 63, 346, stamp(task.started_at) + " 开始", 15, SOFT)
    text(draw, 837, 346, "恢复后计算到期时间" if paused else stamp(task.expires_at) + " 到期", 15, align="right")
    clock = task.paused_at if task.paused_at is not None else now
    elapsed = max(0, clock - task.started_at)
    total = task.expires_at - task.started_at
    ratio = min(1, max(0, elapsed / total)) if total > 0 else 0
    draw.rounded_rectangle((s(64), s(385), s(836), s(395)), s(5), fill=(241, 227, 205))
    if ratio > 0:
        draw.rounded_rectangle((s(64), s(385), s(64 + 772 * ratio), s(395)), s(5), fill=(234, 164, 107))
    text(draw, 64, 405, "计时已暂停" if paused else f"本轮已持续 {duration(elapsed)}", 13, SOFT)
    text(draw, 836, 405, duration(total).removesuffix("00分") + "任务", 13, SOFT, align="right")
    footer(draw, 470)
    return finish(canvas)
