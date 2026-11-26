"""角色与系列名称解析：明确别名直接解析，模糊候选仅作提示。"""

import difflib
import re
import unicodedata

from .command_text import command_hint, command_text
from .schema import WuwaError

# 使用官方共鸣者角色 ID；只在当前目录中确实存在时启用。
ALIASES: dict[str, tuple[str, ...]] = {
    "漂泊者": ("1501", "1502"),
    "男漂": ("1501",),
    "漂泊者男": ("1501",),
    "女漂": ("1502",),
    "漂泊者女": ("1502",),
    "维奶": ("1503",),
    "守岸": ("1505",),
    "相里": ("1305",),
    "卡提": ("1409",),
    "坎特": ("1607",),
}

# 对齐官方 select_series_1001..1007 及其常用简称。
SERIES_ALIASES: dict[str, str] = {
    "经典": "1001",
    "经典系列": "1001",
    "团团": "1002",
    "团团系列": "1002",
    "团团团团转": "1002",
    "团团团团转系列": "1002",
    "are": "1003",
    "are系列": "1003",
    "创作者合作系列·are": "1003",
    "chubby": "1004",
    "chubby系列": "1004",
    "像素": "1005",
    "像素系列": "1005",
    "miratsu": "1006",
    "miratsu系列": "1006",
    "创作者合作系列·miratsu": "1006",
    "服饰": "1007",
    "服饰系列": "1007",
    "时装": "1007",
    "皮肤": "1007",
}


def normalize(name: str) -> str:
    text = unicodedata.normalize("NFKC", name).strip().casefold()
    # 统一中文中点、日文片假名中点（如“陆・赫斯”）与圆点，避免输入法差异导致匹配失败。
    return re.sub(r"\s*[·・•]\s*", "·", text)


def _normalize_series(name: str) -> str:
    return re.sub(r"\s+", "", normalize(name))


def match_series_id(name: str, series_table: dict[str, str] | None = None) -> str | None:
    key = _normalize_series(name)
    if not key:
        return None
    alias = SERIES_ALIASES.get(key)
    if alias is not None and (series_table is None or alias in series_table):
        return alias
    if series_table is None:
        return None
    if key in series_table:
        return key
    for series_id, label in series_table.items():
        norm_label = _normalize_series(label)
        short = norm_label.removesuffix("系列")
        if key in (norm_label, short):
            return str(series_id)
    return None


def resolve_series(name: str, series_table: dict[str, str]) -> tuple[str, str]:
    matched = match_series_id(name, series_table)
    if matched is not None:
        label = series_table.get(matched, name.strip())
        if label and "系列" not in label:
            label = f"{label}系列"
        return matched, label
    options = " / ".join(dict.fromkeys(re.sub(r"\s*[·・•]\s*", "·", label) for label in series_table.values()))
    raise WuwaError(f"未找到系列「{name}」。可选系列：{options}。")


def resolve_roles(
    name: str,
    roles: dict[str, str],
    *,
    command: str = "背包",
    fallback_usage: str = "",
) -> set[str]:
    exact = {str(key) for key, value in roles.items() if value == name}
    if exact:
        return exact
    normalized = normalize(name)
    exact = {str(key) for key, value in roles.items() if normalize(value) == normalized}
    if exact:
        return exact
    alias_ids = {role_id for role_id in ALIASES.get(normalized, ()) if role_id in roles}
    if alias_ids:
        return alias_ids
    cutoff = 0.5 if len(normalized) >= 2 else 0.6
    candidates = difflib.get_close_matches(
        normalized, sorted({normalize(value) for value in roles.values()}), n=3, cutoff=cutoff
    )
    suggestions = [next(value for value in roles.values() if normalize(value) == candidate) for candidate in candidates]
    if suggestions:
        commands = "\n".join(command_text(command, candidate) for candidate in suggestions)
        raise WuwaError(f"未找到角色「{name}」。你可能想输入：\n" + commands)
    if fallback_usage:
        raise WuwaError(f"未识别的筛选条件或角色「{name}」。\n" + command_hint(fallback_usage))
    raise WuwaError(f"未找到角色「{name}」。请使用完整角色名，例如 {command_text(command, '今汐')}。")
