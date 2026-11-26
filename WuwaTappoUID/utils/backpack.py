"""背包与图鉴组合筛选参数；对齐官方分类、稀有度、系列、角色与收藏维度。"""

import re
from dataclasses import dataclass

from .command_text import command_hint
from .role_names import match_series_id, normalize
from .schema import WuwaError

KINDS = {"角色": "character", "配件": "accessory", "表情": "emote"}
RARITIES = {"普通": "common", "珍稀": "uncommon", "稀有": "rare", "史诗": "epic"}
RARITY_ALIASES = {
    **RARITIES,
    "common": "common",
    "uncommon": "uncommon",
    "rare": "rare",
    "epic": "epic",
}
BAG_USAGE = (
    "用法：wt背包 [角色/配件/表情] [普通/珍稀/稀有/史诗] "
    "[经典/团团/ARE/CHUBBY/像素/Miratsu/服饰] [角色名] [重复] [收藏]，条件可组合。"
)
ATLAS_USAGE = (
    "用法：wt图鉴 [角色/配件/表情] [普通/珍稀/稀有/史诗] "
    "[经典/团团/ARE/CHUBBY/像素/Miratsu/服饰] [角色名] [未收集]，条件可组合。"
)


@dataclass
class BagFilter:
    kind: str | None = None
    rarity: str | None = None
    series: str = ""
    roles: tuple[str, ...] = ()
    duplicates: bool = False
    favorites: bool = False
    unowned: bool = False
    explicit_roles: frozenset[str] = frozenset()

    @property
    def role(self) -> str:
        return "、".join(self.roles)

    @classmethod
    def parse(cls, argument: str, *, atlas: bool = False) -> "BagFilter":
        usage = ATLAS_USAGE if atlas else BAG_USAGE
        result = cls()
        roles: list[str] = []
        explicit_roles: set[str] = set()
        # 折叠中点符两侧空格，兼容“创作者合作系列 · ARE”等带空格系列名。
        compact = re.sub(r"\s*([·・•])\s*", r"\1", argument)
        for word in compact.split():
            norm = normalize(word)
            if word in KINDS:
                if result.kind is not None:
                    raise WuwaError(command_hint(usage))
                result.kind = KINDS[word]
            elif norm in RARITY_ALIASES:
                if result.rarity is not None:
                    raise WuwaError(command_hint(usage))
                result.rarity = RARITY_ALIASES[norm]
            elif norm.startswith("系列="):
                value = norm.removeprefix("系列=").strip()
                if not value or result.series:
                    raise WuwaError(command_hint(usage))
                result.series = value
            elif norm.startswith("角色="):
                value = norm.removeprefix("角色=").strip()
                parts = [part.strip() for part in re.split(r"[、,，]+", value) if part.strip()]
                if not parts:
                    raise WuwaError(command_hint(usage))
                for part in parts:
                    if part not in roles:
                        roles.append(part)
                    explicit_roles.add(part)
            elif word == "重复":
                if atlas:
                    raise WuwaError(command_hint("图鉴不支持按重复筛选，请发送 wt背包 重复。"))
                if result.duplicates:
                    raise WuwaError(command_hint(usage))
                result.duplicates = True
            elif word in ("收藏", "已收藏"):
                if atlas:
                    raise WuwaError(command_hint("图鉴不支持按收藏筛选，请发送 wt背包 收藏。"))
                if result.favorites:
                    raise WuwaError(command_hint(usage))
                result.favorites = True
            elif word in ("未收集", "未拥有", "缺"):
                if not atlas:
                    raise WuwaError(command_hint("背包仅展示已拥有物品；查看缺失条目请发送 wt图鉴 未收集。"))
                if result.unowned:
                    raise WuwaError(command_hint(usage))
                result.unowned = True
            elif match_series_id(word) is not None:
                if result.series:
                    raise WuwaError(command_hint(usage))
                result.series = word
            else:
                parts = [part.strip() for part in re.split(r"[、,，]+", word) if part.strip()]
                if not parts:
                    raise WuwaError(command_hint(usage))
                for part in parts:
                    if part not in roles:
                        roles.append(part)
        result.roles = tuple(roles)
        result.explicit_roles = frozenset(explicit_roles)
        return result

    def format_description(self, *, series_label: str | None = None, role_label: str | None = None) -> str:
        parts = [name for name, value in KINDS.items() if value == self.kind]
        parts += [name for name, value in RARITIES.items() if value == self.rarity]
        series_text = (f"系列={self.series}" if self.series else "") if series_label is None else series_label
        if series_text:
            parts.append(series_text)
        role_text = self.role if role_label is None else role_label
        if role_text:
            parts.append(f"角色={role_text}")
        if self.duplicates:
            parts.append("重复")
        if self.favorites:
            parts.append("收藏")
        if self.unowned:
            parts.append("未收集")
        return " / ".join(parts)

    @property
    def description(self) -> str:
        return self.format_description()
