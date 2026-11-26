"""开箱推送订阅参数与状态文案。"""

import json
import re
import unicodedata
from dataclasses import dataclass

from .command_text import command_hint
from .schema import WuwaError

DEFAULT_THRESHOLD = 10
MIN_THRESHOLD = 1
MAX_THRESHOLD = 50
MAX_SUBSCRIBE_ROLES = 20
UNSUBSCRIBED_MAX_BATCH = 100
USAGE = "用法：wt订阅 [1~50] [角色名...]，参数顺序不限；不带参数默认全部角色每满10次推送。"
_NUMBER_PREFIX = re.compile(r"^([+-]?[0-9]+)([^\d\s+-].*)$")
_NUMBER_SUFFIX = re.compile(r"^([^\d\s+-].*?)([+-]?[0-9]+)$")


def _expand_words(argument: str) -> list[str]:
    words: list[str] = []
    normalized = unicodedata.normalize("NFKC", argument)
    for chunk in normalized.split():
        sub_tokens = [part.strip() for part in re.split(r"[、,，]+", chunk) if part.strip()]
        if not sub_tokens:
            words.append(chunk)
            continue
        for raw in sub_tokens:
            if raw.startswith("角色="):
                words.append(raw)
                continue
            prefix_match = _NUMBER_PREFIX.fullmatch(raw)
            if prefix_match is not None:
                words.append(prefix_match[1])
                raw = prefix_match[2]
            suffix_match = _NUMBER_SUFFIX.fullmatch(raw)
            if suffix_match is not None:
                words.extend((suffix_match[1], suffix_match[2]))
                continue
            words.append(raw)
    return words


@dataclass(frozen=True)
class SubscriptionOptions:
    threshold: int = DEFAULT_THRESHOLD
    roles: tuple[str, ...] = ()

    @classmethod
    def parse(cls, argument: str) -> "SubscriptionOptions":
        threshold: int | None = None
        roles: list[str] = []
        for word in _expand_words(argument):
            if re.fullmatch(r"[+-]?[0-9]+", word):
                if threshold is not None:
                    raise WuwaError(command_hint(USAGE))
                if len(word.lstrip("+-")) > 9:
                    msg = f"订阅推送件数须为 {MIN_THRESHOLD}～{MAX_THRESHOLD} 的整数，例如 wt订阅 5 或 wt订阅 5 今汐。"
                    raise WuwaError(command_hint(msg))
                value = int(word)
                if not (MIN_THRESHOLD <= value <= MAX_THRESHOLD):
                    msg = f"订阅推送件数须为 {MIN_THRESHOLD}～{MAX_THRESHOLD} 的整数，例如 wt订阅 5 或 wt订阅 5 今汐。"
                    raise WuwaError(command_hint(msg))
                threshold = value
                continue
            token = word.removeprefix("角色=").strip()
            if not token:
                raise WuwaError(command_hint(USAGE))
            if token not in roles:
                roles.append(token)
                if len(roles) > MAX_SUBSCRIBE_ROLES:
                    raise WuwaError(f"单次订阅最多指定 {MAX_SUBSCRIBE_ROLES} 名角色。")
        return cls(threshold=DEFAULT_THRESHOLD if threshold is None else threshold, roles=tuple(roles))


def effective_threshold(value: int) -> int:
    return value if MIN_THRESHOLD <= value <= MAX_THRESHOLD else DEFAULT_THRESHOLD


def parse_role_ids(raw: str) -> set[str] | None:
    if not raw:
        return None
    try:
        loaded = json.loads(raw)
    except ValueError:
        return None
    if not isinstance(loaded, list):
        return None
    ids = {
        text
        for item in loaded
        if isinstance(item, (str, int))
        and not isinstance(item, bool)
        and (text := str(item).strip()).isdigit()
        and text != "0"
    }
    return ids or None


def short_role_names(raw: str) -> str:
    names = [name.strip() for name in raw.split("、") if name.strip()]
    if not names:
        return ""
    if len(names) <= 2:
        return "、".join(names)
    return f"{names[0]}、{names[1]}等{len(names)}名"


def subscription_label(subscribed: bool, threshold: int, role_names: str) -> str:
    if not subscribed:
        return "任务结束汇总"
    count = effective_threshold(threshold)
    short = short_role_names(role_names)
    return f"{short} · 每满{count}次推送" if short else f"每满{count}次推送"
