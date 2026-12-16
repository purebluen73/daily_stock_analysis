"""Classify labels that describe a stock source, role or screen rather than a theme."""

import re
import unicodedata

from core.evening_candidate_params import ROLE_KEYS

INDUSTRY_FALLBACK_SOURCE = "industry_summary_ths"

_NON_THEMES = frozenset({
    "晚间解盘正文", "晚间解盘", "正文提及", "正文观察", "article_mention",
    "情绪股", "情绪标的", "情绪龙", "情绪龙兼容", "妖股", "容量核心", "趋势中军",
    "弹性先锋", "辨识度龙头", "备选补位", "二波", "补涨", "二波/补涨",
    "催化跟踪", "催化驱动", "高位末端回避", "观察/暂不主推", "observe_only", *ROLE_KEYS,
    "昨日打二板以上表现", "昨日首板", "昨日炸板", "昨日触板", "昨日高换手",
    "红利破净股", "长期破净", "破净股", "ST股", "次新股", "证金持股",
    "基金重仓", "大基金持股", "科创板做市商", "科创板做市股", "科创板",
    "历史新高", "近期新高", "百日新高", "趋势", "20cm", "20cm趋势",
})
_LIST_PREFIX = re.compile(r"^\d{1,2}(?:[.、)]\s*|\s+)")
_EARNINGS_SCREEN = re.compile(
    r"20\d{2}年?[\s\-–—]*(?:[一二三四1-4]?季报|半年报|年报|中报)"
    r"(?:预增|预减|预盈|预亏|扭亏|续亏|首亏|略增|略减|增长|下滑)?"
)


def is_pseudo_theme(label: str) -> bool:
    """Match known non-theme labels as a whole, including archived numbering variants.

    False only means the label is not recognized as a screen or role. Callers still
    need a source and (for a stock mapping) evidence of membership.
    """
    if not isinstance(label, str):
        return False
    name = _LIST_PREFIX.sub("", unicodedata.normalize("NFKC", label).strip())
    return name in _NON_THEMES or bool(_EARNINGS_SCREEN.fullmatch(name))
