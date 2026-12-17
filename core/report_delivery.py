"""Render stock names and validate Markdown against the frozen report request."""

import re
import string
import unicodedata
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path

from markdown_it import MarkdownIt

from core import report_pit
from core.report_scope import read_report_json, report_codes

_COMMONMARK = MarkdownIt("commonmark")
_WITH_TABLES = MarkdownIt("commonmark").enable("table")
_BLOCK_TYPES = frozenset("""
    heading_open heading_close paragraph_open paragraph_close inline hr fence code_block
    blockquote_open blockquote_close bullet_list_open bullet_list_close ordered_list_open ordered_list_close
    list_item_open list_item_close table_open table_close thead_open thead_close tbody_open tbody_close
    tr_open tr_close th_open th_close td_open td_close
""".split())
_INLINE_TYPES = frozenset("""
    text code_inline softbreak hardbreak em_open em_close strong_open strong_close link_open link_close
""".split())
_UNKNOWN_LINE_BREAKS = re.compile(r"[\x00\x0b\x0c\x1c-\x1e\x85\u2028\u2029]")
_CARD_CODE = re.compile(r"\(\s*([0-9]{6})\s*\)")
_CODE_IN_HEADING = re.compile(r"(?<![0-9])[0-9]{6}(?![0-9])")
_NAME_ESCAPES = str.maketrans({char: f"&#{ord(char)};" for char in string.punctuation})
_CARD_TITLE = re.compile(r".+?\(\s*([0-9]{6})\s*\)(?:\s+【[^【】]+】)?(?:\s+👹 妖股认证 \(6天4板\))?")
_BATCH_TITLE = re.compile(r"📅\s*A股晚间解盘股票分析日报\s*\(\s*([0-9-]+)\s*\)")
_SINGLE_TITLE = re.compile(r"📅\s*.+\(\s*([0-9]{6})\s*\)\s*威科夫深度分析报告")
_BATCH_SUMMARY = re.compile(
    r"⏱\ufe0f?\s*耗时\s*:\s*[0-9]+(?:\.[0-9]+)?\s*s\s*\|\s*分析\s*:\s*([0-9]+)\s*只"
    r"\s*\|\s*成功\s*:\s*([0-9]+)\s*只(?:\s*\|\s*质量审核失败\s*:\s*([0-9]+)\s*只)?"
)
_SECTION_TITLES = {
    "📊 市场复盘", "📊 历史市场快照暂缺", "📊 市场数据获取中...",
    "⚔️ 晚间解盘作战方针", "🎯 次日进攻雷达(条件触发,不等同于无脑追涨)", "📖 威科夫阶段速查表",
}


def report_stock_name(code: str, name: str | None) -> str:
    if isinstance(name, str):
        text = " ".join(unicodedata.normalize("NFKC", name).split())
        if any(identity != code for identity in _CODE_IN_HEADING.findall(text)):
            return "简称不可用"
        text = " ".join(_CARD_CODE.sub(" ", text).split())
        name_without_code = _CODE_IN_HEADING.sub(" ", text).strip()
        if (any(char.isalnum() for char in name_without_code)
                and name_without_code.upper() not in {"N/A", "NA", "NONE", "NULL", "NAN", "<NA>"}
                and not any(unicodedata.category(char).startswith("C") for char in text)):
            return text
    return "简称不可用"


def markdown_stock_name(name: str) -> str:
    return name.translate(_NAME_ESCAPES)


@dataclass(frozen=True, slots=True)
class ReportRequest:
    as_of: datetime
    source: dict | list


def read_report_request(path: Path) -> ReportRequest:
    request = read_report_json(path)
    if not isinstance(request, dict) or request.keys() != {"as_of", "source"}:
        raise ValueError("报告请求格式无效")
    as_of = report_pit.validate_pit(
        request["as_of"], report_pit.PITCutoff(report_pit.market_now()), require_zone=True,
    )
    source = request["source"]
    if as_of is None or not report_codes(source):
        raise ValueError("报告请求缺少有效时钟或股票范围")
    return ReportRequest(as_of, source)


def _inline_text(token, *, first_line=False):
    parts = []
    for child in token.children:
        if child.type in {"softbreak", "hardbreak"}:
            if first_line:
                break
            parts.append(" ")
        elif child.type in {"text", "code_inline"}:
            parts.append(child.content)
    return unicodedata.normalize("NFKC", "".join(parts)).strip()


def _document_outline(markdown, parser):
    environment = {}
    tokens = parser.parse(markdown, environment)
    if (environment or len(tokens) < 6 or tokens[0].type != "heading_open" or tokens[0].tag != "h1"
            or tokens[3].type != "paragraph_open"):
        return None
    headings = []
    for index, token in enumerate(tokens):
        if token.type not in _BLOCK_TYPES or token.level >= parser.options.maxNesting - 1:
            return None
        if token.type == "inline" and any(child.type not in _INLINE_TYPES for child in token.children):
            return None
        if token.type == "fence":
            start, end = token.map
            if end - start != token.content.count("\n") + 2:
                return None
        if token.type == "heading_open":
            text = _inline_text(tokens[index + 1])
            if token.level != 0 or any(unicodedata.category(char) == "Cf" for char in text):
                return None
            headings.append((token.tag, text))
    return _inline_text(tokens[4], first_line=True), headings


def _heading_code(pattern, text):
    heading = pattern.fullmatch(text)
    if heading:
        code = heading[1]
        if (_CARD_CODE.findall(text) == [code] and set(_CODE_IN_HEADING.findall(text)) == {code}
                and not _CODE_IN_HEADING.search(text[heading.end(1):])):
            return code
    return None


def validated_card_count(content: bytes, day: date, codes: tuple[str, ...], *, single: bool) -> int | None:
    """Require the same report outline in CommonMark and Markdown with tables."""
    if not codes or report_codes(list(codes)) != codes:
        return None
    try:
        markdown = content.decode("utf-8-sig")
        if _UNKNOWN_LINE_BREAKS.search(markdown):
            return None
        # A final newline makes fence content countable even when EOF supplies its terminator.
        if not markdown.endswith(("\n", "\r")):
            markdown += "\n"
        outline = _document_outline(markdown, _WITH_TABLES)
        if outline is None or outline != _document_outline(markdown, _COMMONMARK):
            return None
        details, headings = outline
        title = headings[0][1]
        cards = []
        for level, text in headings[1:]:
            if level == "h2":
                code = _heading_code(_CARD_TITLE, text)
                if code is None:
                    return None
                cards.append(code)
            elif not (level == "h3" and not cards and not _CODE_IN_HEADING.search(text)
                      and (text in _SECTION_TITLES or text.startswith("📊 指数获取失败:"))):
                return None

        if single:
            if (cards == list(codes) and len(cards) == 1 and _heading_code(_SINGLE_TITLE, title) == cards[0]
                    and re.fullmatch(rf"日期\s*:\s*{day.isoformat()}", details)):
                return 1
            return None

        heading = _BATCH_TITLE.fullmatch(title)
        summary = _BATCH_SUMMARY.fullmatch(details)
        if heading and heading[1] == day.isoformat() and summary:
            total, success, failed = (int(value or 0) for value in summary.groups())
            if (total == len(codes) == success + failed and success == len(cards) == len(set(cards))
                    and set(cards).issubset(codes)):
                return success
    except (ValueError, RecursionError):
        pass
    return None
