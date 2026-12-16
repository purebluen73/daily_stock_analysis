#!/usr/bin/env python3
"""Quality gate for evening review markdown outputs."""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
from collections import Counter, defaultdict
from functools import lru_cache
from pathlib import Path
from typing import Any

RE_HEADING = re.compile(r"^#{1,6}(?!#)")
RE_QUESTION = re.compile(r"[?？]")
RE_STOCK_TOKEN = re.compile(r"[A-Z]{2,6}|[\u4e00-\u9fff]{2,10}")
RE_TOKENS = re.compile(r"[^、,，/／；;|\s]+")
RE_LINE_PREFIX = re.compile(r"^(?:[-*+]\s+|\d+[.、]\s*)(?:\[[ xX]\]\s*)?")
RE_STOCK_LINE = re.compile(r"^(?:[|*+-]|[0-9]+[.、])|[：、/／]")
_CODE = r"(?:(?:sh|sz|bj)[0-9]{6}|[0234689][0-9]{5}(?:\.(?:sh|sz|bj))?)"
RE_CODE = re.compile(rf"(?<![a-z0-9]){_CODE}(?![a-z0-9])", re.IGNORECASE)
RE_NAMED_CODE = re.compile(rf"([A-Za-z\u4e00-\u9fff0-9*]{{2,10}})\s*[(（]({_CODE})[)）]", re.IGNORECASE)
RE_SIX_DIGITS = re.compile(r"[0-9]{6}")
RE_META_LEAK = re.compile(
    r"你\s*[给提供]+\s*的(?:.{0,4}票)?|系统\s*提供\s*的|上述\s*数据|"
    r"双分支\s*MX\s*查询(?:\s*结果)?|MX\s*查询(?:\s*结果)?|数据\s*注入|"
    r"(?:\[DEMON_DATA|DEMON_DATA)(?:_START|_END)?\]?"
)
RE_DEMON_PRICE = re.compile(
    r"(?:\*\*)?(?<![a-z0-9_])(?:short_term_entry_condition|entry(?:_price|_condition)?|stop_loss(?:_price)?)(?![a-z0-9_])"
    r"(?:\*\*)?(?:\s*[:=：]\s*[^|，；。;\n]*)?|"
    r"(?:入场价|进场价|买入价|止损(?:价|线)?)[：:=\s]*[-+]?\d+(?:\.\d+)?%?",
    re.IGNORECASE,
)
RE_DEMON_ROLE = re.compile(r"情绪龙|妖股|emotion_dragon", re.IGNORECASE)
RE_SECTION_PREFIX = re.compile(r"^\d+[.、]\s*")
RE_HEADER_EMOTION = re.compile(r"^-\s*(?:情绪|情绪阶段)[：:]\s*(.+)$")
RE_NON_WEAK_PREFIX = re.compile(
    r"(?:走出|脱离|摆脱|远离|告别|结束|扭转|修复|并非|不是|非|昨日|昨天|前日|前期|此前)[^\n，。；、!！?？]{0,4}$"
)
RE_QUESTIONS = str.maketrans({"?": "。", "？": "。"})
STOCK_TABLE_LABELS = (
    "容量核心", "趋势中军", "趋势大票", "弹性先锋", "弹性票", "二波", "补涨",
    "催化", "情绪龙", "妖股", "辨识度龙头", "备选补位", "观察",
)

CONFIG_SCHEMA_VERSION = 1
CONFIG_PATH = Path(__file__).resolve().with_suffix(".config.json")
LEGACY_CONFIG_PATH = CONFIG_PATH.parent.parent / CONFIG_PATH.name
REQUIRED_SECTIONS = ("盘面定调", "题材强度", "明日观察", "应对策略")
WEAK_MARKET_MAX_STOCKS = 18
_ARTICLE_SECTIONS = frozenset((*REQUIRED_SECTIONS, "次日轮动候选"))

DEFAULT_BANNED_PHRASES = [
    "先说结论",
    "最后说一句",
    "这种盘面怎么理解",
    "这个方向为什么",
    "这里怎么做",
    "嗨，大家好",
]

DEFAULT_WEAK_MARKET_MARKERS = ["极度恐慌", "冰点", "低迷"]

STOP_TOKENS = {
    "今天",
    "明天",
    "方向",
    "板块",
    "市场",
    "情绪",
    "核心",
    "趋势",
    "弹性",
    "补涨",
    "观察",
    "策略",
    "仓位",
    "风险",
    "周期",
    "阶段",
    "容量",
    "修复",
    "回流",
    "活口",
    "主线",
    "分歧",
    "抱团",
    "相关个股",
    "暂缺",
    "如果",
    "继续",
}

DEFAULT_NON_STOCK_UPPER_TOKENS = {
    "GDP",
    "CPI",
    "PPI",
    "PMI",
    "M1",
    "M2",
    "ETF",
    "AI",
    "AIGC",
    "TMT",
    "PE",
    "PB",
    "ROE",
    "ROA",
    "EPS",
    "BPS",
    "NAV",
    "YOY",
    "QOQ",
    "IPO",
    "FED",
}

COMPANY_SUFFIXES = (
    "股份",
    "科技",
    "能源",
    "集团",
    "新材",
    "电源",
    "石油",
    "电气",
    "汽车",
    "通信",
    "光电",
    "锂业",
    "矿业",
    "气体",
    "电力",
    "机械",
    "装备",
    "材料",
    "客车",
    "电子",
    "实业",
    "化工",
    "重工",
    "药业",
)

DEFAULT_CONFIG = {
    "schema_version": CONFIG_SCHEMA_VERSION,
    "banned_phrases": sorted(DEFAULT_BANNED_PHRASES),
    "weak_market_markers": list(DEFAULT_WEAK_MARKET_MARKERS),
    "non_stock_upper_tokens": sorted(DEFAULT_NON_STOCK_UPPER_TOKENS),
    "stock_whitelist": [],
}

SECTION_PREFIX_BOUNDARIES = "：:（(-—|｜ 。?？"
SECTION_ALIASES = {
    "盘面定调": "盘面定调", "情绪定调": "盘面定调", "情绪": "盘面定调",
    "题材强度": "题材强度", "题材轮动": "题材强度",
    "明日观察": "明日观察", "明日关注": "明日观察", "明天怎么看": "明日观察",
    "应对策略": "应对策略", "策略上怎么应对": "应对策略", "策略": "应对策略",
}


def parse_schema_version(raw_version: Any) -> int:
    if raw_version is None:
        return CONFIG_SCHEMA_VERSION
    if isinstance(raw_version, bool):
        raise ValueError("Config field 'schema_version' must be an integer.")
    if isinstance(raw_version, int):
        version = raw_version
    else:
        text = str(raw_version).strip()
        if not text.isdigit():
            raise ValueError("Config field 'schema_version' must be an integer.")
        version = int(text)

    if version <= 0:
        raise ValueError("Config field 'schema_version' must be a positive integer.")
    return version


@lru_cache(maxsize=32)
def _read_config(config_path: Path, mtime_ns: int) -> dict[str, Any]:
    with config_path.open("r", encoding="utf-8") as f:
        raw = json.load(f)
    if not isinstance(raw, dict):
        raise ValueError("Config file must be a JSON object.")

    schema_version = parse_schema_version(raw.get("schema_version"))
    if schema_version != CONFIG_SCHEMA_VERSION:
        raise ValueError(
            f"Unsupported schema_version={schema_version}, expected {CONFIG_SCHEMA_VERSION}."
        )
    config = DEFAULT_CONFIG.copy()
    for key, default in DEFAULT_CONFIG.items():
        if not isinstance(default, list):
            continue
        value = raw.get(key)
        if value is None:
            continue
        if not isinstance(value, list):
            raise ValueError(f"Config field '{key}' must be a list.")
        config[key] = list(dict.fromkeys(text for item in value if (text := str(item).strip())))
    return config


def load_config(config_path: Path = CONFIG_PATH) -> dict[str, Any]:
    path = config_path if isinstance(config_path, Path) and config_path.is_absolute() else Path(os.path.abspath(config_path))
    if path == LEGACY_CONFIG_PATH:
        path = CONFIG_PATH
    try:
        config = _read_config(path, path.stat().st_mtime_ns)
    except FileNotFoundError:
        config = DEFAULT_CONFIG
    return {key: value.copy() if isinstance(value, list) else value for key, value in config.items()}


def _split_stock_columns(line: str) -> tuple[int, int] | None:
    """The generated role and rotation tables both put the stock in column two."""
    if not line.startswith("|"):
        return None
    columns = line.split("|", 3)
    if len(columns) < 3 or not columns[1].strip(" *`").startswith(STOCK_TABLE_LABELS):
        return None
    start = len(columns[1]) + 2
    return start, start + len(columns[2])


@lru_cache(maxsize=4)
def _name_pattern(names: tuple[str, ...]) -> re.Pattern[str] | None:
    if not names:
        return None
    alternatives = []
    for name in sorted(names, key=lambda name: (-len(name), name)):
        escaped = re.escape(name)
        if name.isascii():
            escaped = rf"(?<![a-zA-Z0-9]){escaped}(?![a-zA-Z0-9])"
        alternatives.append(escaped)
    return re.compile("|".join(alternatives))


def _stock_aliases(text: str, stock_codes_by_name: dict[str, str] | None) -> dict[str, str]:
    aliases = {name: code for name, code in (stock_codes_by_name or {}).items() if name and name in text}
    if "(" in text or "（" in text:
        for name, code in RE_NAMED_CODE.findall(text):
            aliases.setdefault(name, _plain_code(code))
    return aliases


def _plain_code(code: str) -> str:
    return code[2:] if code[:2].lower() in ("sh", "sz", "bj") else code[:6]


def _stock_mentions(
    line: str,
    stop_tokens: set[str],
    non_stock_upper_tokens: set[str],
    stock_whitelist: set[str],
    aliases: dict[str, str],
    names: re.Pattern[str] | None,
    detect_codes: bool = True,
) -> list[tuple[int, int, str]]:
    """Return source spans and identities so the gate and editor count the same stocks."""
    bullet = RE_LINE_PREFIX.match(line)
    colon = line.find("：")
    delimited = "、" in line or "/" in line or "／" in line
    columns = _split_stock_columns(line)
    mentions: list[tuple[int, int, str]] = []
    if names:
        for match in names.finditer(line):
            name = match[0]
            if not stock_whitelist or name in stock_whitelist or aliases[name] in stock_whitelist:
                mentions.append((match.start(), match.end(), aliases[name]))
    if detect_codes and RE_SIX_DIGITS.search(line):
        for match in RE_CODE.finditer(line):
            if any(start <= match.start() and match.end() <= end for start, end, _ in mentions):
                continue
            code = _plain_code(match[0])
            before = line[match.start() - 1:match.start()]
            after = line[match.end():match.end() + 1]
            if len(match[0]) == 6 and not (columns or delimited or bullet or before in ("(", "（")):
                continue
            attached = next(
                (i for i, (_, end, stock) in enumerate(mentions)
                 if stock == code and line[end:match.start()].strip() in ("(", "（", "**(", "**（", "`(", "`（")),
                None,
            )
            if attached is not None and after in (")", "）"):
                start, _, identity = mentions[attached]
                mentions[attached] = (start, match.end() + 1, identity)
            elif not stock_whitelist or code in stock_whitelist:
                mentions.append((match.start(), match.end(), code))
    if not (columns or bullet or colon >= 0 or delimited):
        return mentions
    explicit = tuple(mentions)
    start, end = columns or (max(colon + 1, bullet.end() if bullet else 0), len(line))
    for match in RE_TOKENS.finditer(line, start, end):
        raw = match[0]
        token = raw.strip("*`()（）:：。,.，")
        if not RE_STOCK_TOKEN.fullmatch(token) or token in stop_tokens or token in aliases:
            continue
        if token.isascii():
            eligible = token not in non_stock_upper_tokens
        else:
            eligible = token.endswith(COMPANY_SUFFIXES) or bool(
                columns or ((bullet or delimited) and 3 <= len(token) <= 4)
            )
        if eligible and (not stock_whitelist or token in stock_whitelist):
            token_start = match.start() + len(raw) - len(raw.lstrip("*`()（）:：。,.，"))
            if explicit and any(start < match.end() and match.start() < end for start, end, _ in explicit):
                continue
            mentions.append((token_start, token_start + len(token), token))
    return mentions


def extract_stocks_from_line(
    line: str,
    stop_tokens: set[str],
    non_stock_upper_tokens: set[str],
    stock_whitelist: set[str],
) -> list[str]:
    return [stock for _, _, stock in _stock_mentions(
        line.strip(), stop_tokens, non_stock_upper_tokens, stock_whitelist, {}, None
    )]


def section_key(raw_heading: str) -> str:
    heading = raw_heading.strip()
    if heading[:1].isdigit():
        heading = RE_SECTION_PREFIX.sub("", heading)
    if heading in SECTION_ALIASES:
        return SECTION_ALIASES[heading]
    for prefix, section in SECTION_ALIASES.items():
        if prefix != "策略" and heading.startswith(prefix) and heading[len(prefix):len(prefix)+1] in SECTION_PREFIX_BOUNDARIES:
            return section
    return heading


def _report_lines(text: str):
    sections: list[tuple[int, str]] = []
    scope = "UNSCOPED"
    fence = ""
    for raw in text.splitlines():
        line = raw.strip()
        heading = None
        if line.startswith(("```", "~~~")):
            fence = "" if fence == line[:3] else fence or line[:3]
        elif not fence and line.startswith("#") and (match := RE_HEADING.match(line)):
            level = match.end()
            if title := line[level:].strip(" #"):
                heading = section_key(title)
                while sections and sections[-1][0] >= level:
                    sections.pop()
                sections.append((level, heading))
                parent = sections[-2][1] if level > 2 and len(sections) > 1 and sections[-2][1] in _ARTICLE_SECTIONS else ""
                scope = f"{parent} / {heading}" if parent and parent != heading else heading
        yield raw, line, heading, scope, sections


def _is_demon_line(line: str, sections: list[tuple[int, str]]) -> bool:
    label = line.split("|", 2)[1] if line.startswith("|") else line
    return bool(RE_DEMON_ROLE.search(label)) or any(RE_DEMON_ROLE.search(key) for _, key in sections)


@lru_cache(maxsize=16)
def _banned_pattern(phrases: tuple[str, ...]) -> re.Pattern[str] | None:
    phrases = tuple(filter(None, phrases))
    return re.compile("|".join(map(re.escape, sorted(phrases, key=len, reverse=True)))) if phrases else None


def clean_disciplined_text(text: str, banned_phrases: list[str]) -> str:
    pattern = _banned_pattern(tuple(banned_phrases))
    text = text.translate(RE_QUESTIONS)
    while True:
        cleaned = RE_META_LEAK.sub(" ", text)
        if pattern:
            cleaned = pattern.sub(" ", cleaned)
        if cleaned == text:
            return cleaned.strip()
        text = cleaned


def _is_weak_market_text(text: str, markers: list[str]) -> bool:
    """Detect weak-market state from report header fields or tone section without misfiring on retrospective prose."""
    if not markers:
        return False
    header_fields: list[str] = []
    tone_lines: list[str] = []
    seen_article_section = False
    for _, line, heading, _, sections in _report_lines(text):
        if not line:
            continue
        if heading in _ARTICLE_SECTIONS:
            seen_article_section = True
            continue
        if not seen_article_section:
            if match := RE_HEADER_EMOTION.match(line):
                header_fields.append(match[1])
            continue
        if not heading and any(key == "盘面定调" for _, key in sections):
            tone_lines.append(line)
    if header_fields:
        return any(marker in value for value in header_fields for marker in markers)
    for line in tone_lines:
        for marker in markers:
            start = 0
            while (pos := line.find(marker, start)) >= 0:
                if not RE_NON_WEAK_PREFIX.search(line[:pos]):
                    return True
                start = pos + len(marker)
    return False


def clean_article(
    article: str,
    config: dict[str, Any],
    *,
    stock_codes_by_name: dict[str, str] | None = None,
    section_fallbacks: dict[str, str] | None = None,
    weak_market: bool | None = None,
) -> str:
    """Repair mechanical defects. Restore a missing section only with supplied evidence."""
    body = clean_disciplined_text(article, config["banned_phrases"])
    fallbacks = section_fallbacks or {}
    headings = {heading for _, _, heading, _, _ in _report_lines(body) if heading}
    missing = [
        f"## {section}\n{fallbacks[section].strip()}"
        for section in REQUIRED_SECTIONS if section not in headings and fallbacks.get(section, "").strip()
    ]
    if missing:
        body = clean_disciplined_text("\n\n".join([body, *missing]), config["banned_phrases"])
    aliases = _stock_aliases(body, stock_codes_by_name)
    names = _name_pattern(tuple(aliases))
    non_stock = set(config["non_stock_upper_tokens"])
    whitelist = set(config["stock_whitelist"])
    weak_market = (
        _is_weak_market_text(body, config["weak_market_markers"])
        if weak_market is None else bool(weak_market)
    )
    detect_codes = bool(RE_SIX_DIGITS.search(body))
    selected_stocks: set[str] = set()
    output = []
    for raw, line, heading, scope, sections in _report_lines(body):
        if not line:
            output.append(raw)
            continue
        if RE_DEMON_PRICE.search(line) and _is_demon_line(line, sections):
            line = RE_DEMON_PRICE.sub(" ", line)
        # A confirmation or an invalidation can refer to the same stock again.
        # Trim whole excess table rows only. Ambiguous prose goes to the gate.
        if weak_market and not heading:
            mentions = _stock_mentions(line, STOP_TOKENS, non_stock, whitelist, aliases, names, detect_codes)
            stocks = {stock for _, _, stock in mentions}
            if len(selected_stocks | stocks) > WEAK_MARKET_MAX_STOCKS and _split_stock_columns(line):
                continue
            selected_stocks.update(stocks)
        output.append(line.rstrip())
    return "\n".join(output).strip()


def analyze_text(
    text: str,
    required_sections: list[str],
    weak_market_max_stocks: int,
    banned_phrases: list[str],
    weak_market_markers: list[str],
    non_stock_upper_tokens: set[str],
    stock_whitelist: set[str],
    *,
    stock_codes_by_name: dict[str, str] | None = None,
    weak_market: bool | None = None,
) -> dict[str, Any]:
    seen_sections: list[str] = []
    populated = set()
    stock_sections: dict[str, set[str]] = defaultdict(set)
    question_count = 0
    demon_price_count = 0
    line_counts: Counter[str] = Counter()
    banned_hits = {}
    banned = tuple(banned_phrases)
    if (pattern := _banned_pattern(banned)) and pattern.search(text):
        # Keep independent counts for configured phrases that overlap.
        banned_hits = {phrase: count for phrase in banned if phrase and (count := text.count(phrase))}
    aliases = _stock_aliases(text, stock_codes_by_name)
    names = _name_pattern(tuple(aliases))
    detect_codes = bool(RE_SIX_DIGITS.search(text))
    has_questions = "?" in text or "？" in text
    has_demon_prices = RE_DEMON_ROLE.search(text) and RE_DEMON_PRICE.search(text)

    for _, line, heading, scope, sections in _report_lines(text):
        if not line:
            continue
        if has_questions and RE_QUESTION.search(line):
            question_count += 1
        if len(line) >= 10:
            normalized = " ".join(line.split())
            if len(normalized) >= 10:
                line_counts[normalized] += 1
        if heading:
            seen_sections.append(heading)
            line = line.lstrip("# ")
        elif re.search(r"[一-鿿A-Za-z0-9]", line) and not line.startswith(("```", "~~~")):
            for _, key in reversed(sections):
                if key in _ARTICLE_SECTIONS:
                    populated.add(key)
                    break
        if has_demon_prices and RE_DEMON_PRICE.search(line) and _is_demon_line(line, sections):
            demon_price_count += 1
        if heading or (not names and not detect_codes and not RE_STOCK_LINE.search(line)):
            continue
        for _, _, stock in _stock_mentions(line, STOP_TOKENS, non_stock_upper_tokens, stock_whitelist, aliases, names, detect_codes):
            stock_sections[stock].add(scope)
    duplicate_lines = [line for line, count in line_counts.items() if count > 1]

    cross_section_duplicates = {
        stock: sorted(sections)
        for stock, sections in stock_sections.items()
        if len(sections) > 1
    }

    missing_sections = [sec for sec in required_sections if sec not in seen_sections]
    weak_market = (
        _is_weak_market_text(text, weak_market_markers)
        if weak_market is None else bool(weak_market)
    )
    unique_stock_count = len(stock_sections)
    stock_whitelist_enabled = bool(stock_whitelist)
    stock_whitelist_size = len(stock_whitelist)

    failures: list[str] = []
    if missing_sections:
        failures.append(f"缺少必须章节: {', '.join(missing_sections)}")
    if question_count:
        failures.append(f"存在问句 {question_count} 处（要求为0）")
    if banned_hits:
        failures.append(f"存在禁用短语 {sum(banned_hits.values())} 处")
    empty = [key for key in required_sections if key in seen_sections and key not in populated]
    if empty:
        failures.append(f"必须章节为空: {', '.join(empty)}")
    if RE_META_LEAK.search(text):
        failures.append("存在数据来源元叙述")
    if demon_price_count:
        failures.append(f"妖股层存在入场价或止损字段 {demon_price_count} 处")
    if weak_market and unique_stock_count > weak_market_max_stocks:
        failures.append(
            f"弱市环境股票数超限: {unique_stock_count} > {weak_market_max_stocks}"
        )

    return {
        "passed": len(failures) == 0,
        "weak_market": weak_market,
        "unique_stock_count": unique_stock_count,
        "stock_whitelist_enabled": stock_whitelist_enabled,
        "stock_whitelist_size": stock_whitelist_size,
        "seen_sections": seen_sections,
        "missing_sections": missing_sections,
        "question_count": question_count,
        "banned_phrase_hits": banned_hits,
        "duplicate_line_count": len(duplicate_lines),
        "duplicate_lines": duplicate_lines[:20],
        "cross_section_duplicates": cross_section_duplicates,
        "failures": failures,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Evening review quality gate.")
    parser.add_argument(
        "markdown_file",
        help="Path to markdown file. Use '-' to read markdown content from stdin.",
    )
    parser.add_argument(
        "--required-sections",
        default=",".join(REQUIRED_SECTIONS),
        help="Comma-separated required sections",
    )
    parser.add_argument(
        "--weak-market-max-stocks",
        type=int,
        default=WEAK_MARKET_MAX_STOCKS,
        help="Max unique stocks allowed in weak market",
    )
    parser.add_argument(
        "--config",
        type=Path,
        default=CONFIG_PATH,
        help="Path to quality gate JSON config",
    )
    parser.add_argument(
        "--stdin-label",
        default="<stdin>",
        help="Display label when markdown_file is '-'",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Run checks without failing CI (always exit 0)",
    )
    parser.add_argument("--json", action="store_true", help="Output JSON only")
    args = parser.parse_args()

    try:
        config = load_config(args.config)
    except (json.JSONDecodeError, OSError, ValueError) as exc:
        print(f"Invalid config: {args.config} ({exc})", file=sys.stderr)
        return 1

    source_label = ""
    if str(args.markdown_file).strip() == "-":
        text = sys.stdin.read()
        source_label = str(args.stdin_label).strip() or "<stdin>"
        if not text.strip():
            print("Stdin markdown is empty.", file=sys.stderr)
            return 1
    else:
        markdown_path = Path(str(args.markdown_file))
        if not markdown_path.exists():
            print(f"File not found: {markdown_path}", file=sys.stderr)
            return 1
        text = markdown_path.read_text(encoding="utf-8")
        source_label = str(markdown_path)

    required_sections = [s.strip() for s in args.required_sections.split(",") if s.strip()]
    report = analyze_text(
        text=text,
        required_sections=required_sections,
        weak_market_max_stocks=args.weak_market_max_stocks,
        banned_phrases=config["banned_phrases"],
        weak_market_markers=config["weak_market_markers"],
        non_stock_upper_tokens=set(config["non_stock_upper_tokens"]),
        stock_whitelist=set(config["stock_whitelist"]),
    )
    report["config_path"] = str(args.config)
    report["source"] = source_label
    report["dry_run"] = args.dry_run

    if args.json:
        print(json.dumps(report, ensure_ascii=False, indent=2))
    else:
        if args.dry_run:
            status = "DRY-RUN PASS" if report["passed"] else "DRY-RUN FAIL"
        else:
            status = "PASS" if report["passed"] else "FAIL"
        print(f"[{status}] {source_label}")
        print(f"- config_path: {report['config_path']}")
        print(f"- weak_market: {report['weak_market']}")
        print(f"- unique_stock_count: {report['unique_stock_count']}")
        print(f"- stock_whitelist_enabled: {report['stock_whitelist_enabled']}")
        print(f"- stock_whitelist_size: {report['stock_whitelist_size']}")
        print(f"- question_count: {report['question_count']}")
        print(f"- missing_sections: {report['missing_sections']}")
        print(f"- banned_phrase_hits: {report['banned_phrase_hits']}")
        print(
            f"- cross_section_duplicate_stock_count: "
            f"{len(report['cross_section_duplicates'])}"
        )
        if report["failures"]:
            print("- failures:")
            for item in report["failures"]:
                print(f"  - {item}")
        if args.dry_run and report["failures"]:
            print("- note: dry-run enabled, exit code forced to 0")

    if args.dry_run:
        return 0
    return 0 if report["passed"] else 2


if __name__ == "__main__":
    raise SystemExit(main())
