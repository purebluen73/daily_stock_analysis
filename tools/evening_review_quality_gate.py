#!/usr/bin/env python3
"""Quality gate for evening review markdown outputs."""

from __future__ import annotations

import argparse
import json
import re
import sys
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any, Dict, List, Set

RE_HEADING = re.compile(r"^\s*#{1,6}\s*(.+?)\s*$")
RE_QUESTION = re.compile(r"[?？]")
RE_SPLIT_TOKENS = re.compile(r"[、,，/；;|\s]+")
RE_STOCK_TOKEN = re.compile(r"^[A-Z]{2,6}$|^[\u4e00-\u9fff]{2,10}$")
RE_LINE_PREFIX = re.compile(r"^\s*[-*]\s+")

CONFIG_SCHEMA_VERSION = 1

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

CONFIG_LIST_FIELDS = (
    "banned_phrases",
    "weak_market_markers",
    "non_stock_upper_tokens",
    "stock_whitelist",
)

SECTION_PREFIX_BOUNDARIES = ("：", ":", "（", "(", "-", "—", "|", "｜", " ")


def normalize_line(line: str) -> str:
    return re.sub(r"\s+", " ", line.strip())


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


def load_config(config_path: Path) -> Dict[str, Any]:
    config = {
        "schema_version": CONFIG_SCHEMA_VERSION,
        "banned_phrases": list(DEFAULT_CONFIG["banned_phrases"]),
        "weak_market_markers": list(DEFAULT_CONFIG["weak_market_markers"]),
        "non_stock_upper_tokens": list(DEFAULT_CONFIG["non_stock_upper_tokens"]),
        "stock_whitelist": list(DEFAULT_CONFIG["stock_whitelist"]),
    }

    if not config_path.exists():
        return config

    with config_path.open("r", encoding="utf-8") as f:
        raw = json.load(f)
    if not isinstance(raw, dict):
        raise ValueError("Config file must be a JSON object.")

    schema_version = parse_schema_version(raw.get("schema_version"))
    if schema_version != CONFIG_SCHEMA_VERSION:
        raise ValueError(
            f"Unsupported schema_version={schema_version}, expected {CONFIG_SCHEMA_VERSION}."
        )
    config["schema_version"] = schema_version

    for key in CONFIG_LIST_FIELDS:
        value = raw.get(key)
        if value is None:
            continue
        if not isinstance(value, list):
            raise ValueError(f"Config field '{key}' must be a list.")
        deduped_items: list[str] = []
        seen_items: set[str] = set()
        for item in value:
            text = str(item).strip()
            if not text or text in seen_items:
                continue
            deduped_items.append(text)
            seen_items.add(text)
        config[key] = deduped_items

    # Empty whitelist means whitelist filtering is disabled (keep all eligible tokens).
    return config


def extract_stocks_from_line(
    line: str,
    stop_tokens: Set[str],
    non_stock_upper_tokens: Set[str],
    stock_whitelist: Set[str],
) -> List[str]:
    text = line.strip()
    if not text:
        return []

    is_bullet = bool(RE_LINE_PREFIX.match(text))
    has_colon = "：" in text
    has_delimiter = any(sep in text for sep in ("、", "/", "／"))
    if not (is_bullet or has_colon) and not has_delimiter:
        return []

    text = RE_LINE_PREFIX.sub("", text)
    if "：" in text:
        text = text.split("：", 1)[1]
    tokens = []
    for raw in RE_SPLIT_TOKENS.split(text):
        token = raw.strip("()（）:：。,.，")
        if not token:
            continue
        if token in stop_tokens:
            continue
        if RE_STOCK_TOKEN.match(token):
            if len(token) == 2 and token in {"如果", "继续", "方向"}:
                continue
            if token.isalpha() and token.isupper():
                if token in non_stock_upper_tokens:
                    continue
                if stock_whitelist and token not in stock_whitelist:
                    continue
                tokens.append(token)
                continue
            if token.endswith(COMPANY_SUFFIXES):
                if stock_whitelist and token not in stock_whitelist:
                    continue
                tokens.append(token)
                continue
            if 3 <= len(token) <= 4 and (is_bullet or has_delimiter):
                if stock_whitelist and token not in stock_whitelist:
                    continue
                tokens.append(token)
                continue
    return tokens


def heading_matches_prefix(raw_heading: str, candidates: tuple[str, ...]) -> bool:
    heading = raw_heading.strip()
    for candidate in candidates:
        if heading == candidate:
            return True
        if heading.startswith(candidate):
            tail = heading[len(candidate) :]
            if not tail or tail[0] in SECTION_PREFIX_BOUNDARIES:
                return True
    return False


def section_key(raw_heading: str) -> str:
    heading = raw_heading.strip()
    # Use prefix + boundary matching to avoid false positives from arbitrary substring hits.
    if heading_matches_prefix(heading, ("盘面定调", "情绪定调")):
        return "盘面定调"
    if heading_matches_prefix(heading, ("题材强度", "题材轮动")):
        return "题材强度"
    if heading_matches_prefix(heading, ("明日观察", "明日关注", "明天怎么看")):
        return "明日观察"
    if heading_matches_prefix(heading, ("应对策略", "策略上怎么应对")):
        return "应对策略"
    if heading == "策略":
        return "应对策略"
    if heading_matches_prefix(heading, ("情绪",)):
        return "盘面定调"
    return heading


def analyze_text(
    text: str,
    required_sections: List[str],
    weak_market_max_stocks: int,
    banned_phrases: List[str],
    weak_market_markers: List[str],
    non_stock_upper_tokens: Set[str],
    stock_whitelist: Set[str],
) -> Dict[str, object]:
    lines = text.splitlines()
    current_section = "UNSCOPED"
    seen_sections: List[str] = []
    stock_sections: Dict[str, Set[str]] = defaultdict(set)
    question_lines: List[str] = []
    banned_hits: Dict[str, int] = {}
    normalized_lines: List[str] = []

    for phrase in banned_phrases:
        count = text.count(phrase)
        if count:
            banned_hits[phrase] = count

    for line in lines:
        stripped = line.strip()
        if not stripped:
            continue
        normalized = normalize_line(stripped)
        if len(normalized) >= 10:
            normalized_lines.append(normalized)

        heading_match = RE_HEADING.match(line)
        if heading_match:
            current_section = section_key(heading_match.group(1))
            seen_sections.append(current_section)
            continue

        if RE_QUESTION.search(line):
            question_lines.append(stripped)

        stocks = extract_stocks_from_line(
            line=line,
            stop_tokens=STOP_TOKENS,
            non_stock_upper_tokens=non_stock_upper_tokens,
            stock_whitelist=stock_whitelist,
        )
        for stock in stocks:
            stock_sections[stock].add(current_section)

    line_counts = Counter(normalized_lines)
    duplicate_lines = [line for line, count in line_counts.items() if count > 1]

    cross_section_duplicates = {
        stock: sorted(list(sections))
        for stock, sections in stock_sections.items()
        if len(sections) > 1
    }

    missing_sections = [sec for sec in required_sections if sec not in seen_sections]
    weak_market = any(marker in text for marker in weak_market_markers)
    unique_stock_count = len(stock_sections)
    stock_whitelist_enabled = bool(stock_whitelist)
    stock_whitelist_size = len(stock_whitelist)

    failures: List[str] = []
    if missing_sections:
        failures.append(f"缺少必须章节: {', '.join(missing_sections)}")
    if question_lines:
        failures.append(f"存在问句 {len(question_lines)} 处（要求为0）")
    if banned_hits:
        failures.append(f"存在禁用短语 {sum(banned_hits.values())} 处")
    if cross_section_duplicates:
        failures.append(f"存在跨段重复股票 {len(cross_section_duplicates)} 只")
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
        "question_count": len(question_lines),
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
        default="盘面定调,题材强度,明日观察,应对策略",
        help="Comma-separated required sections",
    )
    parser.add_argument(
        "--weak-market-max-stocks",
        type=int,
        default=18,
        help="Max unique stocks allowed in weak market",
    )
    parser.add_argument(
        "--config",
        type=Path,
        default=Path(__file__).with_name("evening_review_quality_gate.config.json"),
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
