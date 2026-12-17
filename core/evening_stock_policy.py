"""Parse security references and buy restrictions in evening-review Markdown."""

import re
from dataclasses import dataclass
from unicodedata import normalize


STOCK_CODE = re.compile(r"(?<![0-9])(?:(?:SH|SZ|BJ)[.:]?)?([0-9]{6})(?![0-9])(?:\.(?:SH|SZ|BJ))?", re.I)
EXPLICIT_AVOIDANCE = re.compile(r"(?:坚决|明确|直接|一律|退潮)\s*回避|回避[\s（(，、,：:]*不看")
NO_BUY = re.compile(
    r"(?:仅(?:限|作|供)?|只(?:作|供)?)\s*观察|(?:严禁|禁止|不得|不允许|不可|不宜|不建议|不要|暂不|不|勿)"
    r"\s*(?:(?:参与|新)\s*)?(?:买\s*入|开\s*仓|建\s*仓|追\s*买|加\s*仓)"
    r"|禁买|只看[\s,、]*不(?:买|做)|观察为主|(?:暂|一律)不参与|\b(?:watch only|observe only|no buy)\b",
    re.I,
)
_FOLLOW = re.compile(r"(?<!不)(?:可|建议|值得)\s*(?:跟踪|关注|买入)|买入候选")
_BACK_REFERENCE = re.compile(r"以上|上述|前述|前列|这[些几两]|均|皆")
_PRECEDING_HEADING = re.compile(r"以上|上述|前述|前列")
_FOLLOWING_HEADING = re.compile(r"以下|下述|下列|下面")
_ANNOTATION = re.compile(r"(?:[\w\s]*?(?:风险|提示|说明|理由|逻辑))[\w\s]*?(?:如下|见下)[。:]*")
_SENTENCE = re.compile(r"[。!?]|\.(?=\s|$)")
_CLAUSE = re.compile(r"([,;]|但是?|不过|另外)")
_ENUMERATION = re.compile(r"[、;]|\s+/\s+")
_LIST_ITEM = re.compile(r"^(?:[-+*]\s+|[•·]\s*|\(?(?:[0-9]{1,3}|[一二三四五六七八九十]+)[.)、]\s*)")
_ATX = re.compile(r"^(#{1,6})(?!#)\s*(.+?)\s*#*$")
_SETEXT = re.compile(r"=+|-+")
_TABLE_PIPE = re.compile(r"(?<!\\)\|")
_TABLE_RULE = re.compile(r":?-{2,}:?")
_UNSUPPORTED = re.compile(r"<(?:!--|[!?]|/?[A-Za-z])[^>]*>|^\s*(?:\{\s*['\"]|={3,}\s*[^=])|[\u200b-\u200f\u202a-\u202e\u2066-\u2069]")
_FENCE = re.compile(r"^(\x60{3,}|~{3,})")
STOCK_CELL_SEPARATORS = re.compile(r"[、,/]")
_COMPARISON_CELL = re.compile(r"^(?:对照|对比|相对|参照|参考)")


@dataclass(frozen=True)
class ArticleBlock:
    kind: str
    text: str
    level: int = 0
    stock_cells: tuple[str, ...] = ()
    known_layout: bool = True


@dataclass(frozen=True)
class BuyPolicy:
    blocked: frozenset[str] = frozenset()
    complete: bool = True

    def permits(self, code: str) -> bool:
        return self.complete and code not in self.blocked


@dataclass
class _Scope:
    bound: bool = False
    explicit_members: bool = False


def plain_text(text: str) -> str:
    return normalize("NFKC", text).replace("*", "").replace("`", "").replace("_", "").strip()


def _cells(text: str) -> tuple[str, ...]:
    parts = _TABLE_PIPE.split(text)
    if len(parts) == 1:
        return ()
    start = int(not parts[0])
    end = len(parts) - int(not parts[-1])
    return tuple(plain_text(cell) for cell in parts[start:end])


def _divider(cells: tuple[str, ...]) -> bool:
    return bool(cells) and all(_TABLE_RULE.fullmatch(cell) for cell in cells)


def _subject_cells(row: tuple[str, ...]) -> tuple[str, ...]:
    return tuple(cell for cell in row if not _COMPARISON_CELL.match(cell) or restricts_buying(cell))


def article_blocks(article: str) -> list[ArticleBlock]:
    """Tokenize headings, lists, prose and tables before resolving any scope."""
    lines = [re.sub(r"^(?:>\s*)+", "", normalize("NFKC", raw).strip()) for raw in article.splitlines()]
    cells = [_cells(line) for line in lines]
    blocks = []
    width = 0
    skip = False
    fence = ""
    for index, line in enumerate(lines):
        if skip:
            skip = False
            continue
        if fence:
            if line.startswith(fence) and not line.strip(fence[0]).strip():
                fence = ""
            else:
                blocks.append(ArticleBlock("unsupported", line))
            continue
        if marker := _FENCE.match(line):
            fence = marker[1]
            continue
        if _UNSUPPORTED.search(line):
            blocks.append(ArticleBlock("unsupported", line))
            continue

        following = lines[index + 1] if index + 1 < len(lines) else ""
        next_row = cells[index + 1] if index + 1 < len(lines) else ()
        row = cells[index]
        header_rule = _divider(next_row)
        if row and (width or line.startswith("|") or header_rule or len(row) == len(next_row)):
            if not _divider(row) and header_rule:
                width = len(row)
                skip = True
                blocks.append(ArticleBlock("table_header", plain_text(line), stock_cells=_subject_cells(row),
                                           known_layout=len(next_row) == width))
            elif not _divider(row):
                kind = "table_row" if width else "table_start"
                width = width or len(row)
                blocks.append(ArticleBlock(kind, plain_text(line), stock_cells=_subject_cells(row),
                                           known_layout=len(row) == width))
            continue

        width = 0
        heading = _ATX.fullmatch(line)
        item = _LIST_ITEM.match(line)
        if not line:
            blocks.append(ArticleBlock("gap", ""))
        elif heading:
            blocks.append(ArticleBlock("heading", plain_text(heading[2]), len(heading[1])))
        elif not item and not _SETEXT.fullmatch(line) and _SETEXT.fullmatch(following):
            blocks.append(ArticleBlock("heading", plain_text(line), 1 if following.startswith("=") else 2))
            skip = True
        elif _SETEXT.fullmatch(line):
            blocks.append(ArticleBlock("separator", ""))
        else:
            blocks.append(ArticleBlock("item" if item else "text", plain_text(line[item.end():] if item else line)))
    return blocks


def restricts_buying(text: str) -> bool:
    return bool(NO_BUY.search(text) or EXPLICIT_AVOIDANCE.search(text))


def _positive(text: str) -> bool:
    return bool(_FOLLOW.search(text) and not restricts_buying(text))


def _clause_text(clauses):
    return clauses[0][1] + "".join(separator + clause for separator, clause in clauses[1:])


def _groups(text: str, mentioned):
    for sentence in _SENTENCE.split(text):
        parts = _CLAUSE.split(sentence)
        clauses = []
        follows = False
        for separator, raw in zip(("", *parts[1::2]), parts[::2]):
            clause = raw.strip()
            if not clause:
                continue
            if not _positive(clause):
                if follows and restricts_buying(clause):
                    if mentioned(clause):
                        yield True, _clause_text(clauses)
                        clauses.clear()
                    follows = False
                clauses.append((separator, clause))
                continue
            if (not mentioned(clause) and clauses and not restricts_buying(clauses[-1][1])
                    and mentioned(clauses[-1][1])):
                clause = clauses.pop()[1] + separator + clause
            if clauses:
                yield follows, _clause_text(clauses)
            clauses = [("", clause)]
            follows = True
        if clauses:
            yield follows, _clause_text(clauses)


def article_buy_policy(blocks: list[ArticleBlock], names: dict[str, set[str]]) -> BuyPolicy:
    if not any(restricts_buying(block.text) or not block.known_layout or block.kind == "unsupported" for block in blocks):
        return BuyPolicy()
    aliases = re.compile("|".join(map(re.escape, sorted(names, key=lambda name: (-len(name), name))))) if names else None

    def mentioned(text: str) -> set[str]:
        codes = set(STOCK_CODE.findall(text))
        if aliases:
            for name in aliases.findall(text):
                codes.update(names[name])
        return codes

    blocked: set[str] = set()
    complete = True
    headings: list[tuple[int, _Scope]] = []
    caption = table = None
    preceding_list: set[str] = set()

    def close(scope):
        nonlocal complete
        if scope is not None and not scope.bound:
            complete = False

    for block in blocks:
        if block.kind == "gap":
            if table is not None:
                close(table)
                table = None
            continue
        directive = restricts_buying(block.text)
        if block.kind not in {"table_start", "table_row"}:
            close(table)
            table = None

        if block.kind == "heading":
            close(caption)
            caption = None
            while headings and headings[-1][0] >= block.level:
                close(headings.pop()[1])
            if (directive and _PRECEDING_HEADING.search(block.text) and preceding_list
                    and not mentioned(block.text)):
                blocked.update(preceding_list)
                preceding_list = set()
                continue
            preceding_list = set()
            if directive:
                headings.append((block.level, _Scope(explicit_members=bool(_FOLLOWING_HEADING.search(block.text)))))
            if headings and (codes := mentioned(block.text)):
                blocked.update(codes)
                for _, scope in headings:
                    scope.bound = True
            continue

        sections = tuple(scope for _, scope in headings)
        active = sections + tuple(scope for scope in (caption, table) if scope is not None)
        if block.kind == "table_header":
            preceding_list = set()
            if not block.known_layout and (directive or active):
                complete = False
            if directive:
                codes = set().union(*(mentioned(cell) for cell in block.stock_cells if restricts_buying(cell)))
                blocked.update(codes)
                if not codes:
                    table = _Scope()
        elif block.kind in {"table_start", "table_row"}:
            codes = set().union(*(mentioned(cell) for cell in block.stock_cells))
            if not block.known_layout and (codes or directive or active):
                complete = False
            if active:
                blocked.update(codes)
                if not codes and block.kind != "table_start":
                    complete = False
                for scope in active:
                    scope.bound |= bool(codes)
            for cell in filter(restricts_buying, block.stock_cells):
                for _, group in _groups(cell, mentioned):
                    if not restricts_buying(group):
                        continue
                    subjects = mentioned(group) or codes
                    blocked.update(subjects)
                    if not subjects:
                        complete = False
            preceding_list.update(codes)
        elif block.kind == "unsupported":
            if directive or active or mentioned(block.text):
                complete = False
        elif block.kind == "separator":
            close(caption)
            caption = None
            preceding_list = set()
        else:
            if block.kind == "text" and _ANNOTATION.fullmatch(block.text):
                continue
            listed: set[str] = set()
            for follows, group in _groups(block.text, mentioned):
                codes = mentioned(group)
                scopes = sections + ((caption,) if caption is not None else ())
                if follows and not ((block.kind == "item" and scopes) or any(scope.explicit_members for scope in sections)):
                    close(caption)
                    caption = None
                    preceding_list = set()
                    continue
                inhibited = restricts_buying(group)
                if inhibited and not codes and _BACK_REFERENCE.search(group):
                    codes = preceding_list | listed
                    if not codes:
                        complete = False
                if scopes or inhibited:
                    blocked.update(codes)
                    if codes:
                        for scope in scopes:
                            scope.bound = True
                        # Within an explicit enumeration, every item needs an identity.
                        if any(not mentioned(part) and not restricts_buying(part)
                               for part in _ENUMERATION.split(group) if part.strip()):
                            complete = False
                        # A leading restriction caption can include the first member inline.
                        label, colon, _ = group.partition(":")
                        if colon and restricts_buying(label) and not mentioned(label) and caption is None:
                            caption = _Scope(bound=True)
                    elif inhibited and not scopes and not _BACK_REFERENCE.search(group):
                        caption = _Scope()
                    elif not inhibited:
                        complete = False
                listed.update(codes)
            if block.kind == "item" or (listed and not directive and not _positive(block.text)):
                preceding_list.update(listed)
            elif directive and listed:
                preceding_list = set()

    close(table)
    close(caption)
    for _, scope in headings:
        close(scope)
    return BuyPolicy(frozenset(blocked), complete)
