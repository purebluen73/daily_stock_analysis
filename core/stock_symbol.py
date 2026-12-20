"""Exchange routing and main-pool membership for six-digit stock codes."""


def exchange_prefix(code: str) -> str:
    if not isinstance(code, str) or len(code) != 6 or not code.isascii() or not code.isdigit():
        return ""
    if code.startswith(("4", "8", "92")):
        return "bj"
    if code.startswith(("6", "9")):
        return "sh"
    if code.startswith(("0", "2", "3")):
        return "sz"
    return ""


def is_a_share(code: str) -> bool:
    exchange = exchange_prefix(code)
    return exchange == "bj" or bool(exchange) and not code.startswith(("2", "9"))
