"""Shared request/response contract for the project's OpenAI-compatible LLM calls."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any


_MAX_COMPLETION_TOKENS = 32_000
_GLOBAL_EFFORT_KEY = "LLM_REASONING_EFFORT"


class LLMResponseError(RuntimeError):
    """Raised when the provider returned no usable final answer text."""


def _routed_text(config: Mapping[str, Any], task_key: str, shared_key: str) -> str:
    task_value = str(config.get(task_key) or "").strip()
    return task_value or str(config.get(shared_key) or "").strip()


def _completion_budget(value: Any, floor: int) -> int:
    if type(value) is int:
        requested = value
    else:
        raw = str(value).strip()
        try:
            requested = int(raw)
        except ValueError:
            # A large decimal string can exceed Python's integer parsing limit.
            groups = raw.removeprefix("+").split("_")
            if not all(group.isdecimal() for group in groups):
                return floor
            digits = "".join(groups).lstrip("0")
            limit_digits = len(str(_MAX_COMPLETION_TOKENS)) + 1
            requested = int(digits[:limit_digits] or "0")
    return min(_MAX_COMPLETION_TOKENS, max(floor, requested))


def llm_completion_options(
    config: Mapping[str, Any] | None,
    budget_key: str,
    default_budget: int,
    *,
    timeout: float | None = None,
    effort_key: str = "LLM_REASONING_EFFORT",
) -> dict[str, Any]:
    """Build the one shared request contract used by all LLM callers.

    Reasoning and final text share the completion budget. The caller's default
    is the lower bound within the project's calibrated ceiling.
    """

    config = config or {}
    effort = _routed_text(config, effort_key, _GLOBAL_EFFORT_KEY) or "xhigh"
    floor = min(_MAX_COMPLETION_TOKENS, max(1, default_budget))
    # The Luna evening-review route exhausted 16k with xhigh (7a38a8f).
    if (
        budget_key == "EVENING_REVIEW_MAX_COMPLETION_TOKENS"
        and effort == "xhigh"
        and _routed_text(config, "EVENING_REVIEW_LLM_MODEL", "LLM_MODEL") == "gpt-5.6-luna"
    ):
        floor = _MAX_COMPLETION_TOKENS
    options: dict[str, Any] = {
        "reasoning_effort": effort,
        "max_completion_tokens": _completion_budget(config.get(budget_key), floor),
    }
    if timeout is not None:
        options["timeout"] = timeout
    return options


def extract_chat_message_text(response: Any) -> str:
    """Extract final answer text without treating hidden reasoning as output."""

    choices = getattr(response, "choices", None) or []
    if not choices:
        raise LLMResponseError("LLM response has no choices")

    choice = choices[0]
    message = getattr(choice, "message", None)
    content = getattr(message, "content", None)
    if isinstance(content, list):
        parts: list[str] = []
        for part in content:
            if isinstance(part, dict):
                parts.append(str(part.get("text") or part.get("content") or ""))
            else:
                parts.append(str(getattr(part, "text", "") or ""))
        content = "".join(parts)

    text = str(content or "").strip()
    finish_reason = getattr(choice, "finish_reason", None)
    if str(finish_reason or "").strip().lower() == "length":
        raise LLMResponseError(f"LLM final content truncated (finish_reason=length, chars={len(text)})")
    if text:
        return text

    raise LLMResponseError(
        f"LLM final content is empty (finish_reason={finish_reason!s})"
    )
