"""Shared request/response contract for the project's OpenAI-compatible LLM calls."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any


class LLMResponseError(RuntimeError):
    """Raised when the provider returned no usable final answer text."""


def _positive_int(config: Mapping[str, Any] | None, key: str, default: int) -> int:
    try:
        value = int(str((config or {}).get(key, default)).strip())
    except (TypeError, ValueError):
        return default
    return value if value > 0 else default


def llm_completion_options(
    config: Mapping[str, Any] | None,
    budget_key: str,
    default_budget: int,
    *,
    timeout: float | None = None,
    effort_key: str = "LLM_REASONING_EFFORT",
) -> dict[str, Any]:
    """Build the one shared request contract used by all LLM callers.

    `max_completion_tokens` is intentional: reasoning tokens and final answer
    tokens share the completion budget for reasoning-capable models.
    """

    effort = str(
        (config or {}).get(effort_key)
        or (config or {}).get("LLM_REASONING_EFFORT")
        or "xhigh"
    ).strip()
    options: dict[str, Any] = {
        "reasoning_effort": effort or "xhigh",
        "max_completion_tokens": _positive_int(config, budget_key, default_budget),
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
    if text:
        return text

    finish_reason = getattr(choice, "finish_reason", None)
    raise LLMResponseError(
        f"LLM final content is empty (finish_reason={finish_reason!s})"
    )
