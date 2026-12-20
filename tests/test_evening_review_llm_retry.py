import logging
import unittest
from types import SimpleNamespace
from unittest.mock import patch

import evening_review


class _FakeCompletions:
    def __init__(self, outcomes):
        self._outcomes = list(outcomes)
        self.calls = []

    def create(self, **kwargs):
        self.calls.append(kwargs)
        outcome = self._outcomes.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        return SimpleNamespace(
            choices=[
                SimpleNamespace(
                    message=SimpleNamespace(content=outcome),
                )
            ]
        )


class _FakeClient:
    def __init__(self, outcomes):
        self.chat = SimpleNamespace(completions=_FakeCompletions(outcomes))


class _StatusError(RuntimeError):
    def __init__(self, status_code, message):
        super().__init__(message)
        self.status_code = status_code


class EveningReviewLlmRetryTests(unittest.TestCase):
    def test_calibrated_runtime_budgets_preserve_headroom(self):
        self.assertEqual(evening_review.LLM_REQUEST_TIMEOUT_SECONDS, 1200.0)
        self.assertEqual(evening_review.DEFAULT_EVENING_MAX_RUNTIME_SEC, 6000)

    def test_retry_uses_the_same_model(self):
        client = _FakeClient([TimeoutError("primary timeout"), "retry ok"])

        with (
            patch.object(evening_review.random, "uniform", return_value=0.5),
            patch.object(evening_review.time, "sleep", return_value=None) as sleep,
        ):
            result = evening_review.call_llm(
                client,
                "best-model",
                "prompt",
                logging.getLogger("test_evening_review_llm_retry"),
            )

        self.assertEqual(result, "retry ok")
        self.assertEqual(
            [call["model"] for call in client.chat.completions.calls],
            ["best-model", "best-model"],
        )
        self.assertGreaterEqual(sleep.call_args.args[0], 65.0)

    def test_502_waits_through_proxy_cooldown(self):
        client = _FakeClient([_StatusError(502, "server_is_overloaded"), "retry ok"])

        with (
            patch.object(evening_review.random, "uniform", return_value=0.5),
            patch.object(evening_review.time, "sleep", return_value=None) as sleep,
        ):
            result = evening_review.call_llm(
                client,
                "best-model",
                "prompt",
                logging.getLogger("test_evening_review_llm_retry"),
            )

        self.assertEqual(result, "retry ok")
        self.assertEqual(sleep.call_args.args[0], 65.5)

    def test_repeated_502_uses_extended_same_model_backoff(self):
        client = _FakeClient(
            [
                _StatusError(502, "server_is_overloaded"),
                _StatusError(502, "server_is_overloaded"),
                "retry ok",
            ]
        )

        with (
            patch.object(evening_review.random, "uniform", return_value=0.5),
            patch.object(evening_review.time, "sleep", return_value=None) as sleep,
        ):
            result = evening_review.call_llm(
                client,
                "best-model",
                "prompt",
                logging.getLogger("test_evening_review_llm_retry"),
            )

        self.assertEqual(result, "retry ok")
        self.assertEqual(
            [call["model"] for call in client.chat.completions.calls],
            ["best-model", "best-model", "best-model"],
        )
        self.assertEqual(
            [call.args[0] for call in sleep.call_args_list],
            [65.5, 300.5],
        )

    def test_non_transient_error_keeps_short_retry(self):
        client = _FakeClient([ValueError("malformed response"), "retry ok"])

        with (
            patch.object(evening_review.random, "uniform", return_value=0.5),
            patch.object(evening_review.time, "sleep", return_value=None) as sleep,
        ):
            result = evening_review.call_llm(
                client,
                "best-model",
                "prompt",
                logging.getLogger("test_evening_review_llm_retry"),
            )

        self.assertEqual(result, "retry ok")
        self.assertEqual(sleep.call_args.args[0], 8.5)


if __name__ == "__main__":
    unittest.main()
