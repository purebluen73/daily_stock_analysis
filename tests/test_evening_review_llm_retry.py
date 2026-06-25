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


class EveningReviewLlmRetryTests(unittest.TestCase):
    def test_retry_uses_the_same_model(self):
        client = _FakeClient([TimeoutError("primary timeout"), "retry ok"])

        with patch.object(evening_review.time, "sleep", return_value=None):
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


if __name__ == "__main__":
    unittest.main()
