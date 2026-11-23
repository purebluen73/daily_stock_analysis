import unittest
from types import SimpleNamespace

from core.llm_runtime import LLMResponseError, extract_chat_message_text, llm_completion_options


class TestLlmRuntime(unittest.TestCase):
    def test_completion_options_use_reasoning_and_total_budget(self):
        options = llm_completion_options(
            {"LLM_REASONING_EFFORT": "xhigh", "TEST_BUDGET": "8000"},
            "TEST_BUDGET",
            4000,
            timeout=120,
        )
        self.assertEqual(options["reasoning_effort"], "xhigh")
        self.assertEqual(options["max_completion_tokens"], 8000)
        self.assertEqual(options["timeout"], 120)

    def test_task_effort_override_is_explicit(self):
        options = llm_completion_options(
            {"LLM_REASONING_EFFORT": "xhigh", "TASK_EFFORT": "high"},
            "TASK_BUDGET",
            4000,
            effort_key="TASK_EFFORT",
        )
        self.assertEqual(options["reasoning_effort"], "high")

    def test_extracts_text_content(self):
        response = SimpleNamespace(
            choices=[SimpleNamespace(message=SimpleNamespace(content=[{"text": '{"ok":true}'}]), finish_reason="stop")]
        )
        self.assertEqual(extract_chat_message_text(response), '{"ok":true}')

    def test_does_not_promote_hidden_reasoning_to_final_output(self):
        response = SimpleNamespace(
            choices=[
                SimpleNamespace(
                    message=SimpleNamespace(content=None, reasoning_content="hidden"),
                    finish_reason="length",
                )
            ]
        )
        with self.assertRaisesRegex(LLMResponseError, "finish_reason=length"):
            extract_chat_message_text(response)


if __name__ == "__main__":
    unittest.main()
