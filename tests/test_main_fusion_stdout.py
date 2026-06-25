import sys
import unittest


class _BrokenStdout:
    def write(self, _text):
        raise BrokenPipeError("closed stdout")

    def flush(self):
        raise BrokenPipeError("closed stdout")


class MainFusionStdoutTests(unittest.TestCase):
    def test_safe_print_ignores_broken_stdout(self):
        import main_fusion

        original_stdout = sys.stdout
        broken_stdout = _BrokenStdout()
        replacement_stdout = None
        try:
            sys.stdout = broken_stdout
            main_fusion.print("TASK_RESULT_REPORT=/tmp/report.md")
            self.assertIsNot(sys.stdout, broken_stdout)
            replacement_stdout = sys.stdout
        finally:
            sys.stdout = original_stdout
            if replacement_stdout is not None and replacement_stdout is not original_stdout:
                try:
                    replacement_stdout.close()
                except Exception:
                    pass


if __name__ == "__main__":
    unittest.main()
