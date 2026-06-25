import unittest

from scripts.quant_herd_daily import determine_signal


class QuantHerdSignalTests(unittest.TestCase):
    def test_repeated_chaos_exit_warning_clears_sticky_holding(self):
        uni = {
            "status": "chaos",
            "passed_count": 12,
            "top1": "688525",
        }

        signal, holding = determine_signal(
            uni,
            scored=[{"code": "688525", "score": 55, "turnover_amount": 224.71}],
            holding=["300666"],
            prev_signal="EXIT_WARNING",
            last_exit={},
            day_index=62,
            cooldown_days=3,
        )

        self.assertEqual(signal, "EXIT_ALL")
        self.assertEqual(holding, [])

    def test_first_chaos_with_holding_keeps_exit_warning(self):
        uni = {
            "status": "chaos",
            "passed_count": 12,
            "top1": "688525",
        }

        signal, holding = determine_signal(
            uni,
            scored=[{"code": "688525", "score": 55, "turnover_amount": 224.71}],
            holding=["300666"],
            prev_signal="HOLD",
            last_exit={},
            day_index=62,
            cooldown_days=3,
        )

        self.assertEqual(signal, "EXIT_WARNING")
        self.assertEqual(holding, ["300666"])

    def test_chaos_without_holding_waits(self):
        uni = {
            "status": "chaos",
            "passed_count": 12,
            "top1": "688525",
        }

        signal, holding = determine_signal(
            uni,
            scored=[{"code": "688525", "score": 55, "turnover_amount": 224.71}],
            holding=[],
            prev_signal="WAIT",
            last_exit={},
            day_index=62,
            cooldown_days=3,
        )

        self.assertEqual(signal, "WAIT")
        self.assertEqual(holding, [])


if __name__ == "__main__":
    unittest.main()
