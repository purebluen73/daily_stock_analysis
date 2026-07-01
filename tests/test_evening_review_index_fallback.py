import logging
import unittest
from unittest.mock import patch

import pandas as pd

import evening_review


class EveningReviewIndexFallbackTests(unittest.TestCase):
    def test_collect_index_data_switches_to_em_after_sina_failure(self) -> None:
        calls: list[str] = []
        em_df = pd.DataFrame(
            [
                {"代码": "000001", "名称": "上证指数", "最新价": 3000.0, "涨跌幅": 0.8, "涨跌额": 24.0, "成交额": 4000.0},
                {"代码": "399001", "名称": "深证成指", "最新价": 10000.0, "涨跌幅": 1.2, "涨跌额": 120.0, "成交额": 6000.0},
            ]
        )

        def fake_retry_fetch(step, source, logger, fetcher, retries=2, timeout_seconds=None):
            calls.append(source)
            if source == "index_sina":
                raise RuntimeError("sina unavailable")
            return em_df

        with patch.object(evening_review, "retry_fetch", side_effect=fake_retry_fetch):
            result = evening_review.collect_index_data(logging.getLogger("test_index_fallback"))

        self.assertEqual(calls, ["index_sina", "index_em"])
        self.assertEqual(result["source"], "index_em")
        self.assertEqual(result["indices"]["SH000001"]["price"], 3000.0)
        self.assertEqual(result["turnover_total"], 10000.0)


if __name__ == "__main__":
    unittest.main()
