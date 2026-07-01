import logging
import unittest
from unittest.mock import patch

import pandas as pd

import evening_review


class EveningReviewIndexFallbackTests(unittest.TestCase):
    def test_collect_index_data_switches_to_tencent_before_em_after_sina_failure(self) -> None:
        calls: list[str] = []
        tencent_text = (
            'v_s_sh000001="1~上证指数~000001~3000.00~24.00~0.80~1~40000000~~0~ZS~";\n'
            'v_s_sz399001="51~深证成指~399001~10000.00~120.00~1.20~1~60000000~~0~ZS~";\n'
            'v_s_sz399006="51~创业板指~399006~2000.00~-10.00~-0.50~1~10000000~~0~ZS~";\n'
        )

        class FakeResponse:
            def __init__(self, text: str) -> None:
                self.content = text.encode("gb18030")

            def raise_for_status(self) -> None:
                return None

        def fake_retry_fetch(step, source, logger, fetcher, retries=2, timeout_seconds=None):
            calls.append(source)
            if source == "index_sina":
                raise RuntimeError("sina unavailable")
            return fetcher()

        with (
            patch.object(evening_review, "retry_fetch", side_effect=fake_retry_fetch),
            patch.object(evening_review.httpx, "get", return_value=FakeResponse(tencent_text)),
        ):
            result = evening_review.collect_index_data(logging.getLogger("test_index_fallback"))

        self.assertEqual(calls, ["index_sina", "index_tencent"])
        self.assertEqual(result["source"], "index_tencent")
        self.assertEqual(result["indices"]["SH000001"]["price"], 3000.0)
        self.assertEqual(result["indices"]["SH000001"]["amount"], 400000000000.0)
        self.assertEqual(result["turnover_total"], 1000000000000.0)

    def test_collect_index_data_uses_em_only_after_tencent_failure(self) -> None:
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
            if source == "index_tencent":
                raise RuntimeError("tencent unavailable")
            return em_df

        with patch.object(evening_review, "retry_fetch", side_effect=fake_retry_fetch):
            result = evening_review.collect_index_data(logging.getLogger("test_index_fallback"))

        self.assertEqual(calls, ["index_sina", "index_tencent", "index_em"])
        self.assertEqual(result["source"], "index_em")
        self.assertEqual(result["indices"]["SH000001"]["price"], 3000.0)
        self.assertEqual(result["turnover_total"], 10000.0)


if __name__ == "__main__":
    unittest.main()
