import unittest
from threading import Event
from unittest.mock import patch

import pandas as pd
import requests

import data_fetcher


class FakeResponse:
    text = 'var hq_str_bj920821="则成电子,15.990,15.950";'
    encoding = ""

    def raise_for_status(self) -> None:
        return None


class DataFetcherBeijingTests(unittest.TestCase):
    def test_sina_stock_name_uses_bj_prefix_for_920_codes(self) -> None:
        with patch("data_fetcher.requests.get", return_value=FakeResponse()) as get:
            name = data_fetcher._get_stock_name_from_sina("920821")

        self.assertEqual(name, "则成电子")
        self.assertEqual(get.call_args.args[0], "https://hq.sinajs.cn/list=bj920821")


    def test_stock_name_falls_back_to_tencent_before_individual_info(self) -> None:
        quote = requests.Response()
        quote.status_code = 200
        quote._content = 'v_bj920821="51~则成电子~920821~15.99";'.encode("gb18030")
        with (
            patch("data_fetcher.requests.get", side_effect=[FakeResponseWithEmptyName(), quote]) as get,
            patch.object(data_fetcher, "_get_stock_name_from_individual_info") as individual_info,
        ):
            name = data_fetcher._get_stock_name_cache("920821", 1)

        self.assertEqual(name, "则成电子")
        self.assertEqual(get.call_args.args[0], "https://qt.gtimg.cn/q=bj920821")
        self.assertEqual(get.call_args.kwargs["timeout"], (3, 8))
        individual_info.assert_not_called()

    def test_stock_name_individual_info_attempts_twice_after_missing_quotes(self) -> None:
        with (
            patch("data_fetcher.requests.get", return_value=FakeResponseWithEmptyName()),
            patch.object(data_fetcher.ak, "stock_individual_info_em", side_effect=RuntimeError) as individual_info,
            patch.object(data_fetcher.time, "sleep"),
        ):
            name = data_fetcher._get_stock_name_cache("920821", 2)

        self.assertEqual(name, "920821")
        self.assertEqual(individual_info.call_count, 2)


class FakeResponseWithEmptyName(FakeResponse):
    text = 'var hq_str_bj920821="";'


class HotConceptFallbackTests(unittest.TestCase):
    def test_eastmoney_failure_uses_evening_concepts_with_one_attempt(self) -> None:
        with (
            patch.object(data_fetcher.ak, "stock_board_concept_name_em", side_effect=RuntimeError) as em,
            patch.object(data_fetcher.ak, "stock_board_industry_summary_ths") as ths,
            patch.object(data_fetcher.time, "sleep"),
        ):
            result = data_fetcher.get_hot_concepts_analysis(0, ["晚间样本概念"])

        self.assertIn("晚间样本概念", result)
        em.assert_called_once_with()
        ths.assert_not_called()

    def test_slow_eastmoney_cannot_delay_the_industry_fallback(self) -> None:
        release = Event()
        finished = Event()

        def blocked_concepts():
            try:
                release.wait(2)
                raise RuntimeError("offline fixture")
            finally:
                finished.set()

        def fetch_industries():
            self.assertFalse(finished.is_set())
            release.set()
            return pd.DataFrame({"板块": ["样本行业"], "涨跌幅": [1.0]})

        try:
            with (
                patch.object(data_fetcher.ak, "stock_board_concept_name_em", side_effect=blocked_concepts) as em,
                patch.object(data_fetcher.ak, "stock_board_industry_summary_ths", side_effect=fetch_industries),
                patch.object(data_fetcher, "HOT_CONCEPT_EM_TIMEOUT_SECONDS", 0.1, create=True),
                patch.object(data_fetcher.time, "sleep"),
            ):
                result = data_fetcher.get_hot_concepts_analysis(0)
            em.assert_called_once_with()
            self.assertIn("样本行业", result)
            self.assertTrue(finished.wait(1))
        finally:
            release.set()

    def test_eastmoney_failure_uses_top_four_ths_industries_without_backoff(self) -> None:
        industries = pd.DataFrame({"板块": ["行业一", "行业二", "行业三", "行业四", "行业五"],
                                   "涨跌幅": [2.0, -0.5, 1.0, 0.0, 3.0]})
        with (
            patch.object(data_fetcher.ak, "stock_board_concept_name_em", side_effect=RuntimeError) as em,
            patch.object(data_fetcher.ak, "stock_board_industry_summary_ths", return_value=industries) as ths,
            patch.object(data_fetcher.time, "sleep") as sleep,
        ):
            result = data_fetcher.get_hot_concepts_analysis(0)

        em.assert_called_once_with()
        ths.assert_called_once_with()
        sleep.assert_not_called()
        self.assertIn("同花顺行业", result)
        self.assertEqual([line.split("**")[1] for line in result.splitlines() if line.startswith("| **")],
                         ["行业五", "行业一", "行业三", "行业四"])


if __name__ == "__main__":
    unittest.main()
