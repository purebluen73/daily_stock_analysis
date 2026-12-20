import unittest
from unittest.mock import patch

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


if __name__ == "__main__":
    unittest.main()
