import logging
import time
import unittest

import evening_review


class EveningReviewFetchTimeoutTests(unittest.TestCase):
    def test_retry_fetch_bounds_hanging_fetcher(self) -> None:
        logger = logging.getLogger("test_evening_review_fetch_timeout")

        started_at = time.monotonic()
        with self.assertRaises(RuntimeError) as raised:
            evening_review.retry_fetch(
                "unit_fetch",
                "unit_timeout",
                logger,
                lambda: time.sleep(5),
                retries=1,
                timeout_seconds=0.25,
            )
        elapsed = time.monotonic() - started_at

        self.assertLess(elapsed, 1.25)
        self.assertIn("timed out", str(raised.exception))


if __name__ == "__main__":
    unittest.main()
