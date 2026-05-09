from __future__ import annotations

import re

SCHEMA_VERSION = 1  # UNCALIBRATED engineering schema version.
TIMESTAMP_TIMESPEC = "seconds"  # UNCALIBRATED engineering timestamp precision.

ROLE_KEYS = (
    "capacity_core",
    "trend_anchor",
    "elastic_leader",
    "second_wave",
    "catalyst",
    "emotion_dragon",
    "avoid_late_stage",
)
PROMOTED_ROLE_KEYS = tuple(role for role in ROLE_KEYS if role != "avoid_late_stage")

LOOKBACK_DAYS = 90  # DATA-BACKED: enough calendar days for 40 trading days with holiday buffer.
MAX_CONCEPTS_FOR_ROLE_BOOK = 15  # DATA-BACKED: matches existing theme registry tracked boundary.
MAX_STOCKS_PER_CONCEPT = 5  # DATA-BACKED: production concept payload p50/p75/p90/max=5.
MAX_HISTORY_CODES = 160  # DATA-BACKED: bounded from current concept fanout and 5400s runner budget.
MAX_PROMPT_ROLE_ITEMS = 80  # DATA-BACKED: covers 邢者 P90 density while bounding prompt size.
MAX_TEXT_FIELD_CHARS = 80  # UNCALIBRATED security cap.
MAX_REASON_ITEMS = 3  # UNCALIBRATED security cap.
MAX_SOURCE_BRANCH_ITEMS = 3  # UNCALIBRATED security cap.
MAX_FEATURE_KEYS = 16  # UNCALIBRATED engineering cap.

CODE_PATTERNS = (
    re.compile(r"^(?P<code>[0-9]{6})$"),
    re.compile(r"^(?P<code>[0-9]{6})\.(SH|SZ|BJ)$", re.IGNORECASE),
    re.compile(r"^(SH|SZ|BJ)(?P<code>[0-9]{6})$", re.IGNORECASE),
)

FEATURE_PRE20_MIN = 7.78  # DATA-BACKED: 邢者 2026 P10.
FEATURE_PRE20_MAX = 83.58  # DATA-BACKED: 邢者 2026 P90.
FEATURE_POS40_MIN = 65.39  # DATA-BACKED: 邢者 2026 P10.
FEATURE_TURNOVER_YI_MIN = 14.81  # DATA-BACKED: 邢者 2026 P10.
LATE_STAGE_PRE20_P90 = 83.58  # DATA-BACKED: 邢者 2026 P90.
LATE_STAGE_PRE40_P90 = 118.13  # DATA-BACKED: 邢者 2026 P90.

MIN_FEATURE_ROWS = 10  # DATA-BACKED: below 邢者 P10 article density 17.2.
MIN_FORWARD_ROWS = 10  # DATA-BACKED: same sample floor as feature gates.
FORWARD_R5_MEDIAN_MIN = 0.0  # DATA-BACKED safety floor.
FORWARD_R10_MEDIAN_MIN = 0.0  # DATA-BACKED safety floor.
FORWARD_R5_WIN_MIN = 0.50  # DATA-BACKED safety floor.
FORWARD_R10_WIN_MIN = 0.50  # DATA-BACKED safety floor.
FORWARD_MAX_DRAWDOWN_MEDIAN_FLOOR = -10.38  # DATA-BACKED: 邢者 post-window min median.
ROLE_MIN_EFFECTIVE_PRIMARY_ROLES = 3  # UNCALIBRATED distribution gate.
ROLE_MAX_BUCKET_SHARE = 0.60  # UNCALIBRATED distribution gate.
NON_EMOTION_PRIMARY_SHARE_MIN = 0.50  # UNCALIBRATED distribution gate.
REPLAY_MIN_DATES = 10  # DATA-BACKED: production has enough historical reports.
