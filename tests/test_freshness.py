"""データの古さの確かめ（scripts/check_freshness.py）の、欠けた取引日の数え方。DB は使わない。"""

from __future__ import annotations

import sys
import unittest
from datetime import date
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

from check_freshness import MISSED_LIMIT, missed_market_days  # noqa: E402


def count(latest: str, today: str) -> int:
    return len(missed_market_days(date.fromisoformat(latest), date.fromisoformat(today)))


class MissedMarketDaysTest(unittest.TestCase):
    def test_today_is_in(self) -> None:
        self.assertEqual(count("2026-12-03", "2026-12-03"), 0)

    def test_wednesday_and_sunday_are_not_market_days(self) -> None:
        # 火曜の次は木曜、土曜の次は月曜
        self.assertEqual(count("2026-12-01", "2026-12-02"), 0)
        self.assertEqual(count("2026-12-05", "2026-12-06"), 0)
        self.assertEqual(count("2026-12-01", "2026-12-03"), 1)

    def test_past_closures_do_not_alert(self) -> None:
        # 2026 年の旧盆（8/6 木 → 8/10 月）と、8 月末（8/25 火 → 8/29 土）。どちらも欠けたのは 2 日
        self.assertLess(count("2026-08-06", "2026-08-09"), MISSED_LIMIT)
        self.assertLess(count("2026-08-25", "2026-08-28"), MISSED_LIMIT)

    def test_three_missed_days_alert(self) -> None:
        # 月曜から取り込めなくなると、木曜の夕方に鳴る（月・火・木）
        self.assertEqual(count("2026-11-28", "2026-12-02"), 2)
        self.assertEqual(count("2026-11-28", "2026-12-03"), MISSED_LIMIT)


if __name__ == "__main__":
    unittest.main()
