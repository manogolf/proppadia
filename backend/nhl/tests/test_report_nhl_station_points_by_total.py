"""6.5 Unders test report: posted-total banding and the baseline/test split."""
import unittest
from unittest import mock

import pandas as pd

from backend.nhl.scripts import report_nhl_station_points_by_total as rep


class StationPointsByTotalTests(unittest.TestCase):
    def test_bands_on_the_posted_line_and_splits_at_the_test_start(self):
        bets = pd.DataFrame({
            "slate": ["2026-12-04", "2026-12-05", "2026-12-05", "2026-12-06"],
            "Home": ["A", "A", "C", "E"], "Away": ["B", "B", "D", "F"],
            "side": ["Under"] * 4, "Grade": ["L", "W", "L", "W"], "Amount": [10.0] * 4, "pl": [-10, 7, -10, 7]})
        lines = pd.DataFrame({"game_date": ["2026-12-04", "2026-12-05", "2026-12-05"], "home": ["A", "A", "C"],
                              "away": ["B", "B", "D"], "total_line": [6.5, 6.5, 6.0], "game_total": [6.6, 6.6, 6.3]})
        with mock.patch.object(rep, "station_points", return_value=bets), \
                mock.patch.object(rep, "game_totals", return_value=lines):
            d = rep.build()
        # 6.0 line with an Over lean (6.3 adjusted) stays "6.0 or less": the rule reads the posted line.
        self.assertEqual(d.total.tolist(), ["6.5+", "6.5+", "6.0 or less", "no line"])
        self.assertEqual(d.period.tolist(), ["baseline to 2026-12-05"] + ["test from 2026-12-05"] * 3)
        s = rep.summary(d[d.period.str.startswith("test")])
        self.assertEqual((s.bets, s.W, s.pl), (3, 2, 4))

    def test_a_team_spelled_two_ways_still_matches(self):
        bets = pd.DataFrame({"slate": ["2026-12-13"], "Home": ["St. Louis Blues"], "Away": ["Tampa Bay Lightning"],
                             "side": ["Under"], "Grade": ["W"], "Amount": [10.0], "pl": [9.9]})
        lines = pd.DataFrame({"game_date": ["2026-12-13"], "home": ["St Louis Blues"], "away": ["Tampa Bay Lightning"],
                              "total_line": [6.5], "game_total": [6.5]})
        with mock.patch.object(rep, "station_points", return_value=bets), \
                mock.patch.object(rep, "game_totals", return_value=lines):
            self.assertEqual(rep.build().total.tolist(), ["6.5+"])


if __name__ == "__main__":
    unittest.main()
