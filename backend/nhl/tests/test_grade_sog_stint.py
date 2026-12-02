import unittest

import pandas as pd

from backend.nhl.scripts import grade_nhl_sog_candidate_shadows as g


class StintTableTests(unittest.TestCase):
    def test_groups_rules_and_counted_slates(self):
        sides = pd.DataFrame({
            "slate_date": ["2026-12-01", "2026-12-02", "2026-12-02", "2026-12-03", "2026-12-03"],
            "player_id": [1, 1, 2, 3, 1],
            "point": [2.5, 2.5, 2.5, 2.5, 1.5],
            "outcome": ["Under", "Under", "Under", "Over", "Under"],
            "books": "all books",
            "dec": [2.0, 2.0, 1.8, 2.1, 1.9],
            "won": [True, False, True, False, True],
        })
        prior = pd.Series({1: 30, 2: 70}, name="prior_games")
        t = g.stint_table(sides, prior).set_index(["period", "prior_games", "side"])
        self.assertEqual(len(t), 4)  # the 1.5 row is ignored
        self.assertEqual(t.loc[("seen", "1-50", "Under"), "n"], 1)
        a = t.loc[("counted", "1-50", "Under")]
        self.assertEqual((a.rule, a.n, a.roi), ("A back", 1, -1.0))
        self.assertAlmostEqual(t.loc[("counted", "51+", "Under"), "roi"], 0.8)
        self.assertEqual(t.loc[("counted", "0", "Over"), "rule"], "")


if __name__ == "__main__":
    unittest.main()
