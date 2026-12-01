"""SOG memory and role inputs use only earlier games (NHL Backlog P2.74)."""
import unittest

import numpy as np
import pandas as pd

from backend.nhl.scripts import research_nhl_sog_memory_role as mr


def rows(shots):
    n = len(shots)
    return pd.DataFrame({"player_id": 1, "game_id": range(n), "game_date": pd.date_range("2026-10-01", periods=n),
                         "toi_minutes": [10.0 + i for i in range(n)], "pp_toi_minutes": [1.0, np.nan] * (n // 2) + [1.0] * (n % 2),
                         "shots_on_goal": shots})


class MemoryRoleTest(unittest.TestCase):
    def test_inputs_do_not_see_the_current_or_later_games(self):
        a, b = mr.add_inputs(rows([1, 2, 3, 4, 5, 6])), mr.add_inputs(rows([1, 2, 3, 9, 9, 9]))
        cols = mr.MEMORY + mr.ROLE
        pd.testing.assert_frame_equal(a[cols].iloc[:4], b[cols].iloc[:4])     # game index 3 uses games 0-2 only
        self.assertTrue(a[cols].iloc[0].isna().all())
        self.assertFalse(np.isclose(a.sog60_hl10.iloc[4], b.sog60_hl10.iloc[4]))

    def test_first_prior_game_and_role_values(self):
        f = mr.add_inputs(rows([1, 2, 3, 4]))
        self.assertAlmostEqual(f.sog60_hl30.iloc[1], 1 / 10 * 60)
        self.assertEqual((f.toi_last1.iloc[3], f.pp_last1.iloc[2]), (12.0, 0.0))      # a missing PP time counts as 0
        self.assertAlmostEqual(f.toi_last3.iloc[3], 11.0)


if __name__ == "__main__":
    unittest.main()
