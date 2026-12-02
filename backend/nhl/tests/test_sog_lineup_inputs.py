import unittest

import numpy as np
import pandas as pd

from backend.nhl import sog_lineup_inputs as li


def shifts(game, team, spans):
    return pd.DataFrame([(game, p, team, a, b) for p, a, b in spans], columns=["game_id", "player_id", "team_id", "start", "end"])


class LinemateTests(unittest.TestCase):
    def test_top_two_teammates_by_shared_seconds(self):
        s = shifts(1, 10, [(1, 0, 100), (2, 0, 90), (3, 50, 100), (4, 100, 200)])
        lm = li.linemates(s).set_index("player_id")
        self.assertEqual((lm.loc[1, "lm1"], lm.loc[1, "lm2"]), (2, 3))
        self.assertEqual(lm.loc[1, "secs"], 100)


class AddLineupTests(unittest.TestCase):
    def frame(self):
        rows = []
        for g, d in ((1, "2026-10-01"), (2, "2026-10-03"), (3, "2026-10-05")):
            for p, dfn in ((1, 0), (2, 0), (3, 0), (4, 1), (5, 1), (6, 1)):
                rows.append({"game_id": g, "player_id": p, "game_date": pd.Timestamp(d), "is_home": int(p <= 3),
                             "home_team_id": 10, "away_team_id": 20, "is_defense": dfn, "sog60_10": float(p),
                             "toi_avg_10": 20.0 - p, "ev_sog60": 1.0, "pp_sog60": 0.0, "missed60": 1.0, "blocked60": 0.0,
                             "cf60": 10.0, "ca60": float(p)})
        return pd.DataFrame(rows)

    def test_inputs_come_from_the_previous_game_only(self):
        lm = pd.DataFrame([(g, 10 if p <= 3 else 20, p, *{1: (2, 3), 2: (1, 3), 3: (1, 2), 4: (5, 6), 5: (4, 6), 6: (4, 5)}[p], 1000 - p)
                           for g in (1, 2) for p in range(1, 7)], columns=["game_id", "team_id", "player_id", "lm1", "lm2", "secs"])
        out = li.add_lineup(self.frame(), lm).set_index(["game_id", "player_id"])
        self.assertTrue(np.isnan(out.loc[(1, 1), "lm_sog60"]))              # no previous game
        self.assertEqual(out.loc[(2, 1), "lm_sog60"], 2.5)                  # mates 2 and 3
        self.assertEqual(out.loc[(2, 1), "lm_present"], 2)
        self.assertTrue(np.isnan(out.loc[(2, 1), "lm_stable"]))             # needs two previous games
        self.assertEqual(out.loc[(3, 1), "lm_stable"], 2)
        self.assertEqual(out.loc[(3, 1), "att_share"], 0.2)
        self.assertEqual(out.loc[(3, 1), "opp_top_d_ca60"], 4.5)            # opponents' top two D by toi_avg_10: 4 and 5
        self.assertEqual(out.loc[(3, 1), "opp_depth_d_ca60"], 6.0)


if __name__ == "__main__":
    unittest.main()
