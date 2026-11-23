"""Paper-maker replay (P2.65): fill rule and replay accounting (no network)."""
import unittest

import numpy as np
import pandas as pd

from backend.nhl.scripts import research_nhl_novig_paper_maker as pm

H = 3600_000


class PaperMakerTest(unittest.TestCase):
    def test_only_takers_who_paid_more_than_our_offer_fill_us(self):
        # our offer to Under takers is 0.48; a taker at 0.48 is at our level (behind the queue), 0.50 crosses us
        self.assertEqual(pm.fill(0.48, np.array([0.47, 0.48, 0.50, 0.55]), np.array([40, 40, 30, 200]), 100), 100)
        self.assertEqual(pm.fill(0.48, np.array([0.47, 0.48, 0.50]), np.array([40, 40, 30]), 100), 30)
        self.assertEqual(pm.fill(0.48, np.array([]), np.array([]), 100), 0)

    def test_replay_prices_from_novig_before_posting_and_scores_the_result(self):
        start = 10 * H
        o = pd.DataFrame({"market_id": ["m", "m"], "market_type": ["POINTS"] * 2, "strike": [0.5] * 2,
                          "outcome_id": ["ov", "un"], "side": ["Over", "Under"], "status": ["WIN", "LOSS"],
                          "starts_ts": [start] * 2})
        t = pd.DataFrame({"outcome_id": ["ov", "un", "un", "ov"],
                          "ts": [start - 5 * H, start - 4 * H, start - 2 * H, start + H],   # last one is live: ignored
                          "price": [0.505, 0.505, 0.52, 0.9], "qty": [10, 10, 60, 500]}).sort_values("ts")
        r = pm.replay(o, t, post_hours=3, cancel_hours=0, margins=[0.0], size=100)
        over = r[r.side == "Over"].iloc[0]
        self.assertAlmostEqual(over.fair_over, 0.5)
        self.assertEqual(over.filled, 60)              # the Under taker at 0.52 crossed our 0.50 offer
        self.assertAlmostEqual(over.stake, 30.0)       # 60 contracts at 0.50
        self.assertEqual(over.payout, 60)              # Over won
        self.assertEqual(r[r.side == "Under"].iloc[0].filled, 0)

    def test_rebalancing_moves_the_line_after_a_fill(self):
        start = 10 * H
        o = pd.DataFrame({"market_id": ["m", "m"], "market_type": ["POINTS"] * 2, "strike": [0.5] * 2,
                          "outcome_id": ["ov", "un"], "side": ["Over", "Under"], "status": ["WIN", "LOSS"],
                          "starts_ts": [start] * 2})
        # fair 0.50, margin 0.01: Over bid 0.49, Under bid 0.49 (an Over taker must pay > 0.51 to hit it)
        t = pd.DataFrame({"outcome_id": ["ov", "un", "un", "ov"], "ts": [start - 5 * H, start - 4 * H, start - 2 * H, start - H],
                          "price": [0.505, 0.505, 0.52, 0.505], "qty": [10, 10, 100, 100]}).sort_values("ts")
        static = pm.replay_rebalanced(o, t, post_hours=3, cancel_hours=0, margin=0.01, size=100, shift=0.0).set_index("side")
        moved = pm.replay_rebalanced(o, t, post_hours=3, cancel_hours=0, margin=0.01, size=100, shift=0.02).set_index("side")
        self.assertEqual((static.loc["Over", "filled"], static.loc["Under", "filled"]), (100, 0))
        # after the full Over fill the line drops 2 points: Under bid 0.51, so the Over taker at 0.505 > 0.49 now hits it
        self.assertEqual((moved.loc["Over", "filled"], moved.loc["Under", "filled"]), (100, 100))
        self.assertAlmostEqual(moved.loc["Under", "stake"], 51.0)
        base = pm.replay(o, t, post_hours=3, cancel_hours=0, margins=[0.01], size=100).set_index("side")
        self.assertEqual(list(base.filled), list(static.filled))   # shift 0 is the static replay


if __name__ == "__main__":
    unittest.main()
