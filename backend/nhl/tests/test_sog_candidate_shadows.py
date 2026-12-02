"""SOG candidate shadows (P2.60): V2 inputs plus the PP unit and morning game lines."""
import tempfile
import unittest
from pathlib import Path

import numpy as np
import pandas as pd

from backend.nhl import sog_candidate_shadows as sh
from backend.nhl.sog_hgb_features import FEATURES

TMP = Path(__file__).resolve().parents[3] / "tmp"


class FakeModel:
    def predict(self, x):
        return np.full(len(x), 2.0)


def features(rows):
    """rows: (game_id, player_id, is_home, toi_avg_10 or None, hgb_expected_sog)."""
    out = []
    for g, p, home, toi, lam in rows:
        r = {f"feature_{c}": 1.0 for c in FEATURES}
        r.update({"game_id": g, "player_id": p, "feature_is_home": home, "feature_toi_avg_10": toi,
                  "formula_expected_sog": lam, "hgb_expected_sog": lam,
                  "poisson_source": "hgb_count" if toi is not None else "formula_fallback"})
        out.append(r)
    return pd.DataFrame(out)


class CaptureTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(tempfile.mkdtemp(dir=TMP))
        self.run = self.root / "runs" / "nhldaily_20261121T134500Z_x"
        self.run.mkdir(parents=True)
        self.cap = (self.root / "points/season=2026/slate_date=2026-11-21/run_id=nhldaily_20261121T134500Z_x"
                    / "phase=EARLY/captured_at=20261121T134800Z")
        self.cap.mkdir(parents=True)
        features([(7, 1, 1, 15.0, 1.5), (7, 2, 0, 15.0, 2.5), (7, 3, 0, None, 0.8)]).to_csv(
            self.run / "sog_hgb_features.csv", index=False)
        pd.DataFrame({"game_id": [7, 7, 7], "player_id": [1, 2, 3], "home_team_id": [68] * 3,
                      "away_team_id": [23] * 3}).to_csv(self.cap / "source_input_00_canonical_slate.csv", index=False)
        pd.DataFrame({"game_id": [5, 5], "player_id": [1, 2], "game_date": ["2026-11-19"] * 2, "team_id": [68, 23],
                      "pp_toi_minutes": [2.0, 0.0]}).to_csv(self.cap / "source_input_02_official_skater_logs.csv",
                                                             index=False)

    def test_team_follows_is_home_and_pp_unit_is_strictly_prior(self):
        frame, meta = sh.capture_inputs(self.run, self.cap, "2026-11-21", now=pd.Timestamp("2026-11-21T00:00Z"))
        f = frame.set_index("player_id")
        self.assertEqual((f.loc[1, "team_id"], f.loc[2, "team_id"]), (68, 23))
        self.assertEqual((f.loc[1, "pp1_last_game"], f.loc[2, "pp_rank_last_game"]), (1.0, 10.0))
        self.assertTrue(np.isnan(f.loc[3, "pp1_last_game"]) or f.loc[3, "pp1_last_game"] in (0.0, 1.0))
        self.assertEqual(meta["games"], 1)

    def test_ineligible_rows_keep_production_and_eligible_rows_use_the_arm(self):
        frame, _ = sh.capture_inputs(self.run, self.cap, "2026-11-21", now=pd.Timestamp("2026-11-21T00:00Z"))
        out = sh.score(frame, FakeModel(), FEATURES + sh.PPU).set_index("player_id")
        self.assertEqual(out.loc[1, "expected_sog"], 2.0)
        self.assertEqual(out.loc[3, "expected_sog"], 0.8)          # no recent TOI: formula fallback, as V2
        self.assertFalse(out.loc[3, "eligible"])
        self.assertGreater(out.loc[1, "p_over_1_5"], out.loc[1, "p_over_2_5"])

    def test_missing_v2_features_skip_the_run(self):
        (self.run / "sog_hgb_features.csv").unlink()
        r = sh.score_run(self.cap, "2026-11-21", runs_root=self.root / "runs", output_root=self.root / "out")
        self.assertEqual(r["status"], "SKIPPED_NO_V2_FEATURES")


class CardTests(unittest.TestCase):
    def frame(self):
        # team 68: players 1-4; team 23: players 5-6 (no projection)
        return pd.DataFrame({"game_id": [7] * 6, "player_id": [1, 2, 3, 4, 5, 6], "team_id": [68, 68, 68, 68, 23, 23],
                             "sog60_20": [9.0, 6.0, 3.0, 4.0, 5.0, 5.0]})

    def lineups(self):
        return pd.DataFrame({"team_code": ["AAA"] * 5, "player_id": [1, 2, 3, 1, 2],
                             "unit": ["F1", "F1", "F1", "PP1", "PP1"]})

    def test_card_from_a_projected_lineup(self):
        out = sh.card_inputs(self.frame(), self.lineups()).set_index("player_id")
        self.assertEqual(list(out.loc[[1, 2, 3, 4], "pp1_start"]), [1.0, 1.0, 0.0, 0.0])
        self.assertEqual(out.loc[1, "unit_no_start"], 1.0)
        self.assertAlmostEqual(out.loc[1, "mate_sog60_start"], 4.5)   # linemates 2 and 3: (6 + 3) / 2
        self.assertTrue(np.isnan(out.loc[4, "unit_no_start"]))          # projected team, not on a line
        self.assertTrue(np.isnan(out.loc[5, "pp1_start"]))              # team without a projection

    def test_latest_dailyfaceoff_capture_at_or_before_the_run(self):
        root = Path(tempfile.mkdtemp(dir=TMP))
        for stamp in ("20261122T134500Z", "20261122T163000Z", "20261122T193000Z"):
            d = root / "season=2026/slate_date=2026-11-22" / f"observation={stamp}"
            d.mkdir(parents=True)
            self.lineups().to_csv(d / "lineups.csv", index=False)
        old, sh.DFO_ROOT = sh.DFO_ROOT, root
        try:
            got = sh.dailyfaceoff_observation("2026-11-22", pd.Timestamp("2026-11-22T17:00Z"))
            self.assertEqual(got.name, "observation=20261122T163000Z")
            self.assertIsNone(sh.dailyfaceoff_observation("2026-11-22", pd.Timestamp("2026-11-22T10:00Z")))
        finally:
            sh.DFO_ROOT = old


class MemoryRoleLiveTests(unittest.TestCase):
    """The live path joins the frozen earlier seasons to this season's logs and never sees the slate (P2.74)."""

    def log(self, game, day, toi=10.0, sog=2, pid=1):
        return dict(player_id=pid, game_id=game, game_date=day, toi_minutes=toi, pp_toi_minutes=1.0, shots_on_goal=sog)

    def test_history_and_current_logs_are_joined_and_the_slate_day_is_excluded(self):
        hist = pd.DataFrame([self.log(2025020001, "2026-04-01", sog=4)])
        cur = pd.DataFrame([self.log(2026020001, "2026-10-05", toi=20.0, sog=1), self.log(2026010001, "2026-09-25", sog=9),
                            self.log(2026020009, "2026-10-08", sog=9)])            # preseason and slate-day games ignored
        t = pd.DataFrame({"game_id": [2026020009], "player_id": [1], "game_date": ["2026-10-08"]})
        out = sh.target_inputs(t, hist, cur).iloc[0]
        self.assertEqual((out.toi_last1, out.toi_last3), (20.0, 15.0))
        self.assertTrue(out.sog60_hl10 > 0)
        new = pd.DataFrame({"game_id": [2026020009], "player_id": [7], "game_date": ["2026-10-08"]})
        self.assertTrue(sh.target_inputs(new, hist, cur)[sh.MEM_ROLE].isna().all(axis=None))   # no NHL history


class ArmTests(unittest.TestCase):
    def test_a_retired_arm_runs_to_its_last_slate_and_the_others_continue(self):
        self.assertFalse(sh.runs_on("SOG_CARD_TOT", "2026-11-22"))      # before its first slate
        self.assertTrue(sh.runs_on("SOG_CARD_TOT", "2026-12-01"))
        self.assertFalse(sh.runs_on("SOG_CARD_TOT", "2026-12-02"))
        self.assertTrue(all(sh.runs_on(n, "2026-12-02") for n in ("SOG_PPU", "SOG_TOT_PPU", "SOG_MEM_ROLE")))
        self.assertFalse(sh.runs_on("SOG_MR_LINEUP", "2026-12-01"))
        self.assertTrue(sh.runs_on("SOG_MR_LINEUP", "2026-12-02"))
        self.assertFalse(sh.runs_on("SOG_MR_LINEUP_OUT", "2026-12-01"))
        self.assertTrue(sh.runs_on("SOG_MR_LINEUP_OUT", "2026-12-02"))

    def test_retrospective_scores_every_current_arm_on_any_slate_but_not_retired_ones(self):
        self.assertTrue(all(sh.runs_on(n, "2026-10-25", retrospective=True)
                            for n in ("SOG_PPU", "SOG_TOT_PPU", "SOG_MEM_ROLE", "SOG_MR_LINEUP", "SOG_MR_LINEUP_OUT")))
        self.assertFalse(sh.runs_on("SOG_CARD_TOT", "2026-11-25", retrospective=True))
        self.assertNotEqual(sh.RETRO_OUTPUT_ROOT, sh.OUTPUT_ROOT)

    def test_frozen_arms_match_their_contracts(self):
        self.assertEqual([a.name for a in sh.arms()], ["arm=SOG_CARD_TOT", "arm=SOG_MEM_ROLE", "arm=SOG_MR_LINEUP", "arm=SOG_MR_LINEUP_OUT", "arm=SOG_PPU", "arm=SOG_TOT_PPU"])
        for a in sh.arms():
            contract, _ = sh.load_arm(a)
            name = a.name.split("=", 1)[1]
            self.assertEqual(contract["feature_columns"], FEATURES + sh.ARM_INPUTS[name])
            self.assertEqual(contract["calibration_layer"], "NONE")
            self.assertTrue(contract["production_reference"]["refit_reproduces_production"])
            self.assertEqual(contract["live_parity"]["pp_rank_last_game_equal_share"], 1.0)


if __name__ == "__main__":
    unittest.main()
