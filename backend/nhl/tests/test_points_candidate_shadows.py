"""Points candidate shadows (P2.58): PP unit and morning game-line inputs."""
import json
import tempfile
import unittest
from pathlib import Path

import numpy as np
import pandas as pd

from backend.nhl import points_candidate_shadows as sh
from backend.nhl import points_mem_role_lineup as pml


def logs(rows):
    return pd.DataFrame(rows, columns=["game_id", "player_id", "game_date", "team_id", "pp_toi_minutes"])


class PpUnitTests(unittest.TestCase):
    def test_top_five_with_pp_time_are_pp1_and_ties_break_by_player_id(self):
        rows = [(1, p, "2026-11-01", 10, m) for p, m in ((7, 3.0), (6, 3.0), (5, 2.0), (4, 1.0), (3, 1.0), (2, 0.5), (1, 0.0))]
        t = sh.pp_unit_table(logs(rows)).set_index("player_id")
        self.assertEqual(t.loc[6, "pp_rank"], 1.0)        # tie at 3.0: lower player_id first
        self.assertEqual(t.loc[7, "pp_rank"], 2.0)
        self.assertEqual(t.loc[2, "pp1"], 0.0)            # sixth with PP time is not PP1
        self.assertEqual((t.loc[1, "pp1"], t.loc[1, "pp_rank"]), (0.0, 10.0))   # no PP time

    def test_inputs_are_strictly_prior_and_use_the_previous_season_tail(self):
        lg = logs([(2, 9, "2026-11-02", 10, 2.0), (3, 9, "2026-11-04", 10, 0.0)])
        prior = pd.DataFrame({"game_id": [1], "player_id": [9], "game_date": ["2026-04-10"], "pp1": [1.0], "pp_rank": [3.0]})
        targets = pd.DataFrame({"game_id": [3, 4], "player_id": [9, 9], "game_date": ["2026-11-04", "2026-11-06"]})
        out = sh.pp_unit_inputs(targets, lg, prior).set_index("game_id")
        self.assertEqual(out.loc[3, "pp1_last_game"], 1.0)                 # game 2 (2.0 min, rank 1)
        self.assertAlmostEqual(out.loc[3, "pp1_share_last5"], 1.0)         # prior-season game + game 2
        self.assertEqual((out.loc[4, "pp1_last_game"], out.loc[4, "pp_rank_last_game"]), (0.0, 10.0))
        self.assertAlmostEqual(out.loc[4, "pp1_share_last5"], 2 / 3)


class GameLineTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(tempfile.mkdtemp(dir=Path(__file__).resolve().parents[3] / "tmp"))
        self.day = self.root / "season=2026" / "slate_date=2026-11-16"

    def observation(self, stamp, phase, rows):
        d = self.day / f"observation={stamp}Z_x"
        d.mkdir(parents=True)
        (d / "observation_summary.json").write_text(json.dumps({"phase": phase}))
        (d / "normalized_odds.jsonl").write_text("\n".join(json.dumps(r) for r in rows) + "\n")
        return d / "normalized_odds.jsonl"

    def rows(self):
        base = {"home_team": "Utah Mammoth", "away_team": "Vancouver Canucks", "bookmaker": "b1",
                "commence_time": "2026-11-17T01:30:00Z"}
        return [dict(base, market="h2h", outcome="Utah Mammoth", point=None, price=-150),
                dict(base, market="h2h", outcome="Vancouver Canucks", point=None, price=130),
                dict(base, market="totals", outcome="Over", point=6.5, price=-110),
                dict(base, market="totals", outcome="Under", point=6.5, price=-110)]

    def test_latest_full_slate_observation_by_0630_pt_and_never_closing(self):
        early = self.observation("20261116T134813", "EARLY", self.rows())
        self.observation("20261116T140000", "CLOSING", self.rows())        # 06:00 PT but single-game
        self.observation("20261116T163310", "EARLY", self.rows())          # after 06:30 PT
        self.assertEqual(sh.morning_observation("2026-11-16", odds_root=self.root), early)

    def test_first_full_slate_observation_when_none_by_0630(self):
        later = self.observation("20261116T153837", "EARLY", self.rows())
        self.observation("20261116T193310", "EARLY", self.rows())
        self.assertEqual(sh.morning_observation("2026-11-16", odds_root=self.root), later)
        self.assertIsNone(sh.morning_observation("2026-11-16", now=pd.Timestamp("2026-11-16T15:00Z"), odds_root=self.root))

    def test_implied_team_goals_split_the_total_by_win_probability(self):
        obs = self.observation("20261116T134813", "EARLY", self.rows())
        slate = pd.DataFrame({"game_id": [7], "home_team_id": [68], "away_team_id": [23]})
        g = sh.game_line_inputs(slate, obs).set_index("team_id")
        p_home = (150 / 250) / (150 / 250 + 100 / 230)
        self.assertAlmostEqual(g.loc[68, "team_win_p"], p_home)
        self.assertAlmostEqual(g.loc[68, "game_total"], 6.5)
        self.assertAlmostEqual(g.loc[68, "team_implied_goals"], 6.5 * (0.5 + 0.6 * (p_home - 0.5)))
        self.assertAlmostEqual(g.loc[68, "team_implied_goals"] + g.loc[23, "team_implied_goals"], 6.5)


class ArmTests(unittest.TestCase):
    def test_frozen_arms_match_their_contracts(self):
        names = [a.name for a in sh.arms()]
        self.assertEqual(names, ["arm=PROD_MRL_LONG", "arm=TOTALS_PPU_2S", "arm=TOTALS_PPU_3S", "arm=TOTALS_PPU_3S_MRL",
                                 "arm=TOTALS_PPU_3S_MRL_B23"])
        for a in sh.arms():
            contract, model = sh.load_arm(a)
            name = a.name.split("=", 1)[1]
            if name == sh.MRL_LONG_ARM:   # the research long fit: production inputs + MRL, 2016-17..2025-26
                self.assertEqual(contract["feature_columns"][-len(pml.MRL):], pml.MRL)
                self.assertEqual(contract["training_seasons"], list(range(2016, 2026)))
            else:
                mrl = pml.MRL if name in sh.MRL_ARMS else []
                self.assertEqual(contract["feature_columns"][-6 - len(mrl):], sh.PPU + sh.TOT + mrl)
            self.assertEqual(contract["calibration_layer"], "NONE")
            self.assertEqual(contract["live_parity"]["pp_rank_last_game_equal_share"], 1.0)



class MemoryTests(unittest.TestCase):
    def test_points_memory_is_strictly_prior(self):
        pm = pd.DataFrame({"player_id": [1, 1, 1], "game_id": [10, 11, 12], "game_date": ["2026-10-01", "2026-10-03", "2026-10-05"],
                           "goals": [1, 0, 5], "assists": [1, 0, 5], "toi_minutes": [20.0, 20.0, 20.0]})
        f = pml.points_memory(pm)
        self.assertTrue(np.isnan(f.pts60_hl10.iloc[0]))
        self.assertAlmostEqual(f.pts60_hl10.iloc[1], 6.0)        # only the first game: 2 points in 20 minutes
        self.assertLess(f.pts60_hl10.iloc[2], 6.0)                # the 10-point game is not in its own input


if __name__ == "__main__":
    unittest.main()


class ProductionSourceTests(unittest.TestCase):
    """Operator 2026-12-06: production_source reads the arm only when the daily run scored it as production."""

    def setUp(self):
        self.root = Path(tempfile.mkdtemp(dir=Path(__file__).resolve().parents[3] / "tmp"))
        self.cap = self.root / "cap"
        self.cap.mkdir()
        pd.DataFrame({"game_id": [1, 1], "player_id": [7, 8], "expected_points": [0.5, 0.6],
                      "prob_over_0_5": [0.4, 0.45], "prob_over_1_5": [0.1, 0.12], "prob_over_2_5": [0.02, 0.03]}
                     ).to_csv(self.cap / "predictions.csv", index=False)
        (self.cap / "model_identity.json").write_text(json.dumps({"model_identity_sha256": "capturemodel"}))

    def arm_out(self, role):
        out = self.root / "arm"
        out.mkdir(exist_ok=True)
        pd.DataFrame({"game_id": [1, 1], "player_id": [7, 8], "expected_points": [0.8, 0.9],
                      "prob_over_0_5": [0.5, 0.55], "prob_over_1_5": [0.2, 0.22], "prob_over_2_5": [0.05, 0.06]}
                     ).to_csv(out / "predictions.csv", index=False)
        (out / "summary.json").write_text(json.dumps({"role": role, "model_identity_sha256": "armmodel"}))
        return out

    def source(self, out):
        from unittest import mock
        with mock.patch.object(sh, "output_dir", return_value=out):
            return sh.production_source(self.cap)

    def test_production_scored_arm_is_the_source(self):
        frame, identity = self.source(self.arm_out("PRODUCTION"))
        self.assertEqual(identity, "armmodel")
        self.assertEqual(list(frame.prob_over_0_5), [0.5, 0.55])

    def test_shadow_scored_arm_leaves_the_capture_model(self):
        frame, identity = self.source(self.arm_out("SHADOW"))
        self.assertEqual(identity, "capturemodel")
        self.assertEqual(list(frame.prob_over_0_5), [0.4, 0.45])

    def test_no_arm_output_leaves_the_capture_model(self):
        _, identity = self.source(self.root / "missing")
        self.assertEqual(identity, "capturemodel")


class ProductionDerivedTests(unittest.TestCase):
    """Operator 2026-12-10: MATCHUP_SEASON on top of the production arm is production Points; MRL is the fallback."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.cap = self.root / "cap"
        self.cap.mkdir()
        pd.DataFrame({"game_id": [1, 1], "player_id": [7, 8], "expected_points": [0.5, 0.6],
                      "prob_over_0_5": [0.4, 0.45], "prob_over_1_5": [0.1, 0.12], "prob_over_2_5": [0.02, 0.03]}
                     ).to_csv(self.cap / "predictions.csv", index=False)
        (self.cap / "model_identity.json").write_text(json.dumps({"model_identity_sha256": "capturemodel"}))

    def tearDown(self):
        self.tmp.cleanup()

    def out(self, name, role, p0):
        out = self.root / name
        out.mkdir()
        pd.DataFrame({"game_id": [1, 1], "player_id": [7, 8], "expected_points": [0.8, 0.9],
                      "prob_over_0_5": p0, "prob_over_1_5": [0.2, 0.22], "prob_over_2_5": [0.05, 0.06]}
                     ).to_csv(out / "predictions.csv", index=False)
        (out / "summary.json").write_text(json.dumps({"role": role, "model_identity_sha256": f"{name}model"}))
        return out

    def source(self):
        from unittest import mock
        with mock.patch.object(sh, "output_dir", side_effect=lambda cap, arm, root=None: self.root / arm):
            return sh.production_source(self.cap)

    def test_derived_production_output_is_the_source(self):
        self.out(sh.PRODUCTION_ARM, "PRODUCTION", [0.5, 0.55])
        self.out(sh.PRODUCTION_DERIVED, "PRODUCTION", [0.6, 0.65])
        frame, identity = self.source()
        self.assertEqual((identity, list(frame.prob_over_0_5)), (f"{sh.PRODUCTION_DERIVED}model", [0.6, 0.65]))

    def test_derived_shadow_output_leaves_the_production_arm(self):
        self.out(sh.PRODUCTION_ARM, "PRODUCTION", [0.5, 0.55])
        self.out(sh.PRODUCTION_DERIVED, "SHADOW", [0.6, 0.65])
        frame, identity = self.source()
        self.assertEqual((identity, list(frame.prob_over_0_5)), (f"{sh.PRODUCTION_ARM}model", [0.5, 0.55]))

    def test_identity_differs_from_the_base_arm_and_rollback_restores_it(self):
        from unittest import mock
        base = json.loads((sh.CONTRACT_ROOT / f"arm={sh.PRODUCTION_ARM}" / "contract.json").read_text())["model_identity_sha256"]
        self.assertNotEqual(sh.production_model_identity(), base)
        with mock.patch.object(sh, "PRODUCTION_DERIVED", None):
            self.assertEqual(sh.production_model_identity(), base)
