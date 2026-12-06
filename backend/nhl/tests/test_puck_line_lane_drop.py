"""Puck Line lane dropped 2026-12-06 (backlog P2.35): no daily scoring or grading, history kept."""
from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import pandas as pd

from backend.nhl.cross_market_shadow import core
from backend.nhl.postgame_reconcile.core import _puck_line_dropped
from backend.nhl.scripts.activate_nhl_2026_mainline_cross_market_prospective_shadow_v1 import (
    fixture_files,
)

PUCK_FILES = (
    "puck_line_v1_immutable_predictions.csv",
    "puck_line_v2_shot_prior_challenger_predictions.csv",
    "puck_line_v2_shot_prior_feature_provenance.csv",
    "puck_line_v2_shot_prior_prospective_ledger.csv",
    "graded_puck_line_market_results.csv",
)


class PuckLineLaneDropTests(unittest.TestCase):
    def test_activation_records_the_stop_slate(self):
        activation = core.load_activation(2026)
        self.assertEqual(activation["puck_line_stopped_from_slate"], "2026-12-07")
        self.assertTrue(core.puck_line_lane_active(activation, "2026-12-06"))
        self.assertFalse(core.puck_line_lane_active(activation, "2026-12-07"))
        self.assertTrue(core.puck_line_lane_active({}, "2027-01-01"))

    def _capture(self, work: Path, stopped_from: str | None) -> Path:
        work.mkdir(parents=True, exist_ok=True)
        inputs = fixture_files(work)
        activation = dict(core.load_activation(2026))
        if stopped_from is None:
            activation.pop("puck_line_stopped_from_slate", None)
        else:
            activation["puck_line_stopped_from_slate"] = stopped_from
        with patch.object(core, "load_activation", return_value=activation):
            return core.run_capture(
                inputs["schedule"], inputs["history"], inputs["odds"], work / "captures",
                "2026-09-19", "2026-09-19T18:00:00Z", "REFRESH", canary_mode=True,
            )

    def _grade(self, work: Path, package: Path) -> Path:
        schedule = pd.read_csv(package / "schedule_event_identity.csv")
        outcomes = work / "outcomes.csv"
        pd.DataFrame({
            "canonical_season": schedule.canonical_season, "game_id": schedule.game_id,
            "final_home_goals": 4, "final_away_goals": 1, "game_status": "FINAL",
            "outcome_source": "FIXTURE", "outcome_source_timestamp_utc": "2026-09-20T08:00:00Z",
        }).to_csv(outcomes, index=False)
        return core.grade_capture(package, outcomes, work / "grades", "2026-09-20T09:00:00Z")

    def test_dropped_capture_writes_no_puck_line_and_keeps_moneyline(self):
        with tempfile.TemporaryDirectory(prefix="nhl_pl_drop_") as raw:
            work = Path(raw)
            package = self._capture(work, "2026-09-19")
            core.verify_capture_package(package)
            for name in PUCK_FILES:
                self.assertFalse((package / name).exists(), name)
            self.assertTrue((package / "v2_immutable_predictions.csv").is_file())
            status = json.loads((package / "daily_execution_status.json").read_text())
            self.assertEqual(status["puck_line_lane"]["status"], "DROPPED")
            self.assertEqual(status["puck_line_v1_predictions_created"], 0)
            self.assertEqual(status["v2_predictions_created"], 1)
            self.assertTrue(_puck_line_dropped(status))

            grade = self._grade(work, package)
            self.assertFalse(list(grade.glob("*puck*")))
            self.assertTrue((grade / "graded_moneyline_shadow_results.csv").is_file())
            graded = json.loads((grade / "grading_status.json").read_text())
            self.assertEqual(graded["puck_line_lane"], "DROPPED")
            self.assertEqual(graded["puck_line_model_games_graded"], 0)

    def test_capture_before_the_stop_still_scores_and_grades_puck_line(self):
        with tempfile.TemporaryDirectory(prefix="nhl_pl_active_") as raw:
            work = Path(raw)
            package = self._capture(work, "2026-09-20")
            self.assertTrue((package / "puck_line_v1_immutable_predictions.csv").is_file())
            status = json.loads((package / "daily_execution_status.json").read_text())
            self.assertEqual(status["puck_line_lane"]["status"], "ACTIVE")
            self.assertFalse(_puck_line_dropped(status))
            grade = self._grade(work, package)
            self.assertTrue((grade / "graded_puck_line_model_results.csv").is_file())
            self.assertEqual(json.loads((grade / "grading_status.json").read_text())["puck_line_lane"],
                             "ACTIVE")

    def test_drop_does_not_change_moneyline_predictions(self):
        with tempfile.TemporaryDirectory(prefix="nhl_pl_same_ml_") as raw:
            work = Path(raw)
            dropped = self._capture(work / "a", "2026-09-19")
            active = self._capture(work / "b", None)
            for name in ("v2_immutable_predictions.csv", "normalized_market_observations.csv"):
                self.assertEqual((dropped / name).read_bytes(), (active / name).read_bytes(), name)

    def test_status_without_lane_record_is_not_dropped(self):
        self.assertFalse(_puck_line_dropped({}))
        self.assertFalse(_puck_line_dropped({"puck_line_lane": {"status": "ACTIVE"}}))


if __name__ == "__main__":
    unittest.main()
