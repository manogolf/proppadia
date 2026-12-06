import json
import hashlib
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import pandas as pd

from backend.nhl.performance_summary import (
    SCHEMA_VERSION,
    discover_daily_market_coverage,
    generate_from_artifacts,
    render_markdown,
    summarize_frames,
)
from backend.nhl import postgame_learning


def grade_frames():
    moneyline = pd.DataFrame({
        "grading_status": ["REGULAR_SEASON_GRADED"] * 3,
        "prediction_correct": [True, False, None],
        "v2_home_win_probability": [0.7, 0.6, 0.5],
        "home_team": ["A", "A", "A"],
        "model_favored_team": ["A", "A", "B"],
        "control_name": ["ML_REF"] * 3,
    })
    puck = pd.DataFrame({
        "grading_status": ["REGULAR_SEASON_GRADED"] * 2,
        "prediction_correct": [True, False],
        "actual_margin_class": ["HOME_BY_2_PLUS", "ONE_GOAL_GAME"],
        "control_name": ["PL_REF"] * 2,
    })
    sog = pd.DataFrame({
        "contract_arm": ["ARM_A"] * 5,
        "grading_state": ["WIN", "LOSS", "PUSH", "UNRESOLVED_UNGRADED", "WIN"],
        "selected_side": ["OVER", "UNDER", "OVER", "UNDER", "OVER"],
        "line": [1.5, 1.5, 2.0, 1.5, 2.5],
        "p_over": [.6, .3, .7, .2, .55],
        "p_under": [.4, .7, .3, .8, .45],
        "model_version": ["sog-v1"] * 5,
    })
    points = pd.DataFrame({
        "grading_status": ["SETTLED", "SETTLED", "PUSH", "PARTICIPATION_STATUS_UNRESOLVED"],
        "prediction_correct": [True, False, None, None],
        "settled_side": ["OVER", "UNDER", "PUSH", None],
        "model_side": ["OVER", "OVER", "UNDER", "OVER"],
        "line": [.5, .5, 1.0, 1.5],
        "prob_over": [.8, .7, .5, .2],
        "market_qualified": [True, False, True, False],
        "model_version": ["points-v1"] * 4,
    })
    saves = pd.DataFrame({
        "grading_status": ["SETTLED", "SETTLED", "PUSH", "DID_NOT_START_NOT_GRADEABLE_CONDITIONAL", "STARTER_STATUS_UNRESOLVED"],
        "prediction_correct": [True, False, None, None, None],
        "model_side": ["OVER", "UNDER", "OVER", "OVER", "UNDER"],
        "line": [20.5, 20.5, 20.0, 20.5, 21.5],
        "prob_over": [.8, .2, .5, .6, .4],
        "actual_start_flag": [True, True, True, False, None],
        "model_version": ["saves-v1"] * 5,
    })
    return {"moneyline": moneyline, "puck_line": puck, "sog": sog,
            "points": points, "saves": saves}


class NHLPerformanceSummaryTests(unittest.TestCase):
    def summary(self, grades=None, **kwargs):
        return summarize_frames(
            slate_date="2026-10-02", games=5, phase="REGULAR_SEASON",
            reconciliation_status="CREATED", package_identity="pkg-hash",
            grades=grades or grade_frames(), source_artifacts={"grade": "abc"},
            generated_at_utc="2026-10-03T15:00:00Z", **kwargs)

    def test_moneyline_correct_incorrect_and_unresolved(self):
        row = self.summary()["models"]["moneyline"]["reference"]
        self.assertEqual((row["correct"], row["incorrect"], row["unresolved"]), (1, 1, 1))

    def test_points_authority_context_is_retained_in_summary(self):
        context = {
            "production": {"model": "NHL_POINTS_COUNT_HGB_V1", "prediction_sha256": "a" * 64},
            "incumbent_shadow": {"model": "PHOENIX_POINTS_INCUMBENT_SHADOW",
                                  "prediction_sha256": "b" * 64},
        }
        summary = self.summary(points_authority_context=context)
        self.assertEqual(summary["models"]["points"]["authority_context"], context)
        self.assertEqual(summary["source_artifacts"]["points_authority_context_sha256"],
                         hashlib.sha256(json.dumps(context, sort_keys=True,
                             separators=(",", ":")).encode()).hexdigest())

    def test_puck_line_correct_margin_class_counts(self):
        row = self.summary()["models"]["puck_line"]["reference"]
        self.assertEqual((row["correct_realized_margin_class"], row["incorrect"]), (1, 1))
        self.assertEqual(row["realized_margin_class_counts"]["ONE_GOAL_GAME"], 1)

    def test_sog_win_loss_push_unresolved(self):
        row = self.summary()["models"]["sog"]["ARM_A"]["overall"]
        self.assertEqual((row["wins"], row["losses"], row["pushes"], row["unresolved"]), (2, 1, 1, 1))
        self.assertTrue(row["pushes_applicable"])

    def test_sog_line_counts(self):
        row = self.summary()["models"]["sog"]["ARM_A"]["by_line"]["1.5"]
        self.assertEqual((row["settled"], row["wins"], row["losses"], row["pushes"], row["unresolved"]),
                         (2, 1, 1, 0, 1))
        self.assertFalse(row["pushes_applicable"])

    def test_production_sog_reference_is_separate_and_market_bound(self):
        reference = {
            "model_identity": {"name": "sog_reference", "model_family": "poisson_baseline",
                "model_version": "baseline_v1", "downstream_export_reference": True},
            "overall": {"wins": 2, "losses": 1, "settled": 3, "unresolved": 1,
                "pushes": 0, "pushes_applicable": False, "win_rate": 2 / 3},
            "by_side": {"OVER": {"wins": 1, "losses": 0, "settled": 1, "unresolved": 0,
                "pushes": 0, "pushes_applicable": False, "win_rate": 1.0},
                "UNDER": {"wins": 1, "losses": 1, "settled": 2, "unresolved": 1,
                "pushes": 0, "pushes_applicable": False, "win_rate": 0.5}},
            "by_line": {"1.5": {"wins": 1, "losses": 0, "settled": 1, "unresolved": 0,
                "pushes": 0, "pushes_applicable": False, "win_rate": 1.0}},
            "probability_context": {"average_predicted_probability_overall": 0.7,
                "average_predicted_probability_for_wins": 0.8,
                "average_predicted_probability_for_losses": 0.4},
            "market_coverage": {"status": "AVAILABLE", "reference_name": "sog_reference",
                "prediction_artifact_sha256": "a" * 64, "matched": 2, "unmatched": 1,
                "match_rate": 2 / 3, "prediction_rows": 3,
                "odds_observation_sha": "b" * 64,
                "population_binding": "EXACT_GAME_PLAYER_PROP_LINE_KEYS"},
            "unscored": {"missing_prediction_identities": 1, "source_exclusions": 0,
                "unscored_reason_counts": {"MISSING_PREDICTION:NO_PRODUCTION_SOG_ROW": 1}},
        }
        before = self.summary()
        after = self.summary(production_sog_reference=reference)
        self.assertEqual(after["models"]["sog"]["ARM_A"], before["models"]["sog"]["ARM_A"])
        self.assertEqual(after["models"]["sog"]["reference"], reference)
        coverage = after["models"]["sog"]["market_coverage"]
        self.assertEqual(coverage["prediction_artifact_sha256"], reference["market_coverage"]["prediction_artifact_sha256"])
        self.assertEqual(coverage["matched"], reference["market_coverage"]["matched"])
        self.assertFalse(coverage["affects_grading_denominator"])
        self.assertIn("Production/reference (8rain export): poisson_baseline / baseline_v1",
                      render_markdown(after))

    def test_points_win_loss_push_unresolved(self):
        row = self.summary()["models"]["points"]["reference"]["overall"]
        self.assertEqual((row["wins"], row["losses"], row["pushes"], row["unresolved"]), (1, 1, 1, 1))

    def test_points_by_line(self):
        row = self.summary()["models"]["points"]["reference"]["by_line"]["0.5"]
        self.assertEqual((row["settled"], row["wins"], row["losses"], row["pushes"]), (2, 1, 1, 0))
        self.assertEqual(self.summary()["models"]["points"]["realized_points_definition"],
                         "official_goals + official_assists")

    def test_saves_win_loss_push(self):
        row = self.summary()["models"]["saves"]["reference"]["overall"]
        self.assertEqual((row["wins"], row["losses"], row["pushes"]), (1, 1, 1))

    def test_confirmed_nonstarter_not_counted_as_loss(self):
        row = self.summary()["models"]["saves"]["reference"]["overall"]
        self.assertEqual(row["confirmed_did_not_start_not_gradeable"], 1)
        self.assertEqual(row["losses"], 1)

    def test_unresolved_starter_excluded_from_settled_denominator(self):
        row = self.summary()["models"]["saves"]["reference"]["overall"]
        self.assertEqual(row["starter_status_unresolved"], 1)
        self.assertEqual(row["settled"], 3)

    def test_push_does_not_enter_win_rate_denominator(self):
        model = self.summary()["models"]["points"]["reference"]
        row = model["overall"]
        self.assertEqual(row["win_rate"], 0.5)
        self.assertIn("pushes excluded", model["win_rate_denominator"])

    def test_reference_and_challenger_are_separate(self):
        challenger = pd.DataFrame({"evaluation_status": ["REGULAR_SEASON_GRADED"],
                                   "correct": [True], "model_version": ["challenger-v1"]})
        models = self.summary(challengers={"moneyline": challenger})["models"]["moneyline"]
        self.assertEqual(models["reference"]["graded"], 2)
        self.assertEqual(models["challenger"]["graded"], 1)

    def test_moneyline_after_cutover_shows_production_and_shadow(self):
        # The challenger file grades the production model again; the shadow is a different model.
        same = pd.DataFrame({"evaluation_status": ["REGULAR_SEASON_GRADED"] * 2,
                             "correct": [True, False], "control_name": ["ML_REF"] * 2})
        shadow = pd.DataFrame({"evaluation_status": ["REGULAR_SEASON_GRADED"] * 3,
                               "correct": [True, True, False], "control_name": ["ML_OLD"] * 3})
        summary = self.summary(challengers={"moneyline": same, "moneyline_shadow": shadow})
        models = summary["models"]["moneyline"]
        self.assertNotIn("challenger", models)
        self.assertEqual((models["shadow"]["correct"], models["shadow"]["incorrect"]), (2, 1))
        text = render_markdown(summary)
        self.assertIn("Production (ML_REF): 1-1", text)
        self.assertIn("Shadow (ML_OLD): 2-1", text)
        self.assertIn("Reference (PL_REF):", text)

    def test_moneyline_before_cutover_keeps_challenger_and_skips_duplicate_shadow(self):
        challenger = pd.DataFrame({"evaluation_status": ["REGULAR_SEASON_GRADED"],
                                   "correct": [True], "model_version": ["ML_NEW"]})
        shadow = pd.DataFrame({"evaluation_status": ["REGULAR_SEASON_GRADED"],
                               "correct": [False], "control_name": ["ML_REF"]})
        summary = self.summary(challengers={"moneyline": challenger, "moneyline_shadow": shadow})
        models = summary["models"]["moneyline"]
        self.assertIn("challenger", models)
        self.assertNotIn("shadow", models)
        self.assertIn("Challenger (ML_NEW): 1-0", render_markdown(summary))

    def test_puck_line_shows_dropped_after_the_stop_slate(self):
        # Operator drop 2026-12-06 (P2.35): no Puck Line rows from the 2026-12-07 slate.
        grades = {**grade_frames(), "puck_line": pd.DataFrame()}
        summary = summarize_frames(
            slate_date="2026-12-07", games=5, phase="REGULAR_SEASON",
            reconciliation_status="CREATED", package_identity="pkg-hash",
            grades=grades, source_artifacts={"grade": "abc"},
            generated_at_utc="2026-12-08T15:00:00Z")
        text = render_markdown(summary)
        self.assertIn("Dropped by the operator 2026-12-06", text)
        self.assertNotIn("Reference (puck_line_reference)", text)
        # Earlier slates keep their Puck Line line.
        self.assertIn("Reference (PL_REF):", render_markdown(self.summary()))

    def test_unscored_sog_rows_not_added_to_losses(self):
        with tempfile.TemporaryDirectory() as raw:
            package = Path(raw)
            pd.DataFrame({"exclusion_reason": ["NO_ROLE", "NO_ROLE"]}).to_csv(
                package / "graded_sog_source_exclusions.csv", index=False)
            pd.DataFrame({"reason": ["NO_PREDICTION"]}).to_csv(
                package / "graded_sog_missing_predictions.csv", index=False)
            summary = self.summary(package=package)
            row = summary["models"]["sog"]["ARM_A"]
        self.assertEqual(row["overall"]["losses"], 1)
        self.assertEqual(summary["models"]["sog"]["unscored"]["unscored_identities"], 3)
        self.assertEqual(summary["models"]["sog"]["unscored"]["unscored_reason_counts"],
                         {"SOURCE_EXCLUSION:NO_ROLE": 2, "MISSING_PREDICTION:NO_PREDICTION": 1})

    def test_market_quote_counts_are_context_only(self):
        summary = self.summary()["models"]["points"]
        self.assertEqual(summary["reference"]["overall"]["settled"], 3)
        self.assertEqual(summary["market_coverage"]["status"],
                         "UNAVAILABLE_FROM_RETAINED_BOUND_EVIDENCE")
        self.assertIsNone(summary["market_coverage"]["matched"])
        self.assertFalse(summary["market_coverage"]["affects_grading_denominator"])

    def test_json_schema_and_deterministic_substantive_fields(self):
        left, right = self.summary(), self.summary()
        self.assertEqual(left["schema_version"], SCHEMA_VERSION)
        self.assertEqual(left, right)

    def test_markdown_is_rendered_from_summary_object(self):
        summary = self.summary()
        markdown = render_markdown(summary)
        self.assertIn("# NHL Daily Performance — 2026-10-02", markdown)
        self.assertIn("| Line | Settled | W | L | P | Unresolved | Win % |", markdown)
        self.assertIn("No selection policy or promotion rule was applied.", markdown)
        self.assertIn("Realized total: official goals + official assists.", markdown)
        self.assertIn("Market Coverage Context", markdown)
        self.assertIn("Quote matching is descriptive and does not affect grading.", markdown)
        self.assertIn("retained bound coverage evidence unavailable", markdown)

    def test_market_coverage_sits_before_notes_and_shadow_captures_are_labeled(self):
        summary = self.summary()
        summary["sog_fixed_blend_prospective"] = {"status": "COMPLETE", "grades": [
            {"model_identity": "BLEND_A", "run_id": "nhldaily_20261104T134506020106Z_373dbef4"},
            {"model_identity": "BLEND_A", "run_id": "nhldaily_20261104T163007980075Z_82f0e004"},
        ]}
        summary["sog_d10_d20_divergence_shadow"] = {"status": "COMPLETE", "grades": [
            {"run_id": "nhldaily_20261104T193007485185Z_fbda88b6", "settled_player_games": 3}]}
        lines = render_markdown(summary).splitlines()
        coverage = lines.index("## Market Coverage Context")
        self.assertLess(coverage, lines.index("## Notes"))
        self.assertLess(coverage, lines.index("## SOG Fixed Blend Prospective Shadows"))
        self.assertEqual(lines[lines.index("## Notes") - 1], "")
        self.assertTrue(any(line.startswith("- 13:45Z capture, BLEND_A:") for line in lines))
        self.assertTrue(any(line.startswith("- 16:30Z capture, BLEND_A:") for line in lines))
        self.assertTrue(any(line.startswith("- 19:30Z capture: settled player-games 3") for line in lines))

    def test_nonpushable_markets_render_wl_and_keep_machine_semantics(self):
        grades = grade_frames()
        grades["sog"] = grades["sog"].copy()
        grades["sog"].loc[grades["sog"].grading_state.eq("PUSH"), "grading_state"] = "LOSS"
        grades["sog"].loc[grades["sog"].line.eq(2.0), "line"] = 2.5
        for lane in ("points", "saves"):
            grades[lane] = grades[lane].copy()
            push = grades[lane].grading_status.eq("PUSH")
            grades[lane].loc[push, "grading_status"] = "SETTLED"
            grades[lane].loc[push, "prediction_correct"] = False
            grades[lane].loc[push, "line"] += 0.5
        summary = self.summary(grades=grades)
        markdown = render_markdown(summary)
        self.assertIn("Production (ML_REF): 1-1 |", markdown)
        self.assertIn("Reference (PL_REF): 1-1 |", markdown)
        self.assertIn("Overall: 2-2 |", markdown)
        self.assertNotIn("Overall: 2-2-0", markdown)
        self.assertNotIn("P | Unresolved", markdown)
        self.assertNotIn("OVER 1-0-0", markdown)
        for lane in ("moneyline", "puck_line"):
            for section in summary["models"][lane].values():
                self.assertFalse(section["pushes_applicable"])
                self.assertEqual(section["pushes"], 0)
                self.assertEqual(section["graded"], section["correct"] + section["incorrect"])
        for lane in ("sog", "points", "saves"):
            rows = summary["models"][lane]
            for value in rows.values():
                if isinstance(value, dict) and "overall" in value:
                    for counts in (value["overall"], *value["by_side"].values(),
                                   *value["by_line"].values()):
                        if not counts["pushes_applicable"]:
                            self.assertEqual(counts["pushes"], 0)
                            self.assertEqual(counts["settled"], counts["wins"] + counts["losses"])

    def test_impossible_push_fails_closed_with_source_context(self):
        for lane in ("sog", "points", "saves"):
            grades = grade_frames()
            grades[lane] = grades[lane].copy()
            push_index = (grades[lane].grading_state.eq("PUSH") if lane == "sog"
                          else grades[lane].grading_status.eq("PUSH"))
            grades[lane].loc[push_index, "line"] = 1.5
            with self.subTest(lane=lane), self.assertRaisesRegex(
                ValueError, "IMPOSSIBLE_PUSH_FOR_NON_PUSHABLE_CONTRACT"
            ) as raised:
                summarize_frames(
                    slate_date="2026-10-05", games=4, phase="REGULAR_SEASON",
                    reconciliation_status="CREATED", package_identity="oct5",
                    grades=grades, source_artifacts={f"{lane}_grade_sha256": "grade-hash"},
                )
            self.assertIn("slate_date=2026-10-05", str(raised.exception))
            self.assertIn("line=1.5", str(raised.exception))
            self.assertIn("grade_source=grade-hash", str(raised.exception))

    def test_moneyline_and_puck_line_push_rows_fail_closed(self):
        for lane in ("moneyline", "puck_line"):
            grades = grade_frames()
            grades[lane] = grades[lane].copy()
            grades[lane].loc[0, "grading_status"] = "PUSH"
            with self.subTest(lane=lane), self.assertRaisesRegex(
                ValueError, "IMPOSSIBLE_PUSH_FOR_NON_PUSHABLE_CONTRACT"
            ):
                summarize_frames(
                    slate_date="2026-10-05", games=4, phase="REGULAR_SEASON",
                    reconciliation_status="CREATED", package_identity="oct5",
                    grades=grades, source_artifacts={},
                )

    def test_whole_number_prop_line_still_supports_push_presentation(self):
        grades = grade_frames()
        summary = self.summary(grades=grades)
        markdown = render_markdown(summary)
        self.assertTrue(summary["models"]["sog"]["ARM_A"]["by_line"]["2"]["pushes_applicable"])
        self.assertIn("| Line | Settled | W | L | P | Unresolved | Win % |", markdown)
        self.assertIn("Overall: 2-1-1 |", markdown)

    def test_grade_hashes_coverage_and_counts_are_preserved(self):
        hashes = {"moneyline_grade_sha256": "a" * 64,
                  "puck_line_grade_sha256": "b" * 64,
                  "sog_grade_sha256": "c" * 64,
                  "points_grade_sha256": "d" * 64,
                  "saves_grade_sha256": "e" * 64}
        grades = grade_frames()
        coverage = {lane: {"status": "AVAILABLE", "prediction_rows": 9,
                           "matched": 4, "unmatched": 5, "ambiguous": 0}
                    for lane in ("sog", "points", "saves")}
        summary = summarize_frames(
            slate_date="2026-10-02", games=5, phase="REGULAR_SEASON",
            reconciliation_status="CREATED", package_identity="pkg-hash",
            grades=grades, source_artifacts=hashes,
            generated_at_utc="2026-10-03T15:00:00Z", market_coverage=coverage,
        )
        self.assertEqual(summary["source_artifacts"], hashes)
        for lane in coverage:
            self.assertEqual(summary["models"][lane]["market_coverage"]["matched"], 4)
        self.assertEqual(summary["models"]["points"]["reference"]["overall"]["unresolved"], 1)
        self.assertEqual(summary["models"]["saves"]["reference"]["overall"][
            "confirmed_did_not_start_not_gradeable"], 1)

    def test_immutable_generation_is_idempotent_and_markdown_matches_json(self):
        with tempfile.TemporaryDirectory() as raw:
            root = Path(raw)
            package = root / "2026-10-02" / "reconciliation=fixture"
            restatement = root / "learning_restatements" / package.parent.name / "restatement=fixture"
            package.mkdir(parents=True)
            restatement.mkdir(parents=True)
            (package / "summary.json").write_text(json.dumps({"slate_date": "2026-10-02", "games": 5,
                "status": "COMPLETE", "substantive_identity": "fixture"}))
            (package / "RUN_COMPLETE.json").write_text(json.dumps({"status": "COMPLETE"}))
            (package / "canonical_admitted_slate.csv").write_text("game_type_code\n2\n")
            (package / "canonical_game_outcomes.csv").write_text("game_id,game_type_code,official_final\n1,2,True\n")
            (package / "SHA256SUMS").write_text("source\n")
            (restatement / "lineage.json").write_text("{}")
            for lane, frame in grade_frames().items():
                frame.to_csv(restatement / f"graded_{lane}.csv", index=False)
            first = generate_from_artifacts(package=package, restatement=restatement,
                reconciliation_status="CREATED", output_root=root / "summaries")
            first_bytes = first[0].read_bytes()
            second = generate_from_artifacts(package=package, restatement=restatement,
                reconciliation_status="CREATED", output_root=root / "summaries")
            self.assertEqual(first_bytes, second[0].read_bytes())
            payload = json.loads(first[0].read_text())
            self.assertEqual(first[1].read_text(), render_markdown(payload))

    def write_daily_evidence(self, root, lane, *, slate="2026-10-02", report_status="PASS",
                              prediction_hash_matches=True, duplicate_count=0,
                              missing_count=0, extra_count=0):
        daily_root = root / "daily_runs"
        archive_root = root / "odds_history"
        run_id = f"nhldaily_fixture_{lane}"
        run_dir = daily_root / f"run_id={run_id}"
        run_dir.mkdir(parents=True)
        archive_dir = archive_root / slate
        archive_dir.mkdir(parents=True, exist_ok=True)
        pred_path = run_dir / f"{lane}_predictions.csv"
        if lane == "points":
            pd.DataFrame({"player_id": [11, 12], "game_id": [101, 101],
                          "game_date": [slate, slate], "line": [.5, 1.5],
                          "prob_over": [.6, .4]}).to_csv(pred_path, index=False)
            grade = pd.DataFrame({"player_id": [11, 12], "game_id": [101, 101],
                                  "line": [.5, 1.5], "prediction_correct": [True, False],
                                  "grading_status": ["SETTLED", "SETTLED"]})
            matched, unmatched = 1, 1
            conditional_count = row_count = 2
        else:
            pd.DataFrame({"player_id": [22], "game_id": [201], "game_date": [slate],
                          "p_over_18_5": [.7], "p_over_19_5": [.5]}).to_csv(pred_path, index=False)
            grade = pd.DataFrame({"goalie_id": [22, 22], "game_id": [201, 201],
                                  "line": [18.5, 19.5], "prediction_correct": [True, False],
                                  "grading_status": ["SETTLED", "SETTLED"]})
            matched, unmatched = 1, 1
            conditional_count, row_count = 2, 1
        pred_sha = hashlib.sha256(pred_path.read_bytes()).hexdigest()
        odds_sha = "a" * 64
        report = {
            "schema_version": "NHL_ATTACHMENT_INTEGRITY_V1", "lane": lane,
            "status": report_status, "parent_daily_run_id": run_id,
            "prediction_artifact_path": str(pred_path.resolve()),
            "prediction_artifact_sha256": pred_sha if prediction_hash_matches else "b" * 64,
            "odds_observation_manifest_sha256": odds_sha,
            "counts": {
                "prediction_row_count": 2, "attachment_row_count": 2,
                "matched_count": matched, "unmatched_count": unmatched,
                "ambiguous_count": 0, "missing_prediction_key_count": missing_count,
                "extra_attachment_key_count": extra_count,
                "duplicate_prediction_key_count": duplicate_count,
                "duplicate_attachment_key_count": 0,
                "unique_prediction_key_count": 2 - duplicate_count,
                "unique_attachment_key_count": 2,
            },
            "checks": {
                "prediction_keys_unique": duplicate_count == 0,
                "attachment_keys_unique": True,
                "prediction_attachment_key_set_equal": not (missing_count or extra_count),
                "lineage_matches": True, "output_count_equals_prediction_count": True,
                "statuses_exhaustive": True,
            },
        }
        report_path = archive_dir / f"{lane}_attachment_integrity.json"
        report_path.write_text(json.dumps(report))
        report_sha = hashlib.sha256(report_path.read_bytes()).hexdigest()
        prediction_identity = {
            "path": str(pred_path.resolve()), "sha256": pred_sha,
            "row_count": row_count, "conditional_prediction_count": conditional_count,
        }
        receipt = {
            "slate_date": slate, "parent_daily_run_id": run_id,
            "ended_at_utc": "2026-10-03T18:00:00Z",
            "lanes": {
                lane: {"status": "COMPLETE", "outputs": [prediction_identity]},
                f"{lane}_attachment": {
                    "status": "COMPLETE", "inputs": [{"manifest_sha256": odds_sha}],
                    "outputs": [{"path": str((root / "site" / report_path.name).resolve()),
                                 "sha256": report_sha, "status": report_status}],
                },
            },
        }
        receipt_path = run_dir / "parent_receipt.json"
        receipt_path.write_text(json.dumps(receipt))
        marker_path = run_dir / "RUN_COMPLETE.json"
        marker_path.write_text(json.dumps({"parent_daily_run_id": run_id,
                                           "final_classification": "READY"}))
        files = [receipt_path, marker_path]
        (run_dir / "SHA256SUMS").write_text("".join(
            f"{hashlib.sha256(file.read_bytes()).hexdigest()}  {file.name}\n" for file in files))
        return daily_root, archive_root, grade

    def test_points_and_saves_retained_integrity_counts_are_bound(self):
        with tempfile.TemporaryDirectory() as raw:
            root = Path(raw)
            daily, archive, points = self.write_daily_evidence(root, "points")
            _, _, saves = self.write_daily_evidence(root, "saves")
            coverage = discover_daily_market_coverage(
                slate_date="2026-10-02", grades={"points": points, "saves": saves},
                daily_run_root=daily, integrity_archive_root=archive)
        self.assertEqual(coverage["points"]["status"], "AVAILABLE")
        self.assertEqual((coverage["points"]["prediction_rows"], coverage["points"]["matched"],
                          coverage["points"]["unmatched"], coverage["points"]["ambiguous"]),
                         (2, 1, 1, 0))
        self.assertEqual(coverage["saves"]["status"], "AVAILABLE")
        self.assertEqual((coverage["saves"]["prediction_rows"], coverage["saves"]["matched"],
                          coverage["saves"]["unmatched"], coverage["saves"]["ambiguous"]),
                         (2, 1, 1, 0))

    def test_points_superset_projects_by_exact_grade_keys_when_model_state_changes(self):
        with tempfile.TemporaryDirectory() as raw:
            root = Path(raw)
            daily, archive, grade = self.write_daily_evidence(root, "points")
            grade = grade.iloc[[0]].copy()
            grade["canonical_scheduled_start_time_utc"] = "2026-10-02T23:00:00Z"
            run_dir = next(daily.glob("run_id=*/"))
            pred = pd.read_csv(run_dir / "points_predictions.csv")
            pred["prob_over"] = [0.91, 0.09]  # changed model state, same proposition keys
            pred.to_csv(run_dir / "points_predictions.csv", index=False)
            receipt_path = run_dir / "parent_receipt.json"
            receipt = json.loads(receipt_path.read_text())
            pred_sha = hashlib.sha256((run_dir / "points_predictions.csv").read_bytes()).hexdigest()
            receipt["lanes"]["points"]["outputs"][0]["sha256"] = pred_sha
            receipt["lanes"]["points_attachment"]["outputs"][0]["prediction_artifact_sha256"] = pred_sha
            receipt["lanes"]["points_attachment"]["outputs"][0]["path"] = str(
                (root / "site" / "points_attachment_integrity.json").resolve())
            obs = root / "observation"
            obs.mkdir()
            (obs / "observation_summary.json").write_text(json.dumps({
                "observation_timestamp_utc": "2026-10-02T18:00:00Z"}))
            receipt["lanes"]["points_attachment"]["inputs"] = [{
                "manifest_sha256": "a" * 64, "path": str(obs)}]
            integrity_path = archive / "2026-10-02" / "points_attachment_integrity.json"
            integrity = json.loads(integrity_path.read_text())
            integrity["prediction_artifact_sha256"] = pred_sha
            attached = pd.DataFrame({"player_id": [11, 12], "game_id": [101, 101],
                                     "line": [.5, 1.5]})
            unmatched = attached.iloc[[1]]
            attached.to_csv(archive / "2026-10-02" / "points_with_market.csv", index=False)
            unmatched.to_csv(archive / "2026-10-02" / "unmatched_points.csv", index=False)
            integrity["attachment_sha256"] = hashlib.sha256(
                (archive / "2026-10-02" / "points_with_market.csv").read_bytes()).hexdigest()
            integrity["unmatched_sha256"] = hashlib.sha256(
                (archive / "2026-10-02" / "unmatched_points.csv").read_bytes()).hexdigest()
            integrity_path.write_text(json.dumps(integrity))
            report_sha = hashlib.sha256(integrity_path.read_bytes()).hexdigest()
            receipt["lanes"]["points_attachment"]["outputs"][0]["sha256"] = report_sha
            receipt_path.write_text(json.dumps(receipt))
            (run_dir / "SHA256SUMS").write_text("".join(
                f"{hashlib.sha256((run_dir / name).read_bytes()).hexdigest()}  {name}\n"
                for name in ("parent_receipt.json", "RUN_COMPLETE.json")))
            coverage = discover_daily_market_coverage(slate_date="2026-10-02",
                grades={"points": grade}, daily_run_root=daily, integrity_archive_root=archive)
        self.assertEqual(coverage["points"]["status"], "AVAILABLE")
        self.assertEqual(coverage["points"]["prediction_rows"], 1)
        self.assertEqual(coverage["points"]["matched"], 1)
        self.assertEqual(coverage["points"]["unmatched"], 0)
        self.assertEqual(coverage["points"]["match_rate"], 1.0)
        self.assertEqual(coverage["points"]["source_prediction_rows"], 2)

    def test_wrong_slate_receipt_is_not_selected(self):
        with tempfile.TemporaryDirectory() as raw:
            root = Path(raw)
            daily, archive, points = self.write_daily_evidence(root, "points", slate="2026-10-01")
            result = discover_daily_market_coverage(slate_date="2026-10-02",
                grades={"points": points}, daily_run_root=daily, integrity_archive_root=archive)
        self.assertEqual(result["points"]["status"], "UNAVAILABLE_FROM_RETAINED_BOUND_EVIDENCE")

    def test_prediction_sha_mismatch_rejects_coverage(self):
        with tempfile.TemporaryDirectory() as raw:
            root = Path(raw)
            daily, archive, points = self.write_daily_evidence(
                root, "points", prediction_hash_matches=False)
            result = discover_daily_market_coverage(slate_date="2026-10-02",
                grades={"points": points}, daily_run_root=daily, integrity_archive_root=archive)
        self.assertIsNone(result["points"]["matched"])

    def test_same_row_count_with_different_points_keys_is_rejected(self):
        with tempfile.TemporaryDirectory() as raw:
            root = Path(raw)
            daily, archive, points = self.write_daily_evidence(root, "points")
            points.loc[1, "player_id"] = 999  # same row count, different proposition key
            result = discover_daily_market_coverage(slate_date="2026-10-02",
                grades={"points": points}, daily_run_root=daily, integrity_archive_root=archive)
        self.assertEqual(result["points"]["status"], "UNAVAILABLE_FROM_RETAINED_BOUND_EVIDENCE")

    def test_failed_integrity_report_rejects_coverage(self):
        with tempfile.TemporaryDirectory() as raw:
            root = Path(raw)
            daily, archive, points = self.write_daily_evidence(root, "points", report_status="FAIL")
            result = discover_daily_market_coverage(slate_date="2026-10-02",
                grades={"points": points}, daily_run_root=daily, integrity_archive_root=archive)
        self.assertEqual(result["points"]["status"], "UNAVAILABLE_FROM_RETAINED_BOUND_EVIDENCE")

    def test_key_integrity_failures_reject_coverage(self):
        for values in ({"duplicate_count": 1}, {"missing_count": 1}, {"extra_count": 1}):
            with self.subTest(values=values), tempfile.TemporaryDirectory() as raw:
                root = Path(raw)
                daily, archive, points = self.write_daily_evidence(root, "points", **values)
                result = discover_daily_market_coverage(slate_date="2026-10-02",
                    grades={"points": points}, daily_run_root=daily, integrity_archive_root=archive)
            self.assertIsNone(result["points"]["matched"])

    def test_unavailable_market_coverage_uses_null_counts_not_zero(self):
        coverage = self.summary()["models"]
        for lane in ("points", "saves", "sog"):
            self.assertEqual(coverage[lane]["market_coverage"]["status"],
                             "UNAVAILABLE_FROM_RETAINED_BOUND_EVIDENCE")
            self.assertIsNone(coverage[lane]["market_coverage"]["matched"])

    def test_sog_coverage_remains_unavailable_without_bound_report(self):
        with tempfile.TemporaryDirectory() as raw:
            root = Path(raw)
            daily, archive, points = self.write_daily_evidence(root, "points")
            coverage = discover_daily_market_coverage(slate_date="2026-10-02",
                grades={"points": points, "sog": grade_frames()["sog"]},
                daily_run_root=daily, integrity_archive_root=archive)
        self.assertEqual(coverage["sog"]["status"], "UNAVAILABLE_FROM_RETAINED_BOUND_EVIDENCE")
        self.assertIsNone(coverage["sog"]["matched"])

    def test_market_coverage_does_not_change_grade_denominators(self):
        baseline = self.summary()["models"]
        coverage = {lane: {"status": "AVAILABLE", "prediction_rows": 4, "matched": 1,
                           "unmatched": 3, "ambiguous": 0, "match_rate": .25}
                    for lane in ("points", "saves", "sog")}
        after = self.summary(market_coverage=coverage)["models"]
        for lane in ("points", "saves"):
            self.assertEqual(baseline[lane]["reference"]["overall"],
                             after[lane]["reference"]["overall"])
        for arm in ("ARM_A",):
            self.assertEqual(baseline["sog"][arm]["overall"], after["sog"][arm]["overall"])

    def test_markdown_uses_same_market_coverage_object_as_json(self):
        coverage = {"points": {"status": "AVAILABLE", "prediction_rows": 1866,
                                "matched": 609, "unmatched": 1257, "ambiguous": 0,
                                "match_rate": 609 / 1866}}
        summary = self.summary(market_coverage=coverage)
        self.assertEqual(summary["models"]["points"]["market_coverage"],
                         {**coverage["points"], "affects_grading_denominator": False})
        self.assertIn("Points: 609 matched; 1257 unmatched; 1866 total", render_markdown(summary))

    def test_daily_learning_result_contains_summary_paths(self):
        with tempfile.TemporaryDirectory() as raw:
            root = Path(raw)
            package = root / "2026-10-02" / "reconciliation=fixture"
            package.mkdir(parents=True)
            for filename, content in {
                "summary.json": {"slate_date": "2026-10-02", "games": 1, "status": "COMPLETE",
                                 "substantive_identity": "fixture"},
                "RUN_COMPLETE.json": {"status": "COMPLETE"},
            }.items():
                (package / filename).write_text(json.dumps(content))
            (package / "canonical_game_outcomes.csv").write_text(
                "game_id,game_type_code,official_final\n1,2,True\n")
            restatement = root / "restatement"
            restatement.mkdir()
            (restatement / "lineage.json").write_text("{}")
            for lane, frame in grade_frames().items():
                frame.to_csv(restatement / f"graded_{lane}.csv", index=False)
            with patch.object(postgame_learning, "_existing_reconciliation", return_value=package), \
                 patch.object(postgame_learning, "verify_reconciliation_package", return_value={"games": 1}), \
                 patch.object(postgame_learning, "_write_phase_restatement", return_value=restatement), \
                 patch.object(postgame_learning, "_grade_final_capture", return_value=("NOT_AVAILABLE", None)), \
                 patch.object(postgame_learning, "discover_daily_market_coverage", return_value={
                     "points": {"status": "AVAILABLE", "prediction_rows": 4,
                                "matched": 1, "unmatched": 3, "ambiguous": 0,
                                "match_rate": 0.25,
                                "source_artifact_sha256": "1" * 64,
                                "daily_receipt_manifest_sha256": "2" * 64,
                                "prediction_artifact_sha256": "3" * 64,
                                "odds_observation_manifest_sha256": "4" * 64},
                 }) as coverage_call:
                # Add the immutable source files required by the summary builder.
                (package / "canonical_admitted_slate.csv").write_text("game_type_code\n2\n")
                for lane, frame in grade_frames().items():
                    source = package / f"graded_{lane}.csv"
                    if lane == "sog":
                        frame.to_csv(source, index=False)
                (package / "graded_sog_source_exclusions.csv").write_text("exclusion_reason\n")
                (package / "graded_sog_missing_predictions.csv").write_text("reason\n")
                (package / "SHA256SUMS").write_text("fixture\n")
                result = postgame_learning.ensure_prior_learning(
                    "2026-10-02", reconciliation_root=root, create_if_missing=False)
            coverage_call.assert_called_once()
            self.assertTrue(Path(result["performance_summary_json"]).is_file())
            self.assertTrue(Path(result["performance_summary_md"]).is_file())
            summary = json.loads(Path(result["performance_summary_json"]).read_text())
            self.assertEqual(summary["models"]["points"]["market_coverage"]["matched"], 1)


if __name__ == "__main__":
    unittest.main()
