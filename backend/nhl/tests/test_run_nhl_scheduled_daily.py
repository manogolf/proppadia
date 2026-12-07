"""Scheduled daily run: skips, step order, stop on a failed daily, export CSV capture."""
import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from backend.nhl.scripts import run_nhl_scheduled_daily as job


class ScheduledDailyTests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(dir=job.ROOT / "tmp"))
        self.patches = [mock.patch.object(job, "OUT", self.tmp / "out"),
                        mock.patch.object(job, "manual_daily_running", return_value=False),
                        mock.patch.object(job, "wait_for_morning_prep", return_value=True),
                        mock.patch.object(job, "has_cross_market_package", return_value=True),
                        mock.patch.object(job, "slate_today", return_value="2026-11-04")]
        for p in self.patches:
            p.start()
        self.addCleanup(lambda: [p.stop() for p in self.patches])

    def fake_steps(self, codes, classification="READY", csv="artifacts/x.csv"):
        calls = []

        def run_step(name, command, run_dir, timeout):
            calls.append(name)
            log = run_dir / f"{name}.log"
            log.write_text(f"NHL 8RAIN EXPORT READY\nCSV: {csv}\n" if name == "03_8rain_export" else "")
            return {"step": name, "exit_code": codes[name], "log": str(log.relative_to(job.ROOT))}
        receipt = {"final_classification": classification, "path": "receipt"} if classification else None
        return calls, mock.patch.object(job, "run_step", run_step), mock.patch.object(job, "latest_daily_receipt", return_value=receipt)

    def summary(self):
        return json.loads(next((self.tmp / "out" / "2026-11-04").glob("*/summary.json")).read_text())

    def test_all_steps_run_in_order_and_record_the_upload_csv(self):
        calls, a, b = self.fake_steps({"01_daily_with_odds": 0, "02_cross_market_capture": 0, "03_8rain_export": 0, "04_station_upload": 0,
                                       "00_projected_lineups_trial": 0, "00b_dailyfaceoff_lineups_trial": 0, "06_points_candidate_shadows": 0,
                                       "07_sog_candidate_shadows": 0, "08_novig_books_trial": 0})
        with a, b:
            self.assertEqual(job.main([]), 0)
        # Step 05 (Points per-minute shadow) was retired 2026-11-16; step 06 runs the candidate arms (P2.58); step 07 the SOG arms (P2.60).
        self.assertEqual(calls, ["00_projected_lineups_trial", "00b_dailyfaceoff_lineups_trial", "01_daily_with_odds", "02_cross_market_capture",
                                 "03_8rain_export", "04_station_upload", "06_points_candidate_shadows", "07_sog_candidate_shadows", "08_novig_books_trial"])
        self.assertEqual((self.summary()["status"], self.summary()["upload_csv"]), ("READY", "artifacts/x.csv"))

    def test_a_daily_run_that_is_not_ready_stops_before_the_export(self):
        calls, a, b = self.fake_steps({"00_projected_lineups_trial": 0, "00b_dailyfaceoff_lineups_trial": 0, "01_daily_with_odds": 0,
                                       "08_novig_books_trial": 0}, classification="FAILED_BUDGET_GUARD")
        with a, b:
            self.assertEqual(job.main([]), 1)
        # The Novig step still runs (trade files and paper grading need no slate, P2.65).
        self.assertEqual(calls, ["00_projected_lineups_trial", "00b_dailyfaceoff_lineups_trial", "01_daily_with_odds",
                                 "08_novig_books_trial"])
        self.assertEqual(self.summary()["status"], "FAILED_DAILY")

    def test_a_no_game_day_export_failure_still_runs_the_novig_step(self):
        calls, a, b = self.fake_steps({"00_projected_lineups_trial": 0, "00b_dailyfaceoff_lineups_trial": 0, "01_daily_with_odds": 0,
                                       "02_cross_market_capture": 1, "03_8rain_export": 1, "08_novig_books_trial": 2})
        with a, b:
            self.assertEqual(job.main([]), 1)
        self.assertEqual(calls[-2:], ["03_8rain_export", "08_novig_books_trial"])
        s = self.summary()
        self.assertEqual((s["status"], s["novig_trial_warning"]), ("FAILED_EXPORT", "collector exit 2"))

    def test_a_failed_game_line_refresh_still_exports_with_a_warning(self):
        calls, a, b = self.fake_steps({"01_daily_with_odds": 0, "02_cross_market_capture": 2, "03_8rain_export": 0, "04_station_upload": 0,
                                       "00_projected_lineups_trial": 0, "00b_dailyfaceoff_lineups_trial": 0, "06_points_candidate_shadows": 0,
                                       "07_sog_candidate_shadows": 0, "08_novig_books_trial": 0})
        with a, b:
            self.assertEqual(job.main([]), 0)
        self.assertEqual(self.summary()["cross_market_warning"], "capture exit 2")

    def test_a_failed_lineup_trial_warns_and_keeps_the_run_ready(self):
        calls, a, b = self.fake_steps({"01_daily_with_odds": 0, "02_cross_market_capture": 0, "03_8rain_export": 0, "04_station_upload": 6,
                                       "00_projected_lineups_trial": 1, "00b_dailyfaceoff_lineups_trial": 4, "06_points_candidate_shadows": 2,
                                       "07_sog_candidate_shadows": 3, "08_novig_books_trial": 5})
        with a, b:
            self.assertEqual(job.main([]), 0)
        self.assertEqual(self.summary()["status"], "READY")
        self.assertEqual(self.summary()["upload_csv"], "artifacts/x.csv")
        self.assertEqual(self.summary()["lineups_trial_warning"], "collector exit 1")
        self.assertEqual(self.summary()["dailyfaceoff_trial_warning"], "collector exit 4")
        self.assertEqual(self.summary()["novig_trial_warning"], "collector exit 5")
        self.assertNotIn("points_per_minute_shadow_warning", self.summary())
        self.assertEqual(self.summary()["points_candidate_shadows_warning"], "shadow exit 2")
        self.assertEqual(self.summary()["sog_candidate_shadows_warning"], "shadow exit 3")
        # A failed station upload warns; the run stays READY and the shadows still run.
        self.assertEqual(self.summary()["station_upload_warning"], "upload exit 6")

    def test_skips_when_a_manual_daily_is_running(self):
        with mock.patch.object(job, "manual_daily_running", return_value=True), \
                mock.patch.object(job, "run_step") as run_step:
            self.assertEqual(job.main([]), 0)
        run_step.assert_not_called()

    def test_morning_prep_still_running_after_the_wait_fails_the_run(self):
        with mock.patch.object(job, "wait_for_morning_prep", return_value=False), \
                mock.patch.object(job, "run_step") as run_step:
            self.assertEqual(job.main([]), 1)
        run_step.assert_not_called()

    def test_first_run_of_the_day_uses_auto_then_refresh(self):
        for exists, phase in ((False, "AUTO"), (True, "REFRESH")):
            with mock.patch.object(job, "has_cross_market_package", return_value=exists), \
                    mock.patch("builtins.print") as printed:
                job.main(["--dry-run"])
            steps = json.loads(printed.call_args[0][0])["steps"]
            self.assertTrue(steps[0][1].endswith("collect_nhl_projected_lineups.py"))
            self.assertTrue(steps[1][1].endswith("collect_nhl_dailyfaceoff_lineups.py"))
            self.assertEqual(steps[2][-3:], ["daily", "--with-odds", "--no-8rain-file"])
            self.assertIn(phase, steps[3])
            self.assertEqual(steps[4][-1], "--latest-refresh")


if __name__ == "__main__":
    unittest.main()


class ManualDailyFileTests(unittest.TestCase):
    """Operator 2026-12-06: the manual `cli daily --with-odds` ends with the capture and the 8rain file."""

    def setUp(self):
        import tempfile
        self.root = Path(tempfile.mkdtemp(dir=Path(__file__).resolve().parents[3] / "tmp"))

    def receipt(self, classification):
        run = self.root / "run_id=x"
        run.mkdir()
        (run / "parent_receipt.json").write_text(json.dumps({"final_classification": classification,
                                                             "slate_date": "2026-12-06"}))
        return run

    def test_ready_run_captures_then_exports_and_returns_the_csv(self):
        from unittest import mock
        from backend.nhl import cli
        calls = []

        def fake_run(cmd, **kw):
            calls.append([str(c) for c in cmd])
            out = "CSV: /x/nhl_8rain_raw_manual_upload.csv\n" if "run_nhl_8rain_export.py" in str(cmd[1]) else ""
            return mock.Mock(returncode=0, stdout=out, stderr="")
        with mock.patch.object(cli.sp, "run", side_effect=fake_run), \
                mock.patch("backend.nhl.scripts.run_nhl_scheduled_daily.has_cross_market_package", return_value=True):
            csv = cli.manual_8rain_file(self.receipt("READY"))
        self.assertEqual(csv, "/x/nhl_8rain_raw_manual_upload.csv")
        self.assertIn("run_nhl_mainline_cross_market_capture_warn_only.py", calls[0][1])
        self.assertEqual(calls[0][calls[0].index("--phase") + 1], "REFRESH")
        self.assertIn("run_nhl_8rain_export.py", calls[1][1])
        self.assertFalse(any("upload_nhl_8rain_station" in c for call in calls for c in call))   # operator uploads

    def test_not_ready_run_builds_nothing(self):
        from unittest import mock
        from backend.nhl import cli
        with mock.patch.object(cli.sp, "run") as run:
            self.assertIsNone(cli.manual_8rain_file(self.receipt("FAILED")))
        run.assert_not_called()
