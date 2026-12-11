"""Weekly evaluation schedule (status, gated build) and the improvement log."""
import json
import shutil
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

import pandas as pd

from backend.nhl import model_evaluation_schedule as sched
from backend.nhl.scripts import build_nhl_weekly_model_evaluation as ev


def make_root(test: unittest.TestCase, enabled: bool, reports: list[str]) -> Path:
    root = Path(tempfile.mkdtemp(dir=Path(__file__).resolve().parents[3] / "tmp"))
    test.addCleanup(shutil.rmtree, root, ignore_errors=True)
    (root / "docs/nhl").mkdir(parents=True)
    for d in reports:
        (root / f"docs/nhl/weekly_model_evaluation_{d}.md").write_text("x")
    config = json.loads(sched.CONFIG.read_text())
    config["enabled"] = enabled
    (root / "config.json").write_text(json.dumps(config))
    return root


class ScheduleTests(unittest.TestCase):
    def test_shipped_schedule_is_enabled_for_sundays(self):
        config = sched.load_config()
        self.assertTrue(config["enabled"])
        self.assertEqual(config["weekly"]["run_on_et_weekday"], "SUNDAY")

    def test_status_across_the_week(self):
        root = make_root(self, False, ["2026-10-24"])
        config = sched.load_config(root / "config.json")
        self.assertTrue(sched.status("2026-10-25", config, root)["current"])          # Sunday after the report
        self.assertEqual(sched.status("2026-10-31", config, root)["next_run_et"], "2026-11-01")
        due = sched.status("2026-11-01", config, root)
        self.assertTrue(due["due_today"]) and self.assertEqual(due["expected_report_as_of"], "2026-10-31")
        self.assertTrue(sched.status("2026-11-03", config, root)["overdue"])

    def test_disabled_never_builds(self):
        root = make_root(self, False, ["2026-10-24"])
        calls = []
        result = sched.check_and_run("2026-11-01", config_path=root / "config.json", root=root,
                                     runner=lambda *a, **k: calls.append(a))
        self.assertEqual(result["status"], "OVERDUE_SCHEDULE_DISABLED")
        self.assertEqual(calls, [])
        self.assertIn("switched off", sched.console_line(result))

    def test_enabled_builds_once_for_the_expected_week(self):
        root = make_root(self, True, ["2026-10-24"])
        calls = []

        def runner(cmd, **kwargs):
            calls.append(cmd)
            if "--weekly-as-of" in cmd:  # the plus-money price view for the same week
                out = root / "artifacts/analysis/nhl/price_view/weekly_2026-10-31"
                out.mkdir(parents=True)
                (out / "summary.json").write_text("{}")
                line = 'NHL_PLUS_MONEY_PRICE_VIEW={"readiness": [{"market": "sog", "picks": 12, "needed": 100, "ready": false}]}'
                return SimpleNamespace(returncode=0, stdout=line, stderr="")
            (root / "docs/nhl/weekly_model_evaluation_2026-10-31.md").write_text("built")
            return SimpleNamespace(returncode=0, stdout="", stderr="")
        result = sched.check_and_run("2026-11-01", config_path=root / "config.json", root=root, runner=runner)
        self.assertEqual(result["status"], "BUILT")
        self.assertIn("2026-10-31", calls[0])
        self.assertEqual(calls[1][-2:], ["--weekly-as-of", "2026-10-31"])
        self.assertEqual(result["price_view"]["status"], "BUILT")
        self.assertIn("thinnest fair-odds band: sog 12/100", sched.console_line(result))
        again = sched.check_and_run("2026-11-01", config_path=root / "config.json", root=root, runner=runner)
        self.assertEqual((again["status"], again["price_view"]["status"]), ("CURRENT", "CURRENT"))
        self.assertEqual(len(calls), 2)

    def test_price_view_runs_for_a_current_report_and_its_failure_does_not_block(self):
        root = make_root(self, True, ["2026-10-31"])
        result = sched.check_and_run("2026-11-02", config_path=root / "config.json", root=root,
                                     runner=lambda *a, **k: SimpleNamespace(returncode=1, stdout="", stderr="boom"))
        self.assertEqual(result["status"], "CURRENT")
        self.assertEqual(result["price_view"], {"status": "BUILD_FAILED_NONBLOCKING", "as_of": "2026-10-31",
                                                "error": "boom"})
        self.assertIn("failed (non-blocking)", sched.console_line(result))

    def test_build_failure_and_bad_config_do_not_raise(self):
        root = make_root(self, True, [])
        failed = sched.check_and_run("2026-11-01", config_path=root / "config.json", root=root,
                                     runner=lambda *a, **k: SimpleNamespace(returncode=1, stdout="", stderr="boom"))
        self.assertEqual(failed["status"], "BUILD_FAILED_NONBLOCKING")
        (root / "bad.json").write_text("{}")
        self.assertEqual(sched.check_and_run("2026-11-01", config_path=root / "bad.json", root=root)["status"],
                         "SCHEDULE_ERROR")


def seg(gap: float, n: int = 100, band: str = ".55-.60") -> pd.DataFrame:
    return pd.DataFrame([{"lane": "sog", "line": 2.5, "selected_side": "OVER", "band": band, "n": n,
                          "wins": 50, "win_rate": 0.5, "predicted": 0.5 - gap, "gap": gap}])


class ImprovementLogTests(unittest.TestCase):
    def test_new_recurring_clear_and_manual_status(self):
        log, new, rec = ev.update_improvement_log({}, seg(-0.10), "2026-10-24")
        self.assertEqual((new, rec), (["IMP-001"], []))
        log, new, rec = ev.update_improvement_log(log, seg(-0.08), "2026-10-31")
        self.assertEqual((new, rec), ([], ["IMP-001"]))
        self.assertEqual(log["entries"][0]["weeks_flagged"], 2)
        log, _, _ = ev.update_improvement_log(log, seg(-0.08), "2026-10-31")   # same week rerun
        self.assertEqual(len(log["entries"][0]["history"]), 2)
        for week in ("2026-11-07", "2026-11-14", "2026-11-21"):
            log, _, _ = ev.update_improvement_log(log, seg(-0.01), week)
        self.assertEqual(log["entries"][0]["status"], "OPEN_CLEAR_3_WEEKS")
        log["entries"][0]["status"] = "TESTING"
        log, _, _ = ev.update_improvement_log(log, seg(-0.01), "2026-11-28")
        self.assertEqual(log["entries"][0]["status"], "TESTING")

    def test_two_sided_segments_are_separate_entries(self):
        both = pd.concat([seg(-0.10).assign(level="all"), seg(-0.10).assign(level="two_sided")])
        log, new, _ = ev.update_improvement_log({}, both, "2026-10-24")
        self.assertEqual(new, ["IMP-001", "IMP-002"])
        keys = {e["key"]: e for e in log["entries"]}
        self.assertEqual(keys["sog|2.5|OVER|.55-.60"]["level"], "all")
        self.assertEqual(keys["two_sided|sog|2.5|OVER|.55-.60"]["level"], "two_sided")
        # One call per week: an all-level flag does not mark the two-sided entry unflagged.
        log, _, recurring = ev.update_improvement_log(log, both, "2026-10-31")
        self.assertEqual(sorted(recurring), ["IMP-001", "IMP-002"])
        self.assertIn("(two-sided)", ev.render_log(log))

    def test_small_or_mild_segments_are_not_flagged(self):
        log, new, _ = ev.update_improvement_log({}, pd.concat([seg(-0.10, n=10), seg(-0.02, band=".60-.70")]), "2026-10-24")
        self.assertEqual((new, log["entries"]), ([], []))


if __name__ == "__main__":
    unittest.main()


class DailyRecordTests(unittest.TestCase):
    def test_daily_record_runs_the_builder_for_the_prior_slate_and_never_raises(self):
        root = make_root(self, True, [])
        calls = []

        def runner(cmd, **_):
            calls.append(cmd)
            out = {"status": "BUILT", "slate_date": "2026-12-09", "path": "p/record.md",
                   "picks": {"SOG 1.5": {"wl": "75-32", "roi_all": 0.086, "roi_four": 0.116}}}
            return SimpleNamespace(returncode=0, stdout="NHL_DAILY_RECORD=" + json.dumps(out), stderr="")
        result = sched.run_daily_record("2026-12-09", config_path=root / "config.json", root=root, runner=runner)
        self.assertEqual(calls[0][-3:], ["--slate", "2026-12-09", "--if-changed"])
        self.assertIn("SOG 1.5 75-32 +11.6%", sched.daily_record_line(result))
        failed = sched.run_daily_record("2026-12-09", config_path=root / "config.json", root=root,
                                        runner=lambda *a, **k: SimpleNamespace(returncode=1, stdout="", stderr="boom"))
        self.assertEqual(failed["status"], "BUILD_FAILED_NONBLOCKING")
        broken = sched.run_daily_record("2026-12-09", config_path=root / "missing.json", root=root, runner=runner)
        self.assertEqual(broken["status"], "BUILD_FAILED_NONBLOCKING")


class DailyRecordTableTests(unittest.TestCase):
    def test_picks_roi_counts_priced_rows_and_wl_counts_all(self):
        from backend.nhl.scripts import report_nhl_daily_record as rec
        frame = pd.DataFrame({"lane": "sog", "line": 1.5, "selected_side": ["OVER", "OVER", "UNDER"],
                              "win": [1, 0, 1], "decimal_price_all": [2.0, 1.9, None],
                              "decimal_price": [2.0, 1.9, None]})
        self.assertEqual(rec._wl(frame), "2-1")
        n, roi = rec._roi(frame, "decimal_price_all")
        self.assertEqual(n, 2)
        self.assertAlmostEqual(roi, 0.0)
        lines = rec.pick_table(frame, frame)
        self.assertTrue(any(l.startswith("| SOG 1.5 | Over | 1-1 | +0.0% (2)") for l in lines))
