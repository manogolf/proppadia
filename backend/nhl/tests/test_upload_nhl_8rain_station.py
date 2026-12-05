"""Station upload: dry run first, strict publish, guide retries, never an older file."""
import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from backend.nhl.scripts import upload_nhl_8rain_station as up

SLATE = "2026-12-04"
OK_DRY = {"outcome": "validated", "submitted": 3, "accepted": 3, "rejected": 0, "partial": False}
OK_PUB = {"outcome": "published", "submitted": 3, "accepted": 3, "rejected": 0, "partial": False,
          "cacheRefresh": "refreshed", "matchedGames": 1, "storedPredictions": "replaced"}


class StationUploadTests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(dir=up.ROOT / "tmp"))
        (self.tmp / SLATE).mkdir()
        self.old = self.write("20261204T084957187925EST_a")
        self.new = self.write("20261204T143517183860EST_b")
        for p in (mock.patch.object(up, "UPLOADS", self.tmp), mock.patch.object(up, "token", return_value="sat_x")):
            p.start()
            self.addCleanup(p.stop)

    def write(self, stamp):
        path = self.tmp / SLATE / f"nhl_8rain_raw_manual_upload_{SLATE}_{stamp}.csv"
        path.write_text("LEAGUE,DATE\n")
        return path

    def run_with(self, answers, **kw):
        calls = []

        def post(path, key, *, dry_run, notes=None, timeout=120):
            self.assertIsNone(notes)  # the station rejects a notes part ("Too many parts")
            calls.append((path.name, dry_run))
            status, body = answers.pop(0)
            return status, dict(body), "req"
        sleeps = []
        with mock.patch.object(up, "post", post), mock.patch("builtins.print"):
            code = up.upload(SLATE, sleep=sleeps.append, **kw)
        return code, calls, sleeps

    def logged(self):
        return [json.loads(l) for l in (self.tmp / SLATE / up.LOG_NAME).read_text().splitlines()]

    def test_dry_run_then_publish_the_newest_file(self):
        code, calls, _ = self.run_with([(200, OK_DRY), (200, OK_PUB)])
        self.assertEqual(code, 0)
        self.assertEqual(calls, [(self.new.name, True), (self.new.name, False)])
        self.assertEqual([e["dry_run"] for e in self.logged()], [True, False])

    def test_rejected_rows_stop_before_publishing(self):
        bad = {"outcome": "rejected", "rejected": 1, "errors": [{"row": 5, "message": "unknown player"}]}
        code, calls, _ = self.run_with([(422, bad)])
        self.assertEqual((code, calls), (1, [(self.new.name, True)]))
        self.assertEqual(self.logged()[0]["errors_first"], [{"row": 5, "message": "unknown player"}])

    def test_check_only_publishes_nothing(self):
        code, calls, _ = self.run_with([(200, OK_DRY)], check_only=True)
        self.assertEqual((code, len(calls)), (0, 1))

    def test_an_older_file_is_refused(self):
        with mock.patch.object(up, "post") as post, mock.patch("builtins.print"):
            self.assertEqual(up.upload(SLATE, self.old), 1)
        post.assert_not_called()

    def test_server_errors_retry_with_growing_waits(self):
        code, calls, sleeps = self.run_with([(200, OK_DRY), (None, {"error": "ConnectionError"}),
                                             (502, {"error": "bad gateway"}), (200, OK_PUB)])
        self.assertEqual(code, 0)
        self.assertEqual(sleeps, [30, 120])
        self.assertEqual(len(calls), 4)

    def test_rate_limit_waits_retry_after(self):
        code, _, sleeps = self.run_with([(429, {"retry_after": "45"}), (200, OK_DRY), (200, OK_PUB)])
        self.assertEqual((code, sleeps), (0, [45]))

    def test_a_4xx_is_never_retried(self):
        code, calls, sleeps = self.run_with([(200, OK_DRY), (401, {"error": "token"})])
        self.assertEqual((code, len(calls), sleeps), (1, 2, []))

    def test_retries_stop_when_a_newer_file_appears(self):
        def post(path, key, *, dry_run, notes=None, timeout=120):
            return (200, dict(OK_DRY), "r") if dry_run else (503, {"error": "busy"}, "r")
        with mock.patch.object(up, "post", post), mock.patch("builtins.print"):
            code = up.upload(SLATE, sleep=lambda s: self.write("20261204T183000000000EST_c"))
        self.assertEqual(code, 1)
        self.assertEqual(self.logged()[-1]["attempt"], 1)

    def test_a_partial_publish_is_not_success(self):
        code, _, _ = self.run_with([(200, OK_DRY), (200, {**OK_PUB, "partial": True})])
        self.assertEqual(code, 1)


if __name__ == "__main__":
    unittest.main()
