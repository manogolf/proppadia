"""Novig season backfill (P2.65): rows, modelled-type filter, resumable lookups (no network)."""
import gzip
import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import pandas as pd

from backend.nhl.scripts import backfill_nhl_novig_history as bf


def write_trades(root: Path, day: str, rows: list[tuple[str, str]]) -> None:
    folder = root / "trades" / f"date={day}"
    folder.mkdir(parents=True)
    with gzip.open(folder / "nhl_trades.csv.gz", "wt") as f:
        f.write("marketId,marketType\n" + "".join(f"{m},{t}\n" for m, t in rows))


class BackfillTest(unittest.TestCase):
    def test_market_row_keeps_line_and_settled_outcomes(self):
        row = bf.market_row({"marketId": "m1", "eventId": "e1", "description": "Mark Stone 2.5 SHOTS_ON_GOAL",
                             "marketType": "SHOTS_ON_GOAL", "strike": "2.5", "status": "SETTLED",
                             "outcomes": [{"outcomeId": "o1", "name": "Over 2.5", "status": "LOSS"},
                                          {"outcomeId": "o2", "name": "Under 2.5", "status": "WIN"}]})
        self.assertEqual(json.loads(row["outcomes"])[1], {"outcome_id": "o2", "name": "Under 2.5", "status": "WIN"})

    def test_only_modelled_types_are_looked_up_once_and_reruns_skip_them(self):
        with tempfile.TemporaryDirectory(dir="tmp") as d:
            root = Path(d).resolve()
            write_trades(root, "2026-11-20", [("m1", "SHOTS_ON_GOAL"), ("m1", "SHOTS_ON_GOAL"), ("g1", "PLAYER_GOALS")])
            write_trades(root, "2026-11-21", [("m2", "POINTS")])
            calls = []
            def fake_get(path, params=None, key=None):
                calls.append(path)
                if "/events/" in path:
                    return {"eventId": "e1", "description": "A @ B", "league": "NHL", "status": "FINAL", "startsTs": 1}
                return {"marketId": path.rsplit("/", 1)[1], "eventId": "e1", "status": "SETTLED", "outcomes": []}
            args = ["x", "--root", str(root), "--skip-trades"]
            with mock.patch.object(bf.novig_api, "get", fake_get), mock.patch.object(bf.novig_api, "read_key", return_value=("k", None)), \
                    mock.patch.object(bf, "PAUSE_SECONDS", 0), mock.patch("sys.argv", args):
                bf.main()
                bf.main()
            self.assertEqual(sorted(c for c in calls if "/markets/" in c), ["/v3/history/markets/m1", "/v3/history/markets/m2"])
            self.assertEqual(sum("/events/" in c for c in calls), 1)
            self.assertEqual(len(pd.read_csv(root / "market_history/markets.csv")), 2)

    def test_market_types_and_dates_limit_the_lookups(self):
        with tempfile.TemporaryDirectory(dir="tmp") as d:
            root = Path(d).resolve()
            write_trades(root, "2026-10-31", [("g0", "PLAYER_GOALS")])
            write_trades(root, "2026-11-01", [("g1", "PLAYER_GOALS"), ("a1", "ASSISTS"), ("s1", "SHOTS_ON_GOAL")])
            calls = []
            def fake_get(path, params=None, key=None):
                calls.append(path)
                return {"marketId": path.rsplit("/", 1)[1], "outcomes": []}
            args = ["x", "--root", str(root), "--skip-trades", "--market-types", "PLAYER_GOALS,ASSISTS",
                    "--first-date", "2026-11-01", "--last-date", "2026-11-01"]
            with mock.patch.object(bf.novig_api, "get", fake_get), mock.patch.object(bf.novig_api, "read_key", return_value=("k", None)), \
                    mock.patch.object(bf, "PAUSE_SECONDS", 0), mock.patch("sys.argv", args):
                bf.main()
            self.assertEqual(sorted(calls), ["/v3/history/markets/a1", "/v3/history/markets/g1"])

    def test_unsettled_markets_are_not_saved_and_are_retried(self):
        with tempfile.TemporaryDirectory(dir="tmp") as d:
            root = Path(d).resolve()
            write_trades(root, "2026-11-24", [("m1", "POINTS"), ("m2", "POINTS"), ("m3", "POINTS")])
            hist = root / "market_history"; hist.mkdir()
            pd.DataFrame([{**{f: "" for f in bf.MARKET_FIELDS}, "market_id": "m1", "status": "OPEN", "outcomes": "[]"}]).to_csv(
                hist / "markets.csv", index=False, columns=bf.MARKET_FIELDS)
            status = {"m1": "SETTLED", "m2": "OPEN", "m3": "SETTLED"}
            calls = []
            def fake_get(path, params=None, key=None):
                calls.append(path); mid = path.rsplit("/", 1)[1]
                return {"marketId": mid, "status": status[mid], "outcomes": []}
            with mock.patch.object(bf.novig_api, "get", fake_get), mock.patch.object(bf.novig_api, "read_key", return_value=("k", None)), \
                    mock.patch.object(bf, "PAUSE_SECONDS", 0):
                r = bf.update_history(root, ["POINTS"], "2026-11-24", "2026-11-24", skip={"m3"})
                self.assertEqual(r, {"traded": 3, "looked_up": 2, "saved": 1, "unsettled": 1, "failed": 0, "pruned_unsettled": 1})
                saved = pd.read_csv(hist / "markets.csv")
                self.assertEqual(saved.market_id.tolist(), ["m1"])          # stale OPEN row replaced by the settled one
                bf.update_history(root, ["POINTS"], "2026-11-24", "2026-11-24", skip={"m3"})
            self.assertEqual([c.rsplit("/", 1)[1] for c in calls], ["m1", "m2", "m2"])   # m2 retried, m3 skipped as open


if __name__ == "__main__":
    unittest.main()
