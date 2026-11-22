"""Novig books trial (P2.65): slate window, book rows, trade filtering, observation output (no network)."""
import gzip
import io
import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import pandas as pd

from backend.nhl.scripts import collect_nhl_novig_books as nv

MARKET = {"marketId": "m1", "eventId": "e1", "description": "Tage Thompson 2.5 SHOTS_ON_GOAL", "marketType": "SHOTS_ON_GOAL",
          "strike": "2.5", "outcomes": [{"outcomeId": "o1", "name": "Over 2.5"}, {"outcomeId": "o2", "name": "Under 2.5"}]}
BOOK = {"marketId": "m1", "seq": 7, "orders": {"o1": [{"orderId": "a", "price": "0.37", "qty": 31500}],
                                               "o2": [{"orderId": "b", "price": "0.54", "qty": 4600},
                                                      {"orderId": "c", "price": "0.31", "qty": 200}]}}


class Response:
    def __init__(self, payload=None, text=None):
        self.payload, self.raw = payload, io.BytesIO((text or "").encode())

    def json(self):
        return self.payload

    def iter_lines(self, decode_unicode=False):
        return iter(self.raw.read().decode().splitlines())


class NovigBooksTest(unittest.TestCase):
    def test_slate_window_is_six_am_eastern_to_six_am(self):
        lo, hi = nv.slate_window("2026-11-22")
        self.assertEqual(hi - lo, 24 * 3600 * 1000)
        self.assertEqual(lo, 1795345200000)   # 2026-11-22 06:00 EST = 11:00 UTC

    def test_book_rows_name_each_outcome_and_level(self):
        rows = pd.DataFrame(nv.book_rows(MARKET, BOOK, "t"))
        self.assertEqual(rows.outcome.tolist(), ["Over 2.5", "Under 2.5", "Under 2.5"])
        self.assertEqual(rows.level.tolist(), [1, 1, 2])
        self.assertEqual(rows.qty.tolist(), [31500, 4600, 200])

    def test_trades_keep_nhl_single_outcome_rows_only(self):
        text = ("timestamp,outcomeId,marketId,contractSeries,league,marketType,tradeType,legs,cost,qty,side\n"
                "t,o1,m1,Ice Hockey Prop,NHL,SHOTS_ON_GOAL,STRAIGHT,1,37,100,TAKER\n"
                "t,o2,m1,Ice Hockey Prop,NHL,SHOTS_ON_GOAL,STRAIGHT,1,63,100,MAKER\n"
                "t,x,x,Parlay,,,COMBO,3,50,200,TAKER\n"
                "t,o9,m9,Basketball Moneyline,NBA,MONEY,STRAIGHT,1,45,100,TAKER\n")
        with tempfile.TemporaryDirectory(dir="tmp") as d, mock.patch.object(nv, "get", return_value=Response(text=text)):
            summary = nv.save_trades("2026-11-22", Path(d).resolve())
            rows = pd.read_csv(Path(d) / "trades/date=2026-11-22/nhl_trades.csv.gz")
        self.assertEqual((summary["rows_read"], summary["nhl_straight_rows"]), (4, 2))
        self.assertEqual(rows.side.tolist(), ["TAKER", "MAKER"])

    def test_main_books_slate_markets_of_modelled_types(self):
        lo, _ = nv.slate_window("2026-11-22")
        other = {**MARKET, "marketId": "m2", "marketType": "PLAYER_GOALS"}
        later = {**MARKET, "marketId": "m3", "eventId": "e2"}
        events = [{"eventId": "e1", "startsTs": lo + 1}, {"eventId": "e2", "startsTs": lo + 10 ** 9}]
        def fake_get(url, params=None, stream=False):
            if url.endswith("/catalog/markets"):
                return Response({"items": [MARKET, other, later]})
            if url.endswith("/catalog/events"):
                return Response({"items": events})
            return Response(BOOK)
        with tempfile.TemporaryDirectory(dir="tmp") as d, mock.patch.object(nv, "get", fake_get), \
                mock.patch.object(nv, "PAUSE_SECONDS", 0), \
                mock.patch("sys.argv", ["x", "--slate-date", "2026-11-22", "--no-trades", "--output-root", str(Path(d).resolve())]):
            self.assertEqual(nv.main(), 0)
            obs = next(Path(d).glob("season=2026/slate_date=2026-11-22/observation=*"))
            summary = json.loads((obs / "observation_summary.json").read_text())
            books = pd.read_csv(obs / "books.csv.gz")
            with gzip.open(obs / "markets.json.gz", "rt") as f:
                listed = json.load(f)
        self.assertEqual((summary["status"], summary["book_markets_requested"], summary["book_orders"]), ("COMPLETE", 1, 3))
        self.assertEqual(set(books.market_id), {"m1"})
        self.assertEqual(len(listed), 3)   # every listed market is kept for the trade-file map

    def test_after_the_trial_end_nothing_is_fetched(self):
        with mock.patch.object(nv, "get") as g, mock.patch("sys.argv", ["x", "--slate-date", "2027-01-01"]):
            self.assertEqual(nv.main(), 0)
        g.assert_not_called()


if __name__ == "__main__":
    unittest.main()
