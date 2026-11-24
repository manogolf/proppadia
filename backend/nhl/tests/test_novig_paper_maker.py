"""Daily Novig paper-maker ledger (P2.65): grid, posting window, fair price, fills, settlement (no network)."""
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from backend.nhl import novig_paper_maker as pm

NOW = datetime(2026, 11, 23, 19, 30, tzinfo=timezone.utc)
H = 3600_000
START = int(NOW.timestamp() * 1000) + 3 * H


def book(market="m1", mtype="POINTS", strike=0.5, bid_over=0.46, bid_under=0.50, event="e1"):
    return [dict(market_id=market, event_id=event, description=f"Player {strike} {mtype}", market_type=mtype, strike=strike,
                 outcome_id=f"{market}-o", outcome=f"Over {strike}", level=1, price=bid_over, qty=5000),
            dict(market_id=market, event_id=event, description=f"Player {strike} {mtype}", market_type=mtype, strike=strike,
                 outcome_id=f"{market}-u", outcome=f"Under {strike}", level=1, price=bid_under, qty=5000)]


class PaperMakerTest(unittest.TestCase):
    def test_grid_rounds_down_to_half_cents_in_the_middle(self):
        self.assertEqual(pm.grid_floor(0.4779), 0.475)
        self.assertEqual(pm.grid_floor(0.4800), 0.48)
        self.assertEqual(pm.grid_floor(0.0337), 0.033)

    def test_orders_price_from_the_bid_midpoint_inside_the_window_only(self):
        rows = book() + book("wide", bid_over=0.40, bid_under=0.45) + book("assists", mtype="ASSISTS") \
            + book("later", event="e2") + book("sog35", mtype="SHOTS_ON_GOAL", strike=3.5)
        events = [{"eventId": "e1", "startsTs": START}, {"eventId": "e2", "startsTs": START + 5 * H}]   # e2 is 8h out
        o = pm.build_orders(pd.DataFrame(rows), events, slate_date="2026-11-23", posted_at=NOW, observation="obs", already=set())
        self.assertEqual(set(o.market_id), {"m1"})        # wide spread, unmodelled type, too early, other strike: skipped
        over, under = o.set_index("side").loc["Over"], o.set_index("side").loc["Under"]
        self.assertAlmostEqual(over.fair_over, 0.48)       # (0.46 + 1 - 0.50) / 2
        self.assertEqual((over.maker_price, under.maker_price), (0.47, 0.51))
        self.assertEqual(over.contracts, pm.CONTRACTS)

    def test_price_levels_under_a_dollar_are_ignored(self):
        rows = book() + [dict(book()[1], price=0.505, qty=30, level=0)]   # 15-cent Under bid above the real 0.50
        o = pm.build_orders(pd.DataFrame(rows), [{"eventId": "e1", "startsTs": START}], slate_date="2026-11-23",
                            posted_at=NOW, observation="obs", already=set())
        self.assertEqual(o.best_bid_under.iloc[0], 0.50)
        self.assertAlmostEqual(o.fair_over.iloc[0], 0.48)

    def test_book_prices_and_quantities_sent_as_text_are_read_as_numbers(self):
        rows = [dict(r, price=str(r["price"]), qty=str(r["qty"])) for r in book()]   # as the live API sends them
        o = pm.build_orders(pd.DataFrame(rows), [{"eventId": "e1", "startsTs": START}], slate_date="2026-11-23",
                            posted_at=NOW, observation="obs", already=set())
        self.assertEqual((len(o), o.best_bid_under.iloc[0]), (2, 0.50))

    def test_post_appends_and_never_reposts_a_market(self):
        with tempfile.TemporaryDirectory(dir="tmp") as d:
            root = Path(d).resolve()
            kw = dict(slate_date="2026-11-23", season=2026, posted_at=NOW, observation="obs")
            first = pm.post(root, pd.DataFrame(book()), [{"eventId": "e1", "startsTs": START}], **kw)
            again = pm.post(root, pd.DataFrame(book()), [{"eventId": "e1", "startsTs": START}], **kw)
            orders = pd.read_csv(root / "paper_maker/season=2026/slate_date=2026-11-23/orders.csv")
        self.assertEqual((first["orders_posted"], again["orders_posted"], len(orders)), (2, 0, 2))

    def test_grade_fills_from_takers_on_the_other_side_and_settles(self):
        o = pm.build_orders(pd.DataFrame(book()), [{"eventId": "e1", "startsTs": START}], slate_date="2026-11-23",
                            posted_at=NOW, observation="obs", already=set())
        post_ms = int(NOW.timestamp() * 1000)
        trades = pd.DataFrame({"outcome_id": ["m1-u", "m1-u", "m1-o", "m1-u"],
                               "ts": [post_ms - H, post_ms + H, post_ms + H, START + H],
                               "price": [0.60, 0.535, 0.49, 0.90], "qty": [9.0, 4.0, 3.0, 50.0]})
        # Over bid 0.47 is hit by Under takers paying more than 0.53: only the 0.535 taker inside the window (400 contracts)
        g = pm.grade_orders(o, trades, {"m1": {"m1-o": "WIN", "m1-u": "LOSS"}}).set_index("side")
        self.assertEqual(g.loc["Over", "filled_contracts"], 400)
        self.assertAlmostEqual(g.loc["Over", "profit_usd"], 4.0 - 400 * 0.47 / 100)
        self.assertEqual(g.loc["Under", "filled_contracts"], 0)   # Over taker at 0.49 equals 1 - 0.51: behind the queue

    def test_a_void_settles_at_novigs_paid_value(self):
        o = pm.build_orders(pd.DataFrame(book()), [{"eventId": "e1", "startsTs": START}], slate_date="2026-11-23",
                            posted_at=NOW, observation="obs", already=set())
        post_ms = int(NOW.timestamp() * 1000)
        trades = pd.DataFrame({"outcome_id": ["m1-u"], "ts": [post_ms + H], "price": [0.535], "qty": [4.0]})
        g = pm.grade_orders(o, trades, {"m1": {"m1-o": "0.371", "m1-u": "0.629"}}).set_index("side")
        self.assertAlmostEqual(g.loc["Over", "return_usd"], 400 * 0.371 / 100)   # 400 contracts paid 0.371 each
        self.assertAlmostEqual(g.loc["Over", "profit_usd"], 400 * (0.371 - 0.47) / 100)
        self.assertEqual(g.loc["Under", "profit_usd"], 0.0)                       # unfilled: scored, no money

    def test_grade_pending_waits_for_the_trade_file_then_grades_once(self):
        with tempfile.TemporaryDirectory(dir="tmp") as d:
            root = Path(d).resolve()
            pm.post(root, pd.DataFrame(book()), [{"eventId": "e1", "startsTs": START}], slate_date="2026-11-23",
                    season=2026, posted_at=NOW, observation="obs")
            get = lambda m: {"outcomes": [{"outcomeId": "m1-o", "status": "LOSS"}, {"outcomeId": "m1-u", "status": "WIN"}]}
            self.assertEqual(pm.grade_pending(root, get), [])
            folder = root / "trades/date=2026-11-23"
            folder.mkdir(parents=True)
            pd.DataFrame({"timestamp": ["2026-11-23T20:00:00Z"], "outcomeId": ["m1-o"], "cost": [5.0], "qty": [10.0],
                          "side": ["TAKER"]}).to_csv(folder / "nhl_trades.csv.gz", index=False)
            done = pm.grade_pending(root, get)
            self.assertEqual(pm.grade_pending(root, get), [])
            summary = pd.read_csv(root / "paper_maker/summary.csv")
        self.assertEqual(done[0]["filled"], 1)                   # Under bid 0.51 hit by the Over taker at 0.50 > 0.49
        self.assertAlmostEqual(done[0]["profit_usd"], 10.0 - 1000 * 0.51 / 100)
        self.assertIn("ALL", set(summary.line))


if __name__ == "__main__":
    unittest.main()
