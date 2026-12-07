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
        self.assertEqual(sorted(zip(o.margin, o.side, o.maker_price)), [(0.01, "Over", 0.47), (0.01, "Under", 0.51),
                                                                        (0.02, "Over", 0.46), (0.02, "Under", 0.50)])
        o = o[o.margin.eq(0.01)]
        over, under = o.set_index("side").loc["Over"], o.set_index("side").loc["Under"]
        self.assertAlmostEqual(over.fair_over, 0.48)       # (0.46 + 1 - 0.50) / 2
        self.assertEqual((over.maker_price, under.maker_price), (0.47, 0.51))
        self.assertEqual(over.contracts, pm.CONTRACTS)

    def test_anytime_goals_is_a_lane_at_half_a_goal_only(self):
        rows = book("g05", mtype="PLAYER_GOALS", strike="0.5", bid_over=0.25, bid_under=0.72) \
            + book("g15", mtype="PLAYER_GOALS", strike="1.5", bid_over=0.04, bid_under=0.94)
        o = pm.build_orders(pd.DataFrame(rows), [{"eventId": "e1", "startsTs": START}], slate_date="2026-11-27",
                            posted_at=NOW, observation="obs", already=set())
        self.assertEqual(set(o.market_id), {"g05"})       # strikes come from the API as text
        self.assertEqual(len(o), 2 * len(pm.MARGINS))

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
        self.assertEqual((len(o), o.best_bid_under.iloc[0]), (4, 0.50))

    def test_post_appends_and_never_reposts_a_market(self):
        with tempfile.TemporaryDirectory(dir="tmp") as d:
            root = Path(d).resolve()
            kw = dict(slate_date="2026-11-23", season=2026, posted_at=NOW, observation="obs")
            first = pm.post(root, pd.DataFrame(book()), [{"eventId": "e1", "startsTs": START}], **kw)
            again = pm.post(root, pd.DataFrame(book()), [{"eventId": "e1", "startsTs": START}], **kw)
            orders = pd.read_csv(root / "paper_maker/season=2026/slate_date=2026-11-23/orders.csv")
        self.assertEqual((first["orders_posted"], again["orders_posted"], len(orders)), (4, 0, 4))

    def test_skip_filter_marks_unexplained_gaps_and_role_down_sog_overs_from_the_latest_watch(self):
        import json
        rows = []
        for market, desc, mtype, strike in (("a", "Nicolas Roy 1.5 SHOTS_ON_GOAL", "SHOTS_ON_GOAL", 1.5),
                                            ("b", "John Carlson 1.5 SHOTS_ON_GOAL", "SHOTS_ON_GOAL", 1.5),
                                            ("c", "John Carlson 0.5 POINTS", "POINTS", 0.5),
                                            ("d", "Jonathan Lekkerimaki 0.5 POINTS", "POINTS", 0.5)):
            rows += [dict(r, description=desc) for r in book(market, mtype=mtype, strike=strike)]
        with tempfile.TemporaryDirectory(dir="tmp") as d:
            root = Path(d).resolve() / "novig"
            def watch(run, unexplained):
                f = root.parent / "input_watch/slate_date=2026-11-23" / f"run_id={run}" / "input_watch.json"
                f.parent.mkdir(parents=True)
                f.write_text(json.dumps({"role_changes": {"players": [{"player_name": "John Carlson", "direction": "DOWN"}]},
                                         "disagreements": {"lanes": {"sog": [{"player": p, "reasons": ["no input stands out; check"]}
                                                                             for p in unexplained]}}}))
            watch("nhldaily_20261123T163000000000Z_x", ["Nicolas Roy", "Jonathan Lekkerimäki"])
            watch("nhldaily_20261123T200000000000Z_y", ["Somebody Else"])          # after posting (19:30Z): not used
            pm.post(root, pd.DataFrame(rows), [{"eventId": "e1", "startsTs": START}], slate_date="2026-11-23",
                    season=2026, posted_at=NOW, observation="obs")
            o = pd.read_csv(root / "paper_maker/season=2026/slate_date=2026-11-23/orders.csv", keep_default_na=False)
        got = dict(zip(o.market_id + "-" + o.side, o.skip_reason))
        self.assertEqual(got, {"a-Over": "unexplained gap", "a-Under": "unexplained gap",
                               "b-Over": "role down Over", "b-Under": "",
                               "c-Over": "", "c-Under": "",                      # Points: role-down filter is SOG only
                               "d-Over": "unexplained gap", "d-Under": "unexplained gap"})   # accents ignored
        self.assertTrue(set(o.watch_run) == {"run_id=nhldaily_20261123T163000000000Z_x"})

    def test_summary_reports_all_kept_and_skipped(self):
        with tempfile.TemporaryDirectory(dir="tmp") as d:
            root = Path(d).resolve()
            folder = root / "paper_maker/season=2026/slate_date=2026-11-23"
            folder.mkdir(parents=True)
            base = dict(slate_date="2026-11-23", market_type="POINTS", strike=0.5, side="Over", status="WIN",
                        filled_contracts=1000, stake_usd=5.0, profit_usd=5.0, watch_run="r")
            pd.DataFrame([dict(base, skip_reason=""), dict(base, skip_reason="unexplained gap", profit_usd=-5.0, status="LOSS"),
                          dict(base, watch_run="", skip_reason="")]).to_csv(folder / "graded.csv", index=False)
            out = pm.summary(root)
        tot = out[out.line.eq("ALL")].set_index("orders_set")
        self.assertEqual(tot.loc["all", "orders"], 3)
        self.assertEqual((tot.loc["kept", "orders"], tot.loc["kept", "profit_usd"]), (1, 5.0))   # no watch run: neither set
        self.assertEqual((tot.loc["skipped", "orders"], tot.loc["skipped", "profit_usd"]), (1, -5.0))

    def test_model_columns_read_the_latest_upload_file_at_or_before_posting(self):
        """P2.65 (operator 2026-12-07): model probability and edge per order; measurement only, prices unchanged."""
        def upload(folder, stamp, rows):
            f = folder / f"nhl_8rain_raw_manual_upload_2026-11-23_{stamp}123456EST_abc.csv"
            pd.DataFrame([dict(LEAGUE="nhl", DATE="2026-11-23", HOME="h", AWAY="a", DOUBLEHEADER=0, SECTION="player_prop",
                               MARKET=m, SELECTOR=sel, POINT=pt, SIDE=sd, **{"WIN %": w}) for m, sel, pt, sd, w in rows]).to_csv(f, index=False)
        rows = []
        for market, desc, mtype, strike in (("a", "Ryan O'Reilly 0.5 POINTS", "POINTS", 0.5),
                                            ("b", "Tim Stuetzle 1.5 SHOTS_ON_GOAL", "SHOTS_ON_GOAL", 1.5),
                                            ("c", "Alex Wennberg 0.5 POINTS", "POINTS", 0.5),
                                            ("d", "Ryan O'Reilly 0.5 PLAYER_GOALS", "PLAYER_GOALS", 0.5)):
            rows += [dict(r, description=desc) for r in book(market, mtype=mtype, strike=strike)]
        with tempfile.TemporaryDirectory(dir="tmp") as d:
            root = Path(d).resolve() / "novig"
            up = root.parent / "8rain_uploads/2026-11-23"
            up.mkdir(parents=True)
            # posting 19:30Z = 14:30 ET: the 11:34 ET file is used, the 14:34 ET file is not
            upload(up, "20261123T113400", [("points", "ryan-o-reilly", 0.5, "over", "+150"), ("points", "ryan-o-reilly", 0.5, "under", "-150"),
                                           ("shots_on_goal", "tim-stutzle", 1.5, "over", "-300"), ("shots_on_goal", "tim-stutzle", 1.5, "under", "+300"),
                                           ("points", "alexander-wennberg", 0.5, "over", "+100"), ("points", "alexander-wennberg", 0.5, "under", "-100")])
            upload(up, "20261123T143400", [("points", "ryan-o-reilly", 0.5, "over", "+900"), ("points", "ryan-o-reilly", 0.5, "under", "-900")])
            pm.post(root, pd.DataFrame(rows), [{"eventId": "e1", "startsTs": START}], slate_date="2026-11-23",
                    season=2026, posted_at=NOW, observation="obs")
            o = pd.read_csv(root / "paper_maker/season=2026/slate_date=2026-11-23/orders.csv")
        o = o[o.margin.eq(0.01)]
        o = o.set_index(o.market_id + "-" + o.side)
        self.assertAlmostEqual(o.loc["a-Over", "model_p"], 0.4)
        self.assertAlmostEqual(o.loc["a-Over", "model_edge"], round(0.4 - o.loc["a-Over", "maker_price"], 4))
        self.assertAlmostEqual(o.loc["b-Under", "model_p"], 0.25)          # Stuetzle = Stutzle
        self.assertAlmostEqual(o.loc["c-Under", "model_p"], 0.5)           # Alex = Alexander Wennberg (only one A. Wennberg)
        self.assertTrue(pd.isna(o.loc["d-Over", "model_p"]) and pd.isna(o.loc["d-Over", "model_file"]))   # no goals model
        self.assertIn("20261123T113400", o.loc["a-Over", "model_file"])

    def test_summary_splits_model_for_and_against(self):
        with tempfile.TemporaryDirectory(dir="tmp") as d:
            root = Path(d).resolve()
            folder = root / "paper_maker/season=2026/slate_date=2026-12-06"
            folder.mkdir(parents=True)
            base = dict(slate_date="2026-12-06", market_type="POINTS", strike=0.5, side="Under", status="WIN", margin=0.01,
                        filled_contracts=1000, stake_usd=5.0, profit_usd=5.0, watch_run="r", skip_reason="")
            pd.DataFrame([dict(base, model_edge=0.11), dict(base, model_edge=-0.02, status="LOSS", profit_usd=-5.0),
                          dict(base, model_edge=None)]).to_csv(folder / "graded.csv", index=False)
            out = pm.summary(root)
        tot = out[out.line.eq("ALL")].set_index("orders_set")
        self.assertEqual((tot.loc["model_for", "orders"], tot.loc["model_for", "profit_usd"]), (1, 5.0))
        self.assertEqual((tot.loc["model_against", "orders"], tot.loc["model_against", "profit_usd"]), (1, -5.0))

    def test_rows_without_a_margin_are_the_one_point_ledger_and_margins_are_never_pooled(self):
        with tempfile.TemporaryDirectory(dir="tmp") as d:
            root = Path(d).resolve()
            base = dict(market_type="POINTS", strike=0.5, side="Over", status="WIN", filled_contracts=1000, stake_usd=5.0,
                        watch_run="r", skip_reason="")
            for day, rows in (("2026-11-30", [dict(base, profit_usd=1.0)]),
                              ("2026-12-02", [dict(base, margin=0.01, profit_usd=2.0), dict(base, margin=0.02, profit_usd=7.0)])):
                folder = root / f"paper_maker/season=2026/slate_date={day}"
                folder.mkdir(parents=True)
                pd.DataFrame([dict(r, slate_date=day) for r in rows]).to_csv(folder / "graded.csv", index=False)
            out = pm.summary(root)
            # an older orders.csv without the column gains it when a later capture appends
            folder = root / "paper_maker/season=2026/slate_date=2026-11-23"
            folder.mkdir(parents=True)
            pd.DataFrame([dict(market_id="old", side="Over", maker_price=0.4)]).to_csv(folder / "orders.csv", index=False)
            pm.post(root, pd.DataFrame(book()), [{"eventId": "e1", "startsTs": START}], slate_date="2026-11-23",
                    season=2026, posted_at=NOW, observation="obs")
            orders = pd.read_csv(folder / "orders.csv")
        tot = out[out.line.eq("ALL") & out.orders_set.eq("all")].set_index("margin").profit_usd.to_dict()
        self.assertEqual(tot, {0.01: 3.0, 0.02: 7.0})
        self.assertEqual(orders.margin.tolist(), [0.01, 0.01, 0.01, 0.02, 0.02])

    def test_grade_fills_from_takers_on_the_other_side_and_settles(self):
        o = pm.build_orders(pd.DataFrame(book()), [{"eventId": "e1", "startsTs": START}], slate_date="2026-11-23",
                            posted_at=NOW, observation="obs", already=set())
        post_ms = int(NOW.timestamp() * 1000)
        trades = pd.DataFrame({"outcome_id": ["m1-u", "m1-u", "m1-o", "m1-u"],
                               "ts": [post_ms - H, post_ms + H, post_ms + H, START + H],
                               "price": [0.60, 0.535, 0.49, 0.90], "qty": [9.0, 4.0, 3.0, 50.0]})
        # Over bid 0.47 is hit by Under takers paying more than 0.53: only the 0.535 taker inside the window (400 contracts)
        g = pm.grade_orders(o[o.margin.eq(0.01)], trades, {"m1": {"m1-o": "WIN", "m1-u": "LOSS"}}).set_index("side")
        self.assertEqual(g.loc["Over", "filled_contracts"], 400)
        self.assertAlmostEqual(g.loc["Over", "profit_usd"], 4.0 - 400 * 0.47 / 100)
        self.assertEqual(g.loc["Under", "filled_contracts"], 0)   # Over taker at 0.49 equals 1 - 0.51: behind the queue

    def test_a_void_settles_at_novigs_paid_value(self):
        o = pm.build_orders(pd.DataFrame(book()), [{"eventId": "e1", "startsTs": START}], slate_date="2026-11-23",
                            posted_at=NOW, observation="obs", already=set())
        post_ms = int(NOW.timestamp() * 1000)
        trades = pd.DataFrame({"outcome_id": ["m1-u"], "ts": [post_ms + H], "price": [0.535], "qty": [4.0]})
        g = pm.grade_orders(o[o.margin.eq(0.01)], trades, {"m1": {"m1-o": "0.371", "m1-u": "0.629"}}).set_index("side")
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
