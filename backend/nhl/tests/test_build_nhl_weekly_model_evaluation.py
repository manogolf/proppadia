"""Weekly NHL model evaluation: record extraction, quality and segments."""
import json
import tempfile
import unittest
import unittest.mock
from unittest import mock
from pathlib import Path

import pandas as pd

from backend.nhl.scripts import build_nhl_weekly_model_evaluation as ev


def summary(ml_ref, ml_chal, hgb_role="PRODUCTION"):
    return {"models": {
        "moneyline": {"reference": {"correct": 3, "incorrect": 1, "model_identity": ml_ref},
                      "challenger": {"correct": 3, "incorrect": 1, "model_identity": ml_chal}},
        "sog": {"reference": {"overall": {"wins": 8, "losses": 2}},
                "A_ARM": {"overall": {"wins": 7, "losses": 3}},
                "REFERENCE": {"overall": {"wins": 0, "losses": 0}}},
        "points": {"authority_context": {"hgb_evaluation": {"role": hgb_role, "metrics": {
            "selected_side_record": {"wins": 9, "losses": 1}},
            "phoenix_same_capture_selected_side_record": {"wins": 4, "losses": 6}}}},
        "saves": {"reference": {"overall": {"wins": 5, "losses": 5}}}}}


V3 = {"model_version": "V3"}


class RecordTests(unittest.TestCase):
    def test_same_model_in_two_roles_counts_once_and_empty_models_drop(self):
        frame = ev.model_records({"2026-10-20": summary(V3, V3)})
        ml = frame[frame.lane == "moneyline"]
        self.assertEqual(ml.model.tolist(), ["V3"])
        self.assertEqual((int(ml.wins.sum()), int(ml.losses.sum())), (3, 1))
        self.assertNotIn("shadow: REFERENCE", frame.model.tolist())
        self.assertIn("shadow: A_ARM", frame.model.tolist())

    def test_control_names_label_models_and_shadow_hgb_days_are_excluded(self):
        frame = ev.model_records({"2026-10-05": summary({"control_name": "V2"}, V3, hgb_role="SHADOW")})
        self.assertEqual(sorted(frame[frame.lane == "moneyline"].model), ["V2", "V3"])
        self.assertFalse((frame.lane == "points").any())
        self.assertFalse((frame.lane == "sog").any())  # before the SOG season start


    def test_shrunk_rate_shadow_counts_its_latest_pregame_record(self):
        s = summary(V3, V3)
        s["sog_shrunk_rate_k180_shadow"] = {"status": "COMPLETE", "latest_pregame": {"overall": {"wins": 9, "losses": 1}}}
        frame = ev.model_records({"2026-10-20": s})
        row = frame[frame.model == "shadow: SHRUNK_180 (latest pregame)"]
        self.assertEqual((int(row.wins.sum()), int(row.losses.sum())), (9, 1))

    def test_hgb_count_shadow_counts_its_latest_pregame_record(self):
        s = summary(V3, V3)
        s["sog_count_hgb_shadow"] = {"status": "COMPLETE", "latest_pregame": {"overall": {"wins": 8, "losses": 2}}}
        row = ev.model_records({"2026-10-20": s})
        row = row[row.model == "shadow: HGB count model (latest pregame)"]
        self.assertEqual((int(row.wins.sum()), int(row.losses.sum())), (8, 2))


    def test_moneyline_shadow_records_come_from_grade_packages_latest_grade_wins(self):
        import tempfile
        from pathlib import Path
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            for name, ts, correct in (("grade=a", "2026-10-21T08:00:00Z", [True, True]),
                                      ("grade=b", "2026-10-21T09:00:00Z", [False, True])):
                d = root / "state=x" / name; d.mkdir(parents=True)
                pd.DataFrame({"slate_date": ["2026-10-20"] * 2, "game_id": [1, 2], "correct": correct,
                              "evaluation_status": ["REGULAR_SEASON_GRADED"] * 2,
                              "control_name": ["V2"] * 2, "grading_timestamp_utc": [ts] * 2}
                             ).to_csv(d / "graded_moneyline_shadow_results.csv", index=False)
            extra = ev.moneyline_shadow_records(root)
            self.assertEqual(extra.to_dict("records"), [
                {"slate_date": "2026-10-20", "lane": "moneyline", "model": "V2", "wins": 1, "losses": 1}])
            frame = ev.model_records({"2026-10-20": summary(V3, V3)}, extra)
            row = frame[frame.model == "V2"]
            self.assertEqual((int(row.wins.sum()), int(row.losses.sum())), (1, 1))
            # A day the summary already covers keeps the summary's record.
            covered = summary({"control_name": "V2"}, V3)
            frame = ev.model_records({"2026-10-20": covered}, extra)
            row = frame[frame.model == "V2"]
            self.assertEqual((int(row.wins.sum()), int(row.losses.sum())), (3, 1))


class QualityTests(unittest.TestCase):
    def setUp(self):
        self.rows = ev.enrich(pd.DataFrame({
            "slate_date": ["2026-10-20"] * 4, "game_id": [1, 1, 2, 2], "player_id": [1, 2, 3, 4],
            "line": [1.5, 1.5, 1.5, 1.5], "p_over": [0.8, 0.2, 0.6, 0.3],
            "selected_side": ["OVER", "UNDER", "OVER", "UNDER"],
            "grading_state": ["WIN", "WIN", "LOSS", "LOSS"]}).assign(lane="sog"))

    def test_quality_uses_over_outcomes_and_pick_confidence(self):
        q = ev.quality(self.rows)
        self.assertEqual((q["wins"], q["losses"]), (2, 2))
        self.assertAlmostEqual(q["mean_pick_probability"], (0.8 + 0.8 + 0.6 + 0.7) / 4)
        # y_over: 1, 0, 0, 1
        self.assertAlmostEqual(q["brier"], ((0.8 - 1) ** 2 + 0.2 ** 2 + 0.6 ** 2 + (0.3 - 1) ** 2) / 4)

    def test_segments_report_gap_and_respect_minimum(self):
        seg = ev.segments(self.rows, min_n=1)
        self.assertTrue((seg.gap == seg.win_rate - seg.predicted).all())
        self.assertTrue(ev.segments(self.rows, min_n=5).empty)

    def test_render_has_every_section(self):
        records = ev.model_records({"2026-10-20": summary(V3, V3)})
        text = ev.render("2026-10-20", ["2026-10-20"], records, self.rows, "NHL PULSE x: PASS")
        for heading in ("Where every model stands", "Probability quality", "Two-sided lines",
                        "By line and side", "Areas for improvement", "Data health", "Not yet covered"):
            self.assertIn(heading, text)

    def test_two_sided_marking_and_report_level(self):
        rows = self.rows.copy()
        rows["two_sided"] = ev.mark_two_sided(rows, [[1, 1, 1.5], [2, 3, 1.5]])
        self.assertEqual(rows.two_sided.tolist(), [True, False, True, False])
        self.assertTrue(ev.mark_two_sided(rows, None).isna().all())
        two = ev.two_sided_rows(rows)
        self.assertEqual(ev.quality(two)["n"], 2)
        self.assertTrue(ev.two_sided_rows(self.rows).empty)  # no evidence column
        records = ev.model_records({"2026-10-20": summary(V3, V3)})
        text = ev.render("2026-10-20", ["2026-10-20"], records, rows, None)
        # 2 of 4 settled picks were two-sided: one win, one loss.
        self.assertIn("| sog | week | 2 | 50.0% | 1-1 | 50.0% |", text)
        self.assertIn("| sog | 1.5 | OVER | 1-1 | 1-1 | 1-1 | 50.0% | 1-1 | 50.0% |", text)

    def test_gap_bands_and_table_compare_model_with_market(self):
        rows = self.rows.copy()
        # p_over 0.8 OVER vs market 0.6 (gap +20); 0.2 UNDER vs market 0.33 over -> 0.67 under (+13);
        # 0.6 OVER vs 0.55 (+5); 0.3 UNDER vs market 0.10 over -> 0.90 under (-20).
        keys = [[1, 1, 1.5, 0.6], [1, 2, 1.5, 0.33], [2, 3, 1.5, 0.55], [2, 4, 1.5, 0.10]]
        rows["market_p_over"] = ev.market_p_over(rows, keys)
        rows = ev.enrich(rows.drop(columns=["win", "p_pick", "y_over", "band"]))
        self.assertEqual(rows.gap_band.tolist(), ["over 15 above", "10-15 above", "within 10", "model 10+ below"])
        table = ev.gap_table(rows, ["2026-10-20"])
        self.assertEqual(list(table.gap_band), ["model 10+ below", "within 10", "10-15 above", "over 15 above"])
        top = table[table.gap_band.eq("over 15 above")].iloc[0]
        self.assertEqual((top.wins, top.losses), (1, 0))
        self.assertAlmostEqual(top.market_p, 0.6)
        text = ev.render("2026-10-20", ["2026-10-20"], ev.model_records({"2026-10-20": summary(V3, V3)}), rows, None)
        self.assertIn("Model vs market by gap", text)
        self.assertIn("| sog | over 15 above | OVER | 1-0 | 1-0 |", text)

    def test_searches_compare_wins_with_model_market_and_price(self):
        """Station searches as saved 2026-12-07: SOG Over 1.5 fair -500..-133 Edge 6-10, Points Under 0.5 fair -122..-100
        EV 0-10, all after Novig's taker fee (3% x (1 - P) of the stake)."""
        import numpy as np
        rows = pd.DataFrame({
            "lane": ["sog", "sog", "sog", "points", "points"], "line": [1.5, 1.5, 1.5, 0.5, 0.5],
            "selected_side": ["OVER", "OVER", "OVER", "UNDER", "UNDER"],
            "slate_date": ["2026-11-15", "2026-11-16", "2026-11-16", "2026-11-16", "2026-11-16"],
            "p_pick": [0.70, 0.66, 0.70, 0.52, 0.52], "market_p_pick": [0.66, 0.55, np.nan, 0.50, 0.50],
            # SOG at 1.60: net 1.5822, edge 0.70-0.632 = 6.8 qualifies; 0.66 is 2.8 (no); no market drops.
            # Points at 2.00: net 1.9704, EV +2.5% qualifies; at 1.80 EV is negative (no)
            "decimal_price": [1.60, 1.60, 1.60, 2.00, 1.80], "win": [1, 0, 1, 0, 1]})
        table = ev.search_table(rows, ["2026-11-16"]).set_index("search")
        sog = table.loc["SOG Over 1.5"]
        self.assertEqual((sog.plays, sog.wins, sog.losses, sog.week_wins), (1, 1, 0, 0))
        self.assertAlmostEqual(sog.market_p, 0.66)
        self.assertAlmostEqual(sog.roi, 1.60 / (1 + 0.03 * (1 - 1 / 1.60)) - 1)   # paid after the fee
        self.assertAlmostEqual(sog.price_beats_market, 1.0)
        pts = table.loc["Points Under 0.5"]
        self.assertEqual((pts.plays, pts.losses), (1, 1))
        # an edge of 10+ points is outside the SOG Over search now (operator: Edge 6 to 10)
        wide = ev.search_table(rows.assign(decimal_price=1.40), ["2026-11-16"])
        self.assertNotIn("SOG Over 1.5", set(wide.search) if len(wide) else set())
        text = ev.render("2026-11-16", ["2026-11-16"], ev.model_records({"2026-11-16": summary(V3, V3)}),
                         rows.assign(grading_state="WIN", p_over=0.6, y_over=1, band="x", two_sided=True), None)
        self.assertIn("## Your searches vs the market", text)
        self.assertIn("| SOG Over 1.5 | 1 |", text)

    def test_fair_blank_searches_use_both_sides_of_each_prediction(self):
        """SOG Under 1.5 EV 10+ with no fair range takes Unders the model makes the underdog (operator 2026-12-07)."""
        rows = pd.DataFrame({"lane": ["sog", "sog"], "line": [1.5, 1.5], "selected_side": ["UNDER", "UNDER"],
                             "slate_date": ["2026-12-06"] * 2, "p_side": [0.45, 0.45], "market_p_side": [0.40, 0.40],
                             # 2.50: net 2.4558, EV +10.5% (in); 2.40: net 2.3585, EV +6.1% (out)
                             "decimal_price": [2.50, 2.40], "win": [1, 0]})
        t = ev.search_table(rows, ["2026-12-06"]).set_index("search")
        self.assertEqual((t.loc["SOG Under 1.5", "plays"], t.loc["SOG Under 1.5", "wins"]), (1, 1))
        self.assertAlmostEqual(t.loc["SOG Under 1.5", "model_p"], 0.45)

    def test_prices_attach_to_the_selected_side_at_my_books_only(self):
        rows = pd.DataFrame({"lane": ["sog"], "game_id": [1], "player_id": [2], "line": [1.5], "selected_side": ["OVER"]})
        prices = pd.DataFrame({"lane": ["sog"] * 3, "game_id": [1] * 3, "player_id": [2] * 3, "line": [1.5] * 3,
                               "quote_side": ["OVER", "OVER", "UNDER"], "price_scope": ["all_books", "my_books", "my_books"],
                               "decimal_price": [1.9, 1.8, 2.1]})
        self.assertEqual(ev.attach_prices(rows, prices).tolist(), [1.8])
        self.assertEqual(ev.attach_prices(rows, prices, "all_books").tolist(), [1.9])

    def test_ev_grid_covers_both_sides_in_ten_point_bands(self):
        rows = pd.DataFrame({"lane": ["sog"], "line": [1.5], "selected_side": ["OVER"], "p_over": [0.60], "win": [1]})
        both = ev.both_sides(rows)
        self.assertEqual(both.selected_side.tolist(), ["OVER", "UNDER"])
        self.assertEqual(both.win.tolist(), [1, 0])
        both["price"] = [2.0, 3.0]          # Over EV 0.6x2-1 = +20%, Under EV 0.4x3-1 = +20%
        g = ev.ev_grid(both, "price").set_index("side")
        self.assertEqual(g.loc["OVER"].ev_band, "20..30")
        self.assertAlmostEqual(g.loc["OVER"].roi, 1.0)
        self.assertAlmostEqual(g.loc["UNDER"].roi, -1.0)

    def test_weeks_end_on_the_report_saturday(self):
        self.assertEqual(ev.week_ending("2026-12-05", "2026-12-05"), "2026-12-05")
        self.assertEqual(ev.week_ending("2026-11-29", "2026-12-05"), "2026-12-05")
        self.assertEqual(ev.week_ending("2026-11-28", "2026-12-05"), "2026-11-28")

    def test_v2_rescore_gives_both_sides_of_each_line_before_the_cutover(self):
        import tempfile
        from pathlib import Path
        with tempfile.TemporaryDirectory(dir="tmp") as d:
            f = Path(d) / "live_rows.csv"
            pd.DataFrame({"game_id": [1, 2], "player_id": [9, 9], "game_date": ["2026-11-10", "2026-11-15"],
                          "shots_on_goal": [2.0, 5.0], "V2": [2.0, 2.0]}).to_csv(f, index=False)
            r = ev.sog_v2_rescored("2026-11-15", f)
        self.assertEqual(len(r), 6)                      # one slate x 3 lines x 2 sides
        o = r[(r.line == 1.5) & r.selected_side.eq("OVER")].iloc[0]
        self.assertEqual(int(o.win), 1)                  # 2 shots > 1.5
        self.assertAlmostEqual(float(o.p_side), 1 - 3 * 2.718281828 ** -2, places=6)   # P(X >= 2 | mean 2)

    def test_weekly_view_shows_last_week_current_week_and_past_four(self):
        rows = pd.DataFrame({"lane": ["sog"] * 2, "line": [1.5] * 2, "selected_side": ["OVER"] * 2,
                             "slate_date": ["2026-11-28", "2026-12-01"], "p_side": [0.6, 0.6], "win": [1, 0],
                             "decimal_price": [2.0, 2.0], "decimal_price_all": [2.0, 2.0], "market_books": [2, 2]})
        g = ev.weekly_grid(rows, "2026-12-05")
        self.assertEqual(sorted(g[g.books.eq("All books")].week), ["2026-11-28", "2026-12-05"])
        text = ev.render_weeks(g, "2026-12-05", {"2026-11-28"})
        self.assertIn("| Side | EV | All last week | All current week | All past 4 weeks | Four last week |", text)
        self.assertIn("| Over | +20 to +30 | +100.0 (1) | -100.0 (1) | 0.0 (2) | +100.0 (1) | -100.0 (1) | 0.0 (2) |", text)
        self.assertIn("* SOG is MATCHUP_SOG; before it became production on 2026-12-13", text)
        with unittest.mock.patch("backend.nhl.sog_hgb_count_model.PRODUCTION_DERIVED", None):   # rollback to V2
            self.assertIn("* includes SOG V2's rescored predictions", ev.render_weeks(g, "2026-12-05", {"2026-11-28"}))
        month = ev.render_month(g, "2026-12-05", set())
        self.assertIn("| Side | EV | All month | All season | Four month | Four season |", month)
        self.assertIn("| Over | +20 to +30 | 0.0 (2) | 0.0 (2) | 0.0 (2) | 0.0 (2) |", month)
        self.assertTrue(ev.is_month_week("2026-12-05"))
        self.assertTrue(ev.is_month_week("2027-01-02"))
        self.assertFalse(ev.is_month_week("2026-12-12"))
        self.assertEqual(ev.band_label("-40..-30"), "−40 to −30")
        self.assertEqual(ev.band_label("-10..0"), "−10 to 0")

    def test_findings_get_this_review_numbers_and_items_are_listed(self):
        rows = pd.DataFrame({"lane": ["sog"] * 2, "line": [1.5] * 2, "selected_side": ["UNDER"] * 2,
                             "slate_date": ["2026-11-28", "2026-12-01"], "p_side": [0.6, 0.6], "win": [1, 1],
                             "decimal_price": [2.0, 2.0], "decimal_price_all": [2.0, 2.0], "market_books": [2, 2]})
        register = {"baseline_week": "2026-12-05", "first_decisions": "2026-12-13", "findings": [{"id": "F1", "finding": "SOG 1.5 Under wins", "lane": "sog", "line": 1.5,
                                  "sides": ["UNDER"], "bands": ["20..30"], "books": ["Your four books"],
                                  "source": "grid", "decision": "KEEP", "decided": "operator 2026-12-13"},
                                 {"id": "F2", "finding": "SOG 1.5 Over", "lane": "sog", "line": 1.5,
                                  "sides": ["OVER"], "bands": ["20..30"], "books": ["All books"],
                                  "source": "grid", "decision": "PENDING", "decided": ""}],
                    "items": [{"backlog": "P2.98", "item": "Skip test", "kind": "forward test", "status": "counting",
                               "check": "weekly"}]}
        g = ev.weekly_grid(rows, "2026-12-05")
        text = ev.render_weeks(g, "2026-12-05", set(), register)
        self.assertIn("| F1 | KEEP (operator 2026-12-13) | SOG 1.5 Under wins | Four | +100.0 (1) | +100.0 (1) | +100.0 (2) |", text)
        self.assertIn("| F2 | PENDING | SOG 1.5 Over | All | – | – | – |", text)
        self.assertLess(text.index("| F2 |"), text.index("| F1 |"))            # Over before Under
        self.assertIn("Baseline: week ending 2026-12-05; decisions start at the 2026-12-13 review.", text)
        self.assertIn("| P2.98 | Skip test | forward test | counting | weekly |", text)
        month = ev.render_month(g, "2026-12-05", set(), register)
        self.assertIn("| F1 | KEEP (operator 2026-12-13) | SOG 1.5 Under wins | Four | +100.0 (2) | +100.0 (2) |", month)
        self.assertNotIn("P2.98", month)
        self.assertTrue(ev.load_register()["findings"])     # the committed register parses

    def test_saves_rows_price_both_sides_and_count_two_sided_books(self):
        import tempfile
        from pathlib import Path
        from unittest import mock
        cand = [{"slate_date": "2026-12-04", "market_key": "goalie_saves", "model_role": "PRODUCTION", "game_id": "1",
                 "goalie_id": "9", "market_line": "24.5", "probability_over": 0.6, "outcome_side": "OVER",
                 "outcome_status": "SETTLED"},
                {"slate_date": "2026-12-04", "market_key": "goalie_saves", "model_role": "PRODUCTION", "game_id": "1",
                 "goalie_id": "8", "market_line": "24.5", "probability_over": 0.5, "outcome_side": "",
                 "outcome_status": "VOID"}]
        q = lambda book, side, dec: {"game_id": "1", "goalie_id": "9", "market_line": "24.5", "quote_side": side,
                                     "sportsbook_key": book, "decimal_price": dec, "implied_probability": 1 / dec}
        quotes = [q("fanduel", "OVER", 1.9), q("fanduel", "UNDER", 1.9), q("novig", "OVER", 2.0),
                  q("novig", "UNDER", 1.95), q("draftkings", "OVER", 2.1)]
        ce = ev.two_sided_lines.candidate_export
        with tempfile.TemporaryDirectory(dir="tmp") as d, \
                mock.patch.object(ev, "CACHE", Path(d)), mock.patch.object(ev, "OPERATIONAL", Path(d)), \
                mock.patch.object(ce, "scope_regular_season_pregame", lambda rows: (rows, None)), \
                mock.patch.object(ce, "deduplicate_candidates", lambda rows: rows), \
                mock.patch.object(ce, "deduplicate_quotes", lambda rows: rows), \
                mock.patch.object(ce, "load_retained_quotes", lambda root, rows, price_both_sides: (quotes, None)):
            r = ev.saves_ev_rows("2026-12-04", lambda: cand)
        self.assertEqual(len(r), 2)                                   # the void goalie is left out; two sides
        over = r[r.selected_side.eq("OVER")].iloc[0]
        under = r[r.selected_side.eq("UNDER")].iloc[0]
        self.assertEqual((int(over.win), int(under.win)), (1, 0))
        self.assertAlmostEqual(float(under.p_side), 0.4)
        self.assertEqual((float(over.decimal_price), float(over.decimal_price_all)), (2.0, 2.1))   # novig vs draftkings
        self.assertEqual(int(over.market_books), 2)                   # fanduel and novig price both sides

    def test_each_table_names_the_books_behind_its_prices(self):
        rows = pd.DataFrame({"lane": ["sog"], "line": [1.5], "selected_side": ["OVER"], "slate_date": ["2026-12-01"],
                             "p_side": [0.6], "win": [1], "decimal_price": [2.0], "decimal_price_all": [2.0], "market_books": [2]})
        prices = pd.DataFrame({"lane": ["sog", "sog", "sog", "sog"], "line": [1.5, 1.5, 2.5, 1.5],
                               "price_scope": ["all_books", "my_books", "all_books", "all_books"],
                               "sportsbook_key": ["draftkings", "novig", "fanduel", "betmgm"]})
        books = ev.book_days([prices.iloc[:3].assign(day="2026-12-01"), prices.iloc[3:].assign(day="2026-10-01")],
                             pd.DataFrame())
        text = ev.render_weeks(ev.weekly_grid(rows, "2026-12-05"), "2026-12-05", set(), None, books)
        self.assertIn("All books: DraftKings.  \nFour books: Novig.", text)   # 2.5 and an old week left out

    def test_grid_splits_market_lines_from_thin_lines(self):
        rows = pd.DataFrame({"game_id": [1, 1], "player_id": [2, 3], "line": [1.5, 1.5]})
        books = ev.market_books(rows, [[1, 2, 1.5, 3]])
        self.assertEqual(books.tolist(), [3, 0])
        self.assertEqual(ev.market_split(books).tolist(), [ev.MARKET_SPLIT[0][0], ev.MARKET_SPLIT[1][0]])
        grid_rows = pd.DataFrame({"lane": ["sog"] * 2, "line": [1.5] * 2, "selected_side": ["OVER"] * 2,
                                  "slate_date": ["2026-12-01"] * 2, "p_side": [0.6, 0.6], "win": [1, 0],
                                  "decimal_price": [2.0, 2.0], "decimal_price_all": [2.0, 2.0], "market_books": [2, 1]})
        text = ev.render_weeks(ev.weekly_grid(grid_rows, "2026-12-05"), "2026-12-05", set())
        self.assertIn("| Over | +20 to +30 | – | +100.0 (1) |", text)        # only the market line (2 books) is shown
        self.assertNotIn("-100.0", text)

    def test_placed_wagers_read_the_week_from_station_dailies(self):
        import tempfile
        from pathlib import Path
        with tempfile.TemporaryDirectory(dir="tmp") as d:
            pd.DataFrame({"Wager ID": [1, 1, 2, 3], "League": ["NHL"] * 4,
                          "Event Date": ["2026-11-16 19:00", "2026-11-16 19:00", "2026-11-16 19:00", "2026-11-10 19:00"],
                          "Bet": ["Over A B Shots On Goal 1.5"] * 2 + ["Under C D Points 0.5", "Over E F Points 0.5"],
                          "Grade": ["L", "W", "L", "W"], "No-Vig": [-150, -150, -120, -150], "Odds": [-110, -110, 100, -110],
                          "Amount": [10, 10, 10, 10], "Net P/L": [-10, 9.09, -10, 9.09]}).to_csv(Path(d) / "8rainstation_daily_x.csv", index=False)
            p = ev.placed_wagers(["2026-11-16"], Path(d))
        self.assertEqual(sorted(zip(p.lane, p.selected_side, p.win)), [("points", "UNDER", 0), ("sog", "OVER", 1)])
        self.assertAlmostEqual(float(p[p.lane.eq("sog")].p_side.iloc[0]), 0.6)

    def test_week_searches_show_all_books_then_the_four_books(self):
        rows = pd.DataFrame({
            "lane": ["sog", "sog"], "line": [1.5, 1.5], "selected_side": ["OVER", "OVER"],
            "slate_date": ["2026-11-15", "2026-11-16"], "p_pick": [0.70, 0.70], "market_p_pick": [0.60, 0.60],
            # this week's play qualifies at the all-books price (edge 6.8 after the fee) but not at the four books' (0.4)
            "decimal_price_all": [1.60, 1.60], "decimal_price": [1.60, 1.45], "win": [1, 0]})
        table = ev.week_search_table(rows, ["2026-11-16"])
        self.assertEqual(table.books.tolist(), ["All books"])
        self.assertEqual((table.plays[0], table.losses[0]), (1, 1))
        text = ev.render("2026-11-16", ["2026-11-16"], ev.model_records({"2026-11-16": summary(V3, V3)}),
                         rows.assign(grading_state="WIN", p_over=0.6, y_over=1, band="x", two_sided=True), None)
        self.assertIn("## Your searches this week (all books, then your four books)", text)
        self.assertIn("| All books | SOG Over 1.5 | 1 | 0-1 |", text)
        self.assertIn("## Week from zero: every prediction by EV band", text)

    def test_keys_without_a_market_price_still_mark_two_sided(self):
        keys = [[1, 1, 1.5], [1, 2, 1.5, None]]
        self.assertEqual(ev.mark_two_sided(self.rows, keys).tolist(), [True, True, False, False])
        self.assertTrue(ev.market_p_over(self.rows, keys).isna().all())

    def test_formula_shadow_rows_are_graded_on_the_shadow_side(self):
        import tempfile
        from unittest import mock
        shadow = pd.DataFrame({"game_id": [1, 1], "player_id": [7, 8], "line": [1.5, 2.5],
                               "shadow_p_over": [0.3, 0.7], "official_sog": [1, 2]})
        with tempfile.TemporaryDirectory(dir=ev.ROOT / "tmp") as temp, \
                mock.patch.object(ev, "CACHE", Path(temp)), \
                mock.patch.object(ev.baseline, "_package", return_value=Path(temp)), \
                mock.patch("backend.nhl.sog_shrunk_rate_shadow.latest_pregame_rows", return_value=shadow):
            rows = ev.formula_shadow_rows("2026-10-26", {"summary_identity": "x" * 20, "reconciliation_package": "p"})
        # 0.3 -> UNDER 1.5 with 1 shot: WIN; 0.7 -> OVER 2.5 with 2 shots: LOSS.
        self.assertEqual(rows.selected_side.tolist(), ["UNDER", "OVER"])
        self.assertEqual(rows.grading_state.tolist(), ["WIN", "LOSS"])


class PulseTests(unittest.TestCase):
    def _revision(self, root, day):
        folder = root / f"as_of={day}"
        folder.mkdir(parents=True)
        (folder / "summary.json").write_text(json.dumps({"revision": 3, "artifact_audit": {},
            "production_evidence_counts_by_lane": {"sog": {"INVALID_PRODUCTION_TRANSITION_EVIDENCE": 0}}}))

    def test_pulse_older_than_the_report_is_marked_stale(self):
        with tempfile.TemporaryDirectory(dir=ev.ROOT / "tmp") as temp, \
                mock.patch("backend.nhl.scripts.extend_nhl_player_performance_pulse.verdict_line",
                           return_value="NHL PULSE x: PASS"):
            root = Path(temp)
            self._revision(root, "2026-10-25")
            self.assertTrue(ev.latest_pulse("2026-11-07", root).startswith("STALE (as of 2026-10-25"))
            self._revision(root, "2026-11-07")
            self.assertEqual(ev.latest_pulse("2026-11-07", root), "NHL PULSE x: PASS")

    def test_refresh_skips_an_existing_revision(self):
        with tempfile.TemporaryDirectory(dir=ev.ROOT / "tmp") as temp, mock.patch("subprocess.run") as run:
            root = Path(temp)
            self._revision(root, "2026-11-07")
            self.assertIsNone(ev.refresh_pulse("2026-11-07", root))
            run.assert_not_called()
            run.return_value = mock.Mock(returncode=1)
            self.assertIn("failed", ev.refresh_pulse("2026-11-14", root))


class CurrentModelTests(unittest.TestCase):
    def test_split_keeps_only_each_lanes_current_model_days(self):
        rows = pd.DataFrame({"lane": ["sog", "sog", "points", "points"],
                             "slate_date": ["2026-10-24", "2026-10-25", "2026-10-31", "2026-11-01"]})
        current, retired = ev.split_current(rows, {"sog": ["2026-10-25"], "points": ["2026-11-01"]})
        self.assertEqual(current.slate_date.tolist(), ["2026-10-25", "2026-11-01"])
        self.assertEqual(retired.slate_date.tolist(), ["2026-10-24", "2026-10-31"])

    def test_log_keys_carry_the_model_and_retired_entries_are_left_alone(self):
        retired = {"id": "IMP-001", "key": "sog|1.5|OVER|.50-.55", "status": "RETIRED_MODEL", "lane": "sog",
                   "line": 1.5, "side": "OVER", "band": ".50-.55", "first_flagged": "2026-11-07",
                   "finding": "pooled", "history":[{"as_of": "2026-11-07", "flagged": True, "gap": -0.06}]}
        seg = pd.DataFrame([{"lane": "sog", "line": 1.5, "selected_side": "OVER", "band": ".50-.55",
                             "n": 333, "win_rate": 0.453, "predicted": 0.525, "gap": -0.072, "level": "all"}])
        log, new, recurring = ev.update_improvement_log({"entries": [retired]}, seg, "2026-11-14",
                                                        {"sog": "NHL_SOG_COUNT_HGB_V1"})
        self.assertEqual(new, ["IMP-002"])
        self.assertEqual(recurring, [])
        old, fresh = log["entries"]
        self.assertEqual((old["status"], len(old["history"])), ("RETIRED_MODEL", 1))
        self.assertEqual(fresh["key"], "NHL_SOG_COUNT_HGB_V1|sog|1.5|OVER|.50-.55")
        self.assertEqual(fresh["model"], "NHL_SOG_COUNT_HGB_V1")
        self.assertIn("RETIRED_MODEL", ev.render_log(log))

    def test_report_names_the_current_model_windows(self):
        rows = ev.enrich(pd.DataFrame({"slate_date": ["2026-11-02"], "game_id": [1], "player_id": [1], "line": [1.5],
                                       "p_over": [0.6], "selected_side": ["OVER"], "grading_state": ["WIN"]}
                                      ).assign(lane="sog"))
        text = ev.render("2026-11-02", ["2026-11-02"], ev.model_records({"2026-11-02": summary(V3, V3)}), rows, None,
                         current_starts={"sog": "2026-10-25", "points": "2026-11-01"})
        self.assertIn("SOG HGB from 2026-10-25, Points (current model identity) from 2026-11-01", text)


class CacheTests(unittest.TestCase):
    def test_slate_with_no_rows_reads_back_from_cache(self):
        # A retired shadow's empty slate is cached as an empty file; the next
        # week's build must read it as no rows (11-29 build failed on this).
        with tempfile.TemporaryDirectory(dir="tmp") as tmp:
            path = Path(tmp) / "empty.csv"
            pd.DataFrame().to_csv(path, index=False)
            self.assertTrue(ev._read_cache(path).empty)
            pd.DataFrame({"a": [1]}).to_csv(path, index=False)
            self.assertEqual(ev._read_cache(path)["a"].tolist(), [1])


if __name__ == "__main__":
    unittest.main()
