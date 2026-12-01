"""Site market lines publisher (P2.69): rows, placeholder and started-game rules, writes."""
from __future__ import annotations

import unittest
from contextlib import contextmanager
from unittest.mock import patch

import pandas as pd
import psycopg

from backend.nhl.scripts import publish_nhl_site_market_lines as site

AS_OF = "2026-11-30T19:40:00Z"
STARTS = {1: "2026-12-01T00:00:00+00:00", 2: "2026-11-30T18:00:00+00:00"}
OLD, NEW = "2026-11-30T16:33:00Z", "2026-11-30T19:33:00Z"


def predictions():
    frame = pd.DataFrame([dict(game_id=g, player_id=p, prob_over_0_5=.35, prob_over_1_5=.1, prob_over_2_5=.02,
                               model_version="v", team_id=t) for g, p, t in ((1, 10, 6), (1, 11, None), (2, 20, 7))])
    return {"points": (frame, "2026-11-30T19:33:00Z")}


def quote(candidate, book, side, american, observed=NEW):
    implied = site.candidate_export._american_implied(american)
    return {**{k: candidate[k] for k in ("candidate_key", "game_id", "player_id", "market_key", "market_line", "selected_side")},
            "sportsbook_key": book, "quote_side": side, "american_price": american, "implied_probability": implied,
            "decimal_price": site.candidate_export.american_to_decimal(american), "observation_timestamp_utc": observed,
            "source_quote_timestamp_utc": observed, "provider_market_key": "player_points",
            "quote_qualification_status": "QUALIFIED_TEST"}


def build(make_quotes):
    def fake(_root, candidates, price_both_sides=False):
        by = {(c["player_id"], c["market_line"]): c for c in candidates}
        return make_quotes(by), []
    with patch.object(site.candidate_export, "load_retained_quotes", fake):
        return site.build_rows("2026-11-30", "run", as_of=AS_OF, predictions=predictions(), starts=STARTS)


class BuildRows(unittest.TestCase):
    def test_market_best_price_and_started_game(self):
        rows = build(lambda by: [quote(by["10", "0.5"], "a", "OVER", 120), quote(by["10", "0.5"], "a", "UNDER", -140),
                                 quote(by["10", "0.5"], "b", "OVER", 130)])
        self.assertEqual(len(rows), 1)
        r = rows.iloc[0]
        over, under = 100 / 220, 140 / 240
        self.assertAlmostEqual(r.market_p_over, over / (over + under))   # selected side is UNDER
        self.assertEqual((r.game_id, r.player_id, r.prop, r.line, r.market_books, r.team_id),
                         (1, 10, "player_points", .5, 1, 6))
        self.assertEqual((r.best_over_decimal, r.best_over_book, r.best_under_book), (2.3, "b", "a"))
        self.assertAlmostEqual(r.model_p_over, .35)

    def test_placeholder_pair_is_no_market_and_no_price(self):
        rows = build(lambda by: [quote(by["10", "0.5"], "x", "OVER", -475), quote(by["10", "0.5"], "x", "UNDER", -14000),
                                 quote(by["11", "0.5"], "a", "OVER", 120), quote(by["11", "0.5"], "a", "UNDER", -140),
                                 quote(by["11", "0.5"], "x", "OVER", 900), quote(by["11", "0.5"], "x", "UNDER", -14000000)])
        self.assertEqual(list(rows.player_id), [11])
        self.assertTrue(pd.isna(rows.iloc[0].team_id))
        self.assertEqual(rows.iloc[0].market_books, 2)   # +900 / -14000000 sums to 1.1: not a placeholder

    def test_best_price_only_from_newest_observation(self):
        rows = build(lambda by: [quote(by["10", "0.5"], "a", "OVER", 120), quote(by["10", "0.5"], "a", "UNDER", -140),
                                 quote(by["10", "0.5"], "old", "OVER", 400, OLD)])
        self.assertEqual(rows.iloc[0].best_over_book, "a")
        self.assertTrue(rows.iloc[0].odds_observed_at.startswith("2026-11-30T19:33:00"))

    def test_one_sided_line_is_not_published(self):
        self.assertEqual(len(build(lambda by: [quote(by["10", "0.5"], "a", "OVER", 120)])), 0)


class WatchNotes(unittest.TestCase):
    def note(self, watch, prop="player_points", line=.5, model=.20, market=.37, player=10):
        rows = pd.DataFrame([dict(game_id=1, player_id=player, prop=prop, line=line, model_p_over=model, market_p_over=market)])
        return site.watch_notes(rows, watch)[0]

    def role(self, key, **kw):
        base = dict(game_id=1, player_id=10, direction="UP", toi_delta=3.0, pp_delta=0.0, points_model_p_over=.20,
                    points_market_p_over=.37, **kw)
        return {"role_changes": {key: [base]}}

    def test_points_skip_for_p244_and_rule_w(self):
        self.assertEqual(self.note(self.role("players")), "SKIP_ROLE_CHANGE")
        self.assertEqual(self.note(self.role("rookie_players", rule="W")), "SKIP_ROLE_CHANGE")
        self.assertEqual(self.note(self.role("players"), prop="shots_on_goal", line=1.5), "ROLE_MODEL_BEHIND")
        self.assertIsNone(self.note(self.role("players"), prop="shots_on_goal", line=1.5, model=.36))
        self.assertIsNone(self.note(self.role("players"), player=11))

    def test_unexplained_gap_is_per_lane_and_side(self):
        pick = {"player_id": 10, "side": "UNDER", "reasons": ["no input stands out; check the market (news, lineup)"]}
        watch = {"disagreements": {"lanes": {"points": [pick], "sog": []}}}
        self.assertEqual(self.note(watch), "UNEXPLAINED_GAP")
        self.assertIsNone(self.note(watch, model=.50))
        self.assertIsNone(self.note(watch, prop="shots_on_goal", line=1.5))

    def test_role_ahead_and_mixed_and_no_watch(self):
        down = self.role("players")
        down["role_changes"]["players"][0].update(direction="DOWN", toi_delta=-3.0)
        self.assertEqual(self.note(down), "ROLE_MODEL_AHEAD")
        down["role_changes"]["players"][0].update(direction="MIXED", pp_delta=2.0)
        self.assertEqual(self.note(down), "ROLE_MIXED")
        self.assertIsNone(self.note({}))

    def test_lineup_status_comes_first_on_every_row(self):
        watch = self.role("players")
        for status, code in (("OUT", "LISTED_OUT"), ("DOUBTFUL", "MAY_NOT_PLAY")):
            watch["news"] = {"lineup_out": [{"player_id": 10, "status": status}]}
            self.assertEqual(self.note(watch), code)
            self.assertEqual(self.note(watch, prop="shots_on_goal", line=1.5, model=.36), code)
            self.assertIsNone(self.note(watch, player=11))

    def test_codes_match_the_migration_and_the_page(self):
        import re
        from pathlib import Path
        root = Path(site.__file__).resolve().parents[3]
        sql = (root / "backend/nhl/sql/migrations/20261130_site_market_lines_lineup_note.sql").read_text()
        page = (root / "frontend/src/shared/nhlMarketLines.js").read_text()
        source = Path(site.__file__).read_text()
        codes = set(re.findall(r"'([A-Z_]{6,})'", sql))
        self.assertEqual(codes, set(re.findall(r'out\.append\("([A-Z_]+)"\)', source)))
        self.assertEqual(codes, set(re.findall(r"^  ([A-Z_]+): \"", page, re.M)))


class FakeConnection:
    def __init__(self, refuse=()):
        self.refuse, self.calls, self.kept = set(refuse), [], []

    @contextmanager
    def transaction(self):
        mark = len(self.calls)
        try:
            yield
        except Exception:
            del self.calls[mark:]
            raise

    @contextmanager
    def cursor(self):
        yield self

    def execute(self, sql, params):
        self.calls.append(("DELETE", params))

    def executemany(self, sql, rows):
        if rows[0][0] in self.refuse:
            raise psycopg.errors.InsufficientPrivilege("row-level security")
        self.calls.append(("INSERT", rows))


class Publish(unittest.TestCase):
    def rows(self):
        base = dict.fromkeys(site.COLUMNS, None)
        return pd.DataFrame([{**base, "game_id": g, "player_id": 10, "prop": "player_points", "line": .5,
                              "best_over_decimal": float("nan")} for g in (1, 3)])

    def test_replaces_per_game_and_prop(self):
        connection = FakeConnection()
        result = site.publish(connection, self.rows())
        self.assertEqual(result, {"rows_written": 2, "games_written": 2, "games_refused": []})
        self.assertEqual(connection.calls[0], ("DELETE", (1, ["player_points"])))
        self.assertIsNone(connection.calls[1][1][0][site.COLUMNS.index("best_over_decimal")])

    def test_started_game_is_refused_and_the_rest_is_written(self):
        connection = FakeConnection(refuse={1})
        result = site.publish(connection, self.rows())
        self.assertEqual((result["games_refused"], result["rows_written"]), ([1], 1))
        self.assertEqual([c[0] for c in connection.calls], ["DELETE", "INSERT"])
        self.assertEqual(connection.calls[0][1][0], 3)


class DailyLane(unittest.TestCase):
    """The lane runs after the watch, never blocks, and is a known operations writer."""

    def run_lane(self, **kwargs):
        from backend.nhl import cli
        from backend.nhl.daily_orchestration import DailyRunRecorder
        recorder = DailyRunRecorder(run_id="r", command=["x"], phase="EARLY")
        with patch.object(cli, "run", **kwargs) as fake, patch.object(cli, "_ACTIVE_DAILY_LANE", None):
            cli._run_site_market_lines_lane(recorder=recorder, slate="2026-11-30", daily_run_id="r", with_odds=True)
        return recorder, fake

    def test_success_records_the_summary(self):
        from types import SimpleNamespace
        recorder, fake = self.run_lane(return_value=SimpleNamespace(stdout='NHL_SITE_MARKET_LINES={"rows_written": 3}\n'))
        lane = recorder.lane("site_market_lines")
        self.assertEqual((lane.status, lane.outputs, lane.blocking), ("COMPLETE", [{"rows_written": 3}], False))
        command = [str(c) for c in fake.call_args.args[0]]
        self.assertEqual(command[-5:], ["--slate-date", "2026-11-30", "--run-id", "r", "--write"])

    def test_failure_is_nonblocking(self):
        recorder, _ = self.run_lane(side_effect=RuntimeError("database down"))
        self.assertEqual(recorder.lane("site_market_lines").status, "FAILED_NONBLOCKING")
        self.assertNotEqual(recorder.classification(), "FAILED_BLOCKING")

    def test_no_odds_skips_and_the_script_gets_the_operations_login(self):
        from backend.nhl import cli
        from backend.nhl.daily_orchestration import DailyRunRecorder, LANE_NAMES
        recorder = DailyRunRecorder(run_id="r", command=["x"], phase="EARLY")
        cli._run_site_market_lines_lane(recorder=recorder, slate="s", daily_run_id="r", with_odds=False)
        self.assertEqual(recorder.lane("site_market_lines").status, "SKIPPED_ODDS_NOT_REQUESTED")
        self.assertEqual(LANE_NAMES.index("site_market_lines"), LANE_NAMES.index("input_watch") + 1)
        command = ["python", "backend/nhl/scripts/publish_nhl_site_market_lines.py"]
        self.assertTrue(cli._command_is_database_write_capable(command))
        self.assertEqual(cli._command_database_access(command, write_capable=True), "operations")


if __name__ == "__main__":
    unittest.main()
