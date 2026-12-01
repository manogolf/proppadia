import unittest
from unittest.mock import patch

from backend.domains.nhl.repository.queries import (
    fetch_games_today,
    fetch_market_lines,
    fetch_player_profile,
    fetch_props_today,
    fetch_saves,
    fetch_sog,
)


class TestNhlRepositoryQueries(unittest.TestCase):
    def test_fetch_games_today_invalid_date(self):
        out = fetch_games_today("2026-99-99", limit=25, offset=0)
        self.assertFalse(out["ok"])
        self.assertIn("invalid date format", out["error"])

    @patch("backend.domains.nhl.repository.queries.pg_fetchall")
    def test_fetch_games_today_success(self, mock_fetchall):
        mock_fetchall.return_value = [{"game_id": 1}, {"game_id": 2}]
        out = fetch_games_today("2025-11-20", limit=25, offset=0)
        self.assertTrue(out["ok"])
        self.assertEqual(out["date"], "2025-11-20")
        self.assertEqual(out["count"], 2)
        self.assertEqual(len(out["rows"]), 2)
        mock_fetchall.assert_called_once()

    @patch("backend.domains.nhl.repository.queries.pg_fetchall")
    def test_fetch_props_today_db_error(self, mock_fetchall):
        mock_fetchall.side_effect = RuntimeError("db down")
        out = fetch_props_today("2025-11-20", limit=25, offset=0)
        self.assertFalse(out["ok"])
        self.assertIn("RuntimeError: db down", out["error"])

    @patch("backend.domains.nhl.repository.queries.pg_fetchall")
    def test_fetch_sog_forwards_date_and_paging(self, mock_fetchall):
        mock_fetchall.return_value = [{"player_id": 1}]
        out = fetch_sog("2025-11-20", limit=10, offset=5)
        self.assertIsInstance(out, list)
        self.assertEqual(len(out), 1)
        _sql, params = mock_fetchall.call_args.args
        self.assertEqual(params, ("2025-11-20", "2025-11-20", 10, 5))

    @patch("backend.domains.nhl.repository.queries.pg_fetchall")
    def test_fetch_saves_reads_lines_stored_ten_times_too_large(self, mock_fetchall):
        mock_fetchall.return_value = []
        fetch_saves("2026-11-30", limit=10, offset=5)
        sql, params = mock_fetchall.call_args.args
        self.assertEqual(params, ("2026-11-30",) * 4 + (10, 5))
        self.assertEqual(sql.count("%s"), len(params))
        self.assertIn("p.line / 10", sql)

    @patch("backend.domains.nhl.repository.queries.pg_fetchall")
    def test_fetch_saves_db_error(self, mock_fetchall):
        mock_fetchall.side_effect = ValueError("bad query")
        out = fetch_saves("2025-11-20", limit=10, offset=0)
        self.assertFalse(out["ok"])
        self.assertIn("ValueError: bad query", out["error"])

    @patch("backend.domains.nhl.repository.queries.pg_fetchall")
    def test_fetch_market_lines(self, mock_fetchall):
        mock_fetchall.return_value = [{"player_id": 1, "published_at": 5}, {"player_id": 2, "published_at": 9}]
        out = fetch_market_lines("2026-11-30")
        self.assertEqual((out["ok"], out["count"], out["published_at"], out["date"]), (True, 2, 9, "2026-11-30"))
        self.assertEqual(str(mock_fetchall.call_args.args[1][0]), "2026-11-30")
        mock_fetchall.return_value = []
        self.assertIsNone(fetch_market_lines("2026-11-30")["published_at"])

    @patch("backend.domains.nhl.repository.queries.pg_fetchall")
    def test_fetch_market_lines_errors_carry_no_connection_detail(self, mock_fetchall):
        mock_fetchall.side_effect = RuntimeError("host=secret user=secret")
        self.assertEqual(fetch_market_lines("2026-11-30"),
                         {"ok": False, "error": "market lines unavailable (RuntimeError)"})
        self.assertFalse(fetch_market_lines("2026-99-99")["ok"])


    @patch("backend.domains.nhl.repository.queries.pg_fetchone")
    @patch("backend.domains.nhl.repository.queries.pg_fetchall")
    def test_player_profile_queries(self, mock_fetchall, mock_fetchone):
        mock_fetchone.return_value = {"player_id": 7}
        mock_fetchall.return_value = []
        fetch_player_profile(7)
        calls = [call.args for call in mock_fetchall.call_args_list]
        self.assertEqual(len(calls), 3)
        for sql, params in calls:
            self.assertEqual(sql.count("%s"), len(params))
        recent, stats, games = (sql for sql, _ in calls)
        self.assertIn("player_points", recent)
        self.assertNotIn("'points'", recent)
        self.assertIn("cv.model_version = p.model_version", recent)
        self.assertIn("k.start_flag", recent)
        self.assertIn("p.created_at < g.start_time_utc", recent)
        self.assertIn("toi_minutes > 0", stats)
        self.assertIn("COUNT(DISTINCT p.game_id)", games)

    @patch("backend.domains.nhl.repository.queries.pg_fetchone")
    @patch("backend.domains.nhl.repository.queries.pg_fetchall")
    def test_player_profile_streak_skips_void_games_and_shows_twenty_rows(self, mock_fetchall, mock_fetchone):
        mock_fetchone.return_value = {"player_id": 7}

        def row(outcome):
            return {"game_date": "2026-11-30", "prop_type": "goalie_saves", "result": None, "outcome": outcome,
                    "over_under": "under", "prop_value": 22.5, "confidence_score": 0.6}

        rows = [row(None), row("void"), row("win"), row("void")] + [row("win")] * 21 + [row("loss")]
        mock_fetchall.side_effect = [rows, [], []]
        out = fetch_player_profile(7)
        self.assertEqual(out["streaks"],
                         [{"prop_type": "goalie_saves", "streak_type": "win", "streak_count": 22}])
        self.assertEqual(len(out["recent_props"]), 20)
        self.assertEqual(out["recent_props"][0]["over_under"], "under")


if __name__ == "__main__":
    unittest.main()
