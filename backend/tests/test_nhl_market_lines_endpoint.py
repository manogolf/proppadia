import unittest
from datetime import datetime, timezone
from unittest.mock import patch

from fastapi.testclient import TestClient

from backend.app.api_server import app


class TestNhlMarketLinesEndpoint(unittest.TestCase):
    @patch("backend.app.routers.nhl.fetch_market_lines")
    def test_returns_rows_for_the_date(self, mock_fetch):
        stamp = datetime(2026, 11, 30, 22, 0, tzinfo=timezone.utc)
        mock_fetch.return_value = {"ok": True, "date": "2026-11-30", "count": 1, "published_at": stamp,
                                   "rows": [{"player_id": 1, "line": 1.5, "market_p_over": 0.5}]}
        resp = TestClient(app).get("/api/nhl/market-lines?date=2026-11-30")
        self.assertEqual(resp.status_code, 200)
        self.assertEqual(resp.json()["rows"][0]["line"], 1.5)
        self.assertTrue(resp.json()["published_at"].startswith("2026-11-30T22:00:00"))
        mock_fetch.assert_called_once_with("2026-11-30")


if __name__ == "__main__":
    unittest.main()
