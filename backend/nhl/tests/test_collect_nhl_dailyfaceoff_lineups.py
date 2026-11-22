"""Daily Faceoff lineups trial (P2.64): read the embedded JSON, map groups to units, match names, write the observation."""
import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import pandas as pd

from backend.nhl.scripts import collect_nhl_dailyfaceoff_lineups as dfo


def page(source_name="Edmonton Oilers", players=None):
    combo = {"teamAbbreviation": "EDM", "sourceName": source_name, "source": "https://www.nhl.com/oilers/news/x",
             "updatedAt": "2026-11-22T20:25:56.843Z", "players": players if players is not None else [
                 {"playerId": 1, "name": "Connor McDavid", "positionIdentifier": "c", "groupIdentifier": "f1", "injuryStatus": None, "gameTimeDecision": False},
                 {"playerId": 2, "name": "Evan Bouchard", "positionIdentifier": "rd", "groupIdentifier": "d1", "injuryStatus": None, "gameTimeDecision": False},
                 {"playerId": 3, "name": "Tristan Jarry", "positionIdentifier": "g", "groupIdentifier": "g", "injuryStatus": None, "gameTimeDecision": False},
                 {"playerId": 4, "name": "Stuart Skinner", "positionIdentifier": "g", "groupIdentifier": "g", "injuryStatus": None, "gameTimeDecision": False},
                 {"playerId": 1, "name": "Connor McDavid", "positionIdentifier": "c", "groupIdentifier": "pp1", "injuryStatus": None, "gameTimeDecision": False},
                 {"playerId": 5, "name": "Zach Hyman", "positionIdentifier": "lw", "groupIdentifier": "ir", "injuryStatus": "dtd", "gameTimeDecision": True},
             ]}
    data = {"props": {"pageProps": {"combinations": combo}}}
    return f'<html><script id="__NEXT_DATA__" type="application/json">{json.dumps(data)}</script></html>'


class DailyFaceoffLineupsTest(unittest.TestCase):
    def test_groups_map_to_units_and_goalies_keep_their_order(self):
        rows = pd.DataFrame(dfo.rows_for("EDM", dfo.combinations(page())))
        self.assertEqual(rows.unit.tolist(), ["F1", "D1", "G1", "G2", "PP1", "INJURED"])
        self.assertEqual(rows.loc[rows.unit.eq("INJURED"), "injury_status"].item(), "dtd")
        self.assertTrue(rows.loc[rows.unit.eq("INJURED"), "game_time_decision"].item())
        self.assertEqual(set(rows.source_kind), {"REPORT"})

    def test_a_last_game_source_is_labelled(self):
        self.assertEqual(dfo.source_kind("Last Game (2026-11-22)"), "LAST_GAME")
        self.assertEqual(dfo.source_kind("Edmonton Oilers"), "REPORT")
        self.assertEqual(dfo.source_kind(None), "REPORT")

    def test_a_page_without_embedded_data_is_an_error(self):
        with self.assertRaises(ValueError):
            dfo.combinations("<html></html>")

    def test_main_fetches_slate_teams_matches_names_and_writes_the_observation(self):
        with tempfile.TemporaryDirectory(dir="tmp") as d:
            root = Path(d).resolve()
            names = root / "names"; names.mkdir()
            pd.DataFrame({"player_id": [8478402, 8480803], "full_name": ["Connor McDavid", "Evan Bouchard"],
                          "last_name": ["McDavid", "Bouchard"], "team_code": ["EDM", "EDM"],
                          "game_id": [1, 1]}).to_csv(names / "names_2026-11-22.csv", index=False)
            fetched = []
            def fake_fetch(url):
                fetched.append(url)
                return page()
            with mock.patch.object(dfo.nhlcom, "NAMES", names), mock.patch.object(dfo, "fetch", fake_fetch), \
                    mock.patch.object(dfo, "PAUSE_SECONDS", 0), \
                    mock.patch("sys.argv", ["x", "--slate-date", "2026-11-22", "--output-root", str(root / "out")]):
                self.assertEqual(dfo.main(), 0)
            self.assertEqual(fetched, [dfo.BASE.format(slug="edmonton-oilers")])
            obs = next((root / "out").glob("season=2026/slate_date=2026-11-22/observation=*"))
            summary = json.loads((obs / "observation_summary.json").read_text())
            self.assertEqual((summary["status"], summary["teams_fetched"], summary["teams_with_pp_units"]), ("COMPLETE", 1, 1))
            rows = pd.read_csv(obs / "lineups.csv")
            self.assertEqual(int(rows.loc[rows.unit.eq("PP1"), "player_id"].item()), 8478402)
            self.assertIn("EDM", json.loads((obs / "combinations.json").read_text()))

    def test_after_the_trial_end_nothing_is_fetched(self):
        with mock.patch.object(dfo, "fetch") as f, mock.patch("sys.argv", ["x", "--slate-date", "2027-01-01"]):
            self.assertEqual(dfo.main(), 0)
        f.assert_not_called()

    def test_same_name_teammates_resolve_by_carried_position_and_elimination(self):
        # VAN 2026-11-22: defenseman listed as "Elias Nils Pettersson" (D2 and PK1 with slot code
        # "sk3"); the injured center as "Elias Pettersson" with slot code "ir2".
        players = [
            {"playerId": 36406, "name": "Elias Nils Pettersson", "positionIdentifier": "ld", "groupIdentifier": "d2"},
            {"playerId": 36406, "name": "Elias Nils Pettersson", "positionIdentifier": "sk3", "groupIdentifier": "pk1"},
            {"playerId": 2801, "name": "Elias Pettersson", "positionIdentifier": "ir2", "groupIdentifier": "ir",
             "injuryStatus": "dtd"},
        ]
        frame = pd.DataFrame(dfo.rows_for("VAN", dfo.combinations(page(players=players))))
        slate = pd.DataFrame({"player_id": [8480012, 8483678], "full_name": ["Elias Pettersson"] * 2,
                              "last_name": ["Pettersson"] * 2, "team_code": ["VAN"] * 2, "game_id": [1, 1]})
        out = dfo.resolve(frame, slate, {8480012: "F", 8483678: "D"})
        self.assertEqual(out.player_id.astype(int).tolist(), [8483678, 8483678, 8480012])
        self.assertEqual(out.match.tolist(), ["NAME_AND_POSITION", "NAME_AND_POSITION", "NAME_BY_ELIMINATION"])


if __name__ == "__main__":
    unittest.main()
