import numpy as np
import pandas as pd

from backend.nhl import points_matchup_shadow as m


def _games():
    # two dates; team 1 allows 6 goals on day 1, team 2 allows 1
    rows = []
    for d, gid, (a, b), (ga, gb) in [("2026-11-01", 10, (1, 2), (1, 6)), ("2026-11-02", 11, (1, 2), (1, 6))]:
        rows += [{"date": d, "game_id": gid, "player_id": 100 + a, "team_id": a, "official_goals": ga, "official_points": ga},
                 {"date": d, "game_id": gid, "player_id": 100 + b, "team_id": b, "official_goals": gb, "official_points": gb}]
    g = pd.DataFrame(rows)
    g["opp_id"] = m._opponents(g)
    return g


def test_opponents_pairs_the_two_teams():
    g = _games()
    assert g.loc[g.team_id == 1, "opp_id"].eq(2).all() and g.loc[g.team_id == 2, "opp_id"].eq(1).all()


def test_ratings_use_only_games_before_the_day(monkeypatch):
    monkeypatch.setattr(m, "_last_season", lambda: (pd.Series({1: 3.0, 2: 3.0}), pd.Series(dtype=float), 0.5))
    g = _games()
    first = m.ratings(g, "2026-11-01")              # nothing before: both at last season's rate
    assert np.allclose(first.values, 1.0)
    later = m.ratings(g, "2026-11-02")             # one game: team 1 allowed 6, team 2 allowed 1
    assert later[1] > 1.0 > later[2]
    assert np.isclose(later.mean(), 1.0)


def test_season_beta_falls_back_to_the_prior_when_thin(monkeypatch):
    monkeypatch.setattr(m, "_last_season", lambda: (pd.Series({1: 3.0, 2: 3.0}), pd.Series(dtype=float), 0.5))
    fit = m.season_beta(_games(), "2026-11-03")
    assert fit["beta"] == m.PRIOR_BETA and fit["beta_season"] is None
