import numpy as np
import pandas as pd

from backend.nhl import points_matchup_shadow as pm
from backend.nhl import sog_matchup_shadow as m


def _games():
    # two dates; team 1's players put 40 shots on team 2, team 2's put 20 on team 1
    rows = []
    for d, gid in [("2026-11-01", 10), ("2026-11-02", 11)]:
        rows += [{"date": d, "game_id": gid, "player_id": 101, "team_id": 1, "official_sog": 40},
                 {"date": d, "game_id": gid, "player_id": 102, "team_id": 2, "official_sog": 20}]
    g = pd.DataFrame(rows)
    g["opp_id"] = pm._opponents(g)
    return g


def _last(monkeypatch):
    monkeypatch.setattr(m, "_last_season", lambda: (pd.Series({1: 30.0, 2: 30.0}), pd.Series(dtype=float), 2.0))


def test_ratings_use_only_games_before_the_day(monkeypatch):
    _last(monkeypatch)
    g = _games()
    assert np.allclose(m.ratings(g, "2026-11-01").values, 1.0)   # nothing before: last season's rates
    later = m.ratings(g, "2026-11-02")                            # team 2 allowed 40, team 1 allowed 20
    assert later[2] > 1.0 > later[1] and np.isclose(later.mean(), 1.0)


def test_season_bend_falls_back_to_the_prior_when_thin(monkeypatch):
    _last(monkeypatch)
    fit = m.season_bend(_games(), "2026-11-03")
    assert fit["b"] == m.PRIOR_B and fit["b_season"] is None


def test_arm_moves_v2_by_the_bend_gap():
    # a loose defense (factor 1.1) raises V2 by 1.1 ** (b - MODEL_B); the stingy side lowers it
    up, down = 1.1 ** (m.PRIOR_B - m.MODEL_B), 0.9 ** (m.PRIOR_B - m.MODEL_B)
    assert up > 1.0 > down


def test_e50_variant_uses_a_fixed_extra_bend_and_its_own_arm_name():
    assert m.ARMS == (m.ARM, m.ARM_E50) and m.EXTRA_E50 == 0.5
    import pytest
    with pytest.raises(ValueError):
        m.score_run("x", "2026-12-11", arm="NOT_AN_ARM")
