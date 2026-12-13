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


def _v2_file():
    from backend.nhl.sog_hgb_count_model import fill_ladder
    return fill_ladder(pd.DataFrame({
        "player_id": [1, 2, 3], "game_id": [12] * 3, "team_id": [1, 2, 1], "opponent_id": [2, 1, 2],
        "expected_sog": [2.0, 2.0, 1.0], "expected_sog_bucket": "", "poisson_source": ["hgb_count", "hgb_count", "formula_fallback"]}))


def test_production_bends_model_rows_and_leaves_formula_rows(monkeypatch):
    """Operator 2026-12-13: MATCHUP_SOG on V2 is production SOG."""
    from scipy.stats import poisson
    _last(monkeypatch)
    monkeypatch.setattr(pm, "season_games", lambda day: _games())
    v2 = _v2_file()
    out, info = m.production_predictions(v2, "2026-11-03")
    factor = m.ratings(_games(), "2026-11-03")
    want = 2.0 * factor[2] ** (m.PRIOR_B - m.MODEL_B)
    assert list(out.columns) == list(v2.columns) and info["status"] == "PRODUCTION" and info["model_rows"] == 2
    assert np.isclose(out.expected_sog[0], want) and np.isclose(out.p_over_1_5[0], poisson.sf(1, want))
    assert out.expected_sog[0] > 2.0 > out.expected_sog[1]
    assert list(out.poisson_source) == [m.PRODUCTION_SOURCE, m.PRODUCTION_SOURCE, "formula_fallback"]
    assert out.expected_sog[2] == 1.0 and out.p_over_1_5[2] == v2.p_over_1_5[2]
    assert list(v2.poisson_source) == ["hgb_count", "hgb_count", "formula_fallback"]      # V2's frame is not changed


def test_production_fails_when_an_opponent_has_no_rating(monkeypatch):
    import pytest
    _last(monkeypatch)
    monkeypatch.setattr(pm, "season_games", lambda day: _games())
    with pytest.raises(ValueError, match="OPPONENT_RATING_MISSING"):
        m.production_predictions(_v2_file().assign(opponent_id=[2, 99, 2]), "2026-11-03")


def test_production_identity_rollback_and_row_labels(monkeypatch):
    from backend.nhl import sog_hgb_count_model as hgb
    from backend.nhl.performance_summary import PRODUCTION_SOG_SCORERS
    assert hgb.production_model_identity() == m.PRODUCTION_IDENTITY
    assert ("hgb_count", m.PRODUCTION_IDENTITY) in PRODUCTION_SOG_SCORERS
    assert hgb.row_model_identity("hgb_matchup", "2026-12-13") == m.PRODUCTION_IDENTITY
    assert hgb.row_model_identity("hgb_count", "2026-12-13") == "NHL_SOG_COUNT_HGB_V2"    # an earlier or fallback run
    assert hgb.row_model_identity("formula_fallback") is None
    monkeypatch.setattr(hgb, "PRODUCTION_DERIVED", None)
    assert hgb.production_model_identity() == hgb.MODEL_IDENTITY
    assert all(path.is_file() for _, path in m.production_components())
