import numpy as np
import pandas as pd

from backend.nhl import points_team_goal_share as t


def _frame():
    # one slate, two teams; team 1's HGB total 1.0, TGS 1.5; team 2's HGB 1.0, TGS 0.5; a scratched player on team 1
    return pd.DataFrame({
        "date": "2026-12-11", "game_id": 1,
        "team_id": [1, 1, 1, 2, 2],
        "player_id": [11, 12, 13, 21, 22],
        "HGB": [0.6, 0.4, 0.3, 0.5, 0.5],
        "TGS": [1.0, 0.5, 0.2, 0.25, 0.25],
    })


def test_alpha_one_gives_the_team_tgs_total_and_keeps_hgb_shares():
    f = _frame()
    lineup = pd.Series([True, True, False, True, True])
    out = t.combined(f, "HGB", 1.0, lineup=lineup)
    assert np.isclose(out[:2].sum(), 1.5) and np.isclose(out[3:].sum(), 0.5)    # lineup sums take TGS's team totals
    assert np.isclose(out[0] / out[1], 0.6 / 0.4)                                # the HGB's split within the team
    assert np.isclose(out[2], 0.3 * 1.5 / 1.0)                                   # a non-lineup row gets the team's scale


def test_alpha_zero_keeps_hgb_teams_at_the_slate_level():
    f = _frame()
    out = t.combined(f, "HGB", 0.0)
    r = f.TGS.sum() / f.HGB.sum()
    assert np.allclose(out, f.HGB * r)


def test_projected_lineup_is_the_previous_game():
    hist = pd.DataFrame({"season": 2026, "date": ["2026-12-09", "2026-12-10", "2026-12-10"], "team_id": [1, 1, 1],
                         "player_id": [11, 12, 13]})
    f = _frame()
    m = t.projected_lineup(f, hist)
    assert m.tolist() == [False, True, True, True, True]   # 11 missed team 1's last game; team 2 has none: all rows


def test_arms_and_lines():
    assert t.ARMS == ("TGS_COMBINED", "TGS_COMBINED_A025")
    assert t.ALPHA == {"TGS_COMBINED": 1.0, "TGS_COMBINED_A025": 0.25} and t.READ_AT[t.ARM] == 0.5
