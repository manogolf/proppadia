import pandas as pd

from backend.nhl import points_role_features as prf


def _logs():
    rows = []
    # team 1, two forwards and one defenseman over three games; game 3 is the target date's game
    for gid, day, toi_a, toi_b, pp_a in ((1, "2026-10-01", 20, 15, 3), (2, "2026-10-03", 14, 18, 0), (3, "2026-10-05", 21, 12, 4)):
        rows += [{"season": 2026, "game_id": gid, "game_date": day, "player_id": 10, "team_id": 1, "toi_minutes": toi_a, "pp_toi_minutes": pp_a},
                 {"season": 2026, "game_id": gid, "game_date": day, "player_id": 11, "team_id": 1, "toi_minutes": toi_b, "pp_toi_minutes": 1},
                 {"season": 2026, "game_id": gid, "game_date": day, "player_id": 20, "team_id": 1, "toi_minutes": 25, "pp_toi_minutes": 2}]
    # a previous-season game must not reach this season's inputs
    rows.append({"season": 2025, "game_id": 0, "game_date": "2026-04-10", "player_id": 10, "team_id": 1, "toi_minutes": 5, "pp_toi_minutes": 0})
    return pd.DataFrame(rows)


POS = pd.Series({10: 0, 11: 0, 20: 1})


def test_inputs_use_only_earlier_games_of_the_same_season():
    targets = pd.DataFrame({"game_id": [3, 99], "player_id": [10, 10], "game_date": ["2026-10-05", "2026-10-01"], "season": [2026, 2026]})
    out = prf.role_inputs(targets, _logs(), POS)
    first = out.iloc[0]
    assert first.rank_prev == 2 and first.rank_l3 == 1.5          # games 1 (rank 1) and 2 (rank 2); game 3 excluded
    assert first.pp_toi_prev == 0
    assert out.iloc[1][prf.ROLE_FEATURES].isna().all()             # season opener: no earlier game this season


def test_ranks_are_within_position_group():
    roles = prf.game_roles(_logs(), POS)
    d = roles[(roles.player_id == 20) & (roles.season == 2026)]
    assert (d["rank"] == 1).all()                                   # the only defenseman ranks first among defensemen
    assert set(prf.ROLE_FEATURES) == {"rank_prev", "rank_l3", "pp_toi_prev", "pp_top5_l3", "es_rank_prev", "es_rank_l3", "pp_share_l3"}


def test_target_order_is_preserved():
    targets = pd.DataFrame({"game_id": [3, 3], "player_id": [11, 10], "game_date": ["2026-10-05"] * 2, "season": [2026, 2026]})
    out = prf.role_inputs(targets, _logs(), POS)
    assert out.player_id.tolist() == [11, 10]
