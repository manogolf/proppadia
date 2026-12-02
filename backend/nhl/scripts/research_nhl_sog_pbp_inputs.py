#!/usr/bin/env python3
"""SOG candidate: inputs beyond shot totals from official play-by-play (NHL Backlog P2.81; read-only).

Per player-game from the stored play-by-play and shift charts (sources as in
``research_nhl_points_onice_xg``): even-strength and PP shots on goal, missed and blocked attempts,
individual xG of unblocked attempts (the P2.46 logistic model fitted on 2023-24 attempts), attempts
within 25 ft; on the ice: his team's and the opponent's attempts and offensive / defensive zone faceoffs.

Inputs, strict prior over games with data, decayed by games (half-life 10): each count per 60 of TOI,
on-target rate (SOG / attempts) and offensive-zone faceoff share, both shrunk to the league.
Arms on V2's recipe and settings: V2, DETAIL (+ individual), ONICE (+ on-ice), BOTH. Windows as P2.74.
No price is an input. Writes one row per scored player-game to
``artifacts/analysis/nhl/sog_hgb_count_model/pbp_inputs_2026-12-01/predictions.pkl``.

    ./bin/python backend/nhl/scripts/research_nhl_sog_pbp_inputs.py
"""
from __future__ import annotations

import gzip
import json
import sys
from pathlib import Path

import numpy as np
import pandas as pd
from sklearn.ensemble import HistGradientBoostingRegressor
from sklearn.linear_model import LogisticRegression

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
from backend.nhl.scripts import research_nhl_points_onice_xg as ox  # noqa: E402
from backend.nhl.scripts import research_nhl_sog_hgb_count_model as research  # noqa: E402
from backend.nhl.sog_hgb_features import BASE_KW, FEATURES, build, normalize_logs  # noqa: E402

OUT = ROOT / "artifacts/analysis/nhl/sog_hgb_count_model/pbp_inputs_2026-12-01"
KEYS = ["game_id", "player_id"]
COUNTS = ["ev_sog", "pp_sog", "missed", "blocked", "ixg", "hd", "cf", "ca", "oz", "dz"]
DETAIL = ["ev_sog60", "pp_sog60", "missed60", "blocked60", "ixg60", "hd60", "on_target"]
ONICE = ["cf60", "ca60", "oz_share"]
ARMS = {"V2": FEATURES, "DETAIL": FEATURES + DETAIL, "ONICE": FEATURES + ONICE, "BOTH": FEATURES + DETAIL + ONICE}
HALF_LIFE = 10
LAST_2026_PBP = "2026-11-30"  # play-by-play fetched to 11-30 on 2026-12-01 (P2.82)


def parse(p: dict) -> tuple[list, list]:
    """All shot attempts (shooter's team view) and faceoffs (with zone from each team's view) of one game."""
    gid, home = int(p["id"]), int(p["homeTeam"]["id"])
    teams = {home, int(p["awayTeam"]["id"])}
    att, fo, last = [], [], {}
    for e in sorted(p.get("plays", []), key=lambda x: x.get("sortOrder", 0)):
        kind, per, d = e.get("typeDescKey"), (e.get("periodDescriptor") or {}), (e.get("details") or {})
        if per.get("periodType") == "SO" or d.get("eventOwnerTeamId") is None:
            continue
        t = ox.game_seconds(int(per.get("number", 1)), ox.mmss(e.get("timeInPeriod")))
        owner = int(d["eventOwnerTeamId"])
        if kind == "faceoff":
            z = d.get("zoneCode")
            other = (teams - {owner}).pop() if len(teams) == 2 else None
            flip = {"O": "D", "D": "O", "N": "N"}
            if z in flip and other is not None:
                fo += [{"game_id": gid, "t": t, "team": owner, "zone": z}, {"game_id": gid, "t": t, "team": other, "zone": flip[z]}]
            continue
        if kind not in ("shot-on-goal", "missed-shot", "blocked-shot", "goal"):
            continue
        team = ((teams - {owner}).pop() if len(teams) == 2 else None) if kind == "blocked-shot" else owner
        shooter = d.get("shootingPlayerId") or d.get("scoringPlayerId")
        if team is None or shooter is None:
            continue
        code = str(e.get("situationCode") or "1551").zfill(4)
        own_home = team == home
        own_sk, opp_sk = (int(code[2]), int(code[1])) if own_home else (int(code[1]), int(code[2]))
        opp_goalie = int(code[0]) if own_home else int(code[3])
        x, y = d.get("xCoord"), d.get("yCoord")
        dist = angle = np.nan
        if x is not None and y is not None:
            side = e.get("homeTeamDefendingSide")
            if side in ("left", "right"):
                net_x = (89 if side == "left" else -89) if own_home else (-89 if side == "left" else 89)
            else:
                net_x = 89 if x >= 0 else -89
            dist, angle = float(np.hypot(net_x - x, y)), float(np.degrees(np.arctan2(abs(y), max(abs(net_x - x), 1e-6))))
        rebound = team in last and 0 <= t - last[team] <= 3
        last[team] = t
        att.append({"game_id": gid, "t": t, "team": team, "shooter": int(shooter), "kind": kind, "dist": dist, "angle": angle,
                    "shot_type": d.get("shotType") or "other",
                    "strength": "PP" if own_sk > opp_sk else "SH" if own_sk < opp_sk else "EV",
                    "rebound": rebound, "empty_net": opp_goalie == 0})
    return att, fo


def load() -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    cache = OUT / "events.pkl"
    if cache.is_file():
        return pd.read_pickle(cache)
    att, fo, shifts = [], [], []

    def add(p):
        a, f = parse(p)
        att.extend(a)
        fo.extend(f)
    for d in sorted(ox.SRC_2324.glob("game=*")):
        add(json.load(gzip.open(d / "pbp.json.gz")))
        if (d / "shiftcharts.json.gz").is_file():
            shifts.append(ox.shifts_from_json(json.load(gzip.open(d / "shiftcharts.json.gz"))))
    for f in [*sorted(ox.PBP_2025.glob("game=*.play-by-play.json")), *sorted(f for d in ox.PBP_FILLS for f in d.glob("game=*.json")),
              *sorted(ox.PBP_2026.glob("game=*.play-by-play.json"))]:
        add(json.load(open(f)))
    for f in sorted(f for d in ox.SHIFT_FILLS for f in d.glob("game=*.json")):
        shifts.append(ox.shifts_from_json(json.load(open(f))))
    shifts += [ox.shifts_2025(2025), ox.shifts_2025(2026)]
    out = (pd.DataFrame(att).drop_duplicates(["game_id", "t", "team", "shooter", "kind"]),
           pd.DataFrame(fo).drop_duplicates(), pd.concat(shifts).drop_duplicates())
    OUT.mkdir(parents=True, exist_ok=True)
    pd.to_pickle(out, cache)
    return out


def per_game(att: pd.DataFrame, fo: pd.DataFrame, shifts: pd.DataFrame) -> pd.DataFrame:
    ub = att[att.kind.ne("blocked-shot") & ~att.empty_net & att.dist.notna()].copy()
    ub["goal"] = ub.kind.eq("goal").astype(int)
    fit = ub[ub.game_id // 1_000_000 == 2023]
    att = att.copy()
    att["xg"] = 0.0   # games scored without 2023-24 attempts (live lineup cache) carry no xG; LINEUP does not use it
    if len(fit):
        xg = LogisticRegression(max_iter=2000).fit(ox.xg_design(fit), fit.goal)
        att.loc[ub.index, "xg"] = xg.predict_proba(ox.xg_design(ub))[:, 1]
    on = att.kind.isin(["shot-on-goal", "goal"])
    ind = pd.DataFrame({"game_id": att.game_id, "player_id": att.shooter,
                        "ev_sog": (on & att.strength.ne("PP")).astype(int), "pp_sog": (on & att.strength.eq("PP")).astype(int),
                        "missed": att.kind.eq("missed-shot").astype(int), "blocked": att.kind.eq("blocked-shot").astype(int),
                        "ixg": att.xg, "hd": (att.kind.ne("blocked-shot") & (att.dist <= 25)).astype(int)}).groupby(KEYS).sum()
    rows = []
    ev_g, fo_g = dict(tuple(att[["game_id", "t", "team"]].groupby("game_id"))), dict(tuple(fo.groupby("game_id")))
    for gid, s in shifts.groupby("game_id"):
        if gid not in ev_g:
            continue
        e, f = ev_g[gid], fo_g.get(gid, fo.iloc[:0])
        st, en, tm = s.start.to_numpy()[:, None], s.end.to_numpy()[:, None], s.team_id.to_numpy()[:, None]
        inside = (st < e.t.to_numpy()[None]) & (e.t.to_numpy()[None] <= en)
        own = tm == e.team.to_numpy()[None]
        fin = (st <= f.t.to_numpy()[None]) & (f.t.to_numpy()[None] < en) & (tm == f.team.to_numpy()[None])
        rows.append(pd.DataFrame({"game_id": gid, "player_id": s.player_id.to_numpy(), "cf": (inside & own).sum(1),
                                  "ca": (inside & ~own).sum(1), "oz": (fin & (f.zone.to_numpy() == "O")[None]).sum(1),
                                  "dz": (fin & (f.zone.to_numpy() == "D")[None]).sum(1)}))
    onice = pd.concat(rows).groupby(KEYS).sum()
    games = set(att.game_id) & set(shifts.game_id)
    g = onice.join(ind, how="left").fillna(0).reset_index()
    return g[g.game_id.isin(games)]


def add_inputs(f: pd.DataFrame, pg: pd.DataFrame) -> pd.DataFrame:
    f = f.merge(pg, on=KEYS, how="left").sort_values(["player_id", "game_date", "game_id"]).reset_index(drop=True)
    has = f.cf.notna().to_numpy()
    dec = 0.5 ** (1 / HALF_LIFE)
    vals = f[COUNTS].fillna(0).to_numpy(float)
    toi = f.toi_minutes.fillna(0).to_numpy(float)
    S, T = np.full((len(f), len(COUNTS)), np.nan), np.full(len(f), np.nan)
    for _, idx in f.groupby("player_id").indices.items():
        s, t, seen = np.zeros(len(COUNTS)), 0.0, False
        for i in idx:
            if seen:
                S[i], T[i] = s, t
            if has[i]:
                s, t, seen = s * dec + vals[i], t * dec + toi[i], True
    per60 = S / np.where(T > 0, T, np.nan)[:, None] * 60
    for j, c in enumerate(COUNTS):
        f[c + "60"] = per60[:, j]
    sog, attempts = S[:, 0] + S[:, 1], S[:, 0] + S[:, 1] + S[:, 2] + S[:, 3]
    league = np.nansum(sog) / np.nansum(attempts)
    f["on_target"] = (sog + 20 * league) / (attempts + 20)
    f["oz_share"] = (S[:, 8] + 20 * 0.5) / (S[:, 8] + S[:, 9] + 20)
    return f


def main() -> int:
    att, fo, shifts = load()
    pg = per_game(att, fo, shifts)
    print("player-games with play-by-play and shifts", len(pg), "games", pg.game_id.nunique(), flush=True)
    logs, pos = research.pull()
    f = build(normalize_logs(logs), pos)
    f = f[f.toi_avg_10.notna() & f.shrunk_lambda_180.notna()].reset_index(drop=True)
    f = add_inputs(f, pg)
    f["date"] = f.game_date.dt.strftime("%Y-%m-%d")
    out = []
    for window, train, test in (
            ("2025-10..12", f.season.eq(2024), f.season.eq(2025) & f.date.lt("2026-01-01")),
            ("2026-01..04", f.season.isin([2024, 2025]) & f.date.lt("2026-01-01"), f.season.eq(2025) & f.date.ge("2026-01-01")),
            ("2026-10..", f.season.isin([2024, 2025]), f.season.eq(2026) & f.date.le(LAST_2026_PBP))):
        a, b = f[train], f[test].copy()
        for arm, cols in ARMS.items():
            m = HistGradientBoostingRegressor(**BASE_KW).fit(a[cols].astype(float).to_numpy(), a.shots_on_goal.to_numpy(int))
            b[arm] = m.predict(b[cols].astype(float).to_numpy())
        out.append(b.assign(window=window))
        print(window, "train", len(a), "test", len(b), b.date.min(), b.date.max(),
              "input coverage", round(float(b.cf60.notna().mean()), 3), flush=True)
    OUT.mkdir(parents=True, exist_ok=True)
    cols = ["window", "date", "game_id", "player_id", "shots_on_goal", *ARMS, *DETAIL, *ONICE]
    pd.concat(out)[cols].loc[:, lambda d: ~d.columns.duplicated()].to_pickle(OUT / "predictions.pkl")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
