#!/usr/bin/env python3
"""Build player-game logs from the P2.105 raw backfill, and the 2023-24 parity gate (NHL Backlog P2.105; research only).

Per regular-season game saved by ``backfill_nhl_points_pre2023_raw.py``: skaters from the boxscore (goals, assists, SOG, TOI,
position, team, home/away), shot attempts by the daily seeder's rule (``points_attempts_source.reconcile_attempts_per_skater``,
P2.37; unresolved skaters missing), PP TOI from the
NHL stats API `skater/timeonice` `ppTimeOnIce` (the source of record since P2.45; ev and sh time beside it). The shift-chart
reconstruction (``recover_nhl_historical_pp_toi.validate_game``) is kept as ``pp_toi_shift_minutes`` for reference only.

    ./bin/python backend/nhl/scripts/build_nhl_points_pre2023_logs.py              # build every saved season
    ./bin/python backend/nhl/scripts/build_nhl_points_pre2023_logs.py --parity     # 2023-24 against the database (read-only)
    ./bin/python backend/nhl/scripts/build_nhl_points_pre2023_logs.py --pp         # PP points per player-game (P2.114) + 2023-24 gate
"""
from __future__ import annotations

import argparse
import gzip
import json
import sys
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
from backend.nhl.scripts.backfill_nhl_points_pre2023_raw import OUT, RAW  # noqa: E402

LOGS = OUT / "logs"
ATTEMPT_KINDS = {"shot-on-goal", "missed-shot", "blocked-shot", "goal"}


def _load(d: Path, kind: str) -> dict:
    with gzip.open(d / f"{kind}.json.gz", "rt") as f:
        return json.load(f)


def _mmss(v) -> float:
    m, s = str(v).split(":")
    return int(m) + int(s) / 60


def game_rows(d: Path) -> tuple[list[dict], dict]:
    from backend.nhl.scripts import recover_nhl_historical_pp_toi as rec
    gid = int(d.name.split("=")[1])
    box, pbp, shifts = _load(d, "boxscore"), _load(d, "pbp"), _load(d, "shifts")
    from backend.nhl.points_attempts_source import reconcile_attempts_per_skater
    try:   # the daily seeder's official attempts rule (P2.37); unresolved skaters stay missing
        attempts = reconcile_attempts_per_skater(box, pbp, game_id=gid)["attempts"]
    except Exception:
        attempts = {}
    try:
        pp, _ = rec.validate_game(gid, pbp, box, shifts)
        status = "RECONCILED"
    except Exception as exc:   # keep the game; PP TOI missing
        pp, status = {}, f"{type(exc).__name__}: {exc}"[:160]
    home, away = box["homeTeam"]["id"], box["awayTeam"]["id"]
    rows = []
    for side, is_home in (("homeTeam", True), ("awayTeam", False)):
        st = box["playerByGameStats"][side]
        for grp in ("forwards", "defense"):
            for p in st.get(grp) or []:
                pid = int(p["playerId"])
                rows.append({"game_id": gid, "player_id": pid, "game_date": box["gameDate"], "season": int(str(gid)[:4]),
                             "team_id": home if is_home else away, "opponent_id": away if is_home else home, "is_home": is_home,
                             "position": p.get("position"), "toi_minutes": _mmss(p["toi"]),
                             "pp_toi_shift_minutes": pp.get(pid, {}).get("reconstructed_pp_toi_minutes", np.nan),
                             "shots_on_goal": p.get("sog"), "shot_attempts": attempts.get(pid, np.nan),
                             "goals": p.get("goals"), "assists": p.get("assists"), "points": p.get("points")})
    return rows, {"game_id": gid, "pp_status": status}


def build(season: int) -> pd.DataFrame:
    games = sorted((RAW / f"season={season}").glob("game=*"))
    games = [g for g in games if (g / "shifts.json.gz").is_file()]
    with ProcessPoolExecutor(6) as ex:
        res = list(ex.map(game_rows, games, chunksize=20))
    logs = pd.DataFrame([r for rows, _ in res for r in rows])
    status = pd.DataFrame([s for _, s in res])
    toi = []
    for d in sorted(logs.game_date.unique()):
        with gzip.open(RAW / "stats_timeonice" / f"date={d}.json.gz", "rt") as fh:
            toi += json.load(fh)["data"]
    t = pd.DataFrame(toi)[["gameId", "playerId", "ppTimeOnIce", "evTimeOnIce", "shTimeOnIce"]]
    t = t.rename(columns={"gameId": "game_id", "playerId": "player_id"}).drop_duplicates(["game_id", "player_id"])
    for c, n in (("ppTimeOnIce", "pp_toi_minutes"), ("evTimeOnIce", "ev_toi_minutes"), ("shTimeOnIce", "sh_toi_minutes")):
        t[n] = pd.to_numeric(t[c], errors="coerce") / 60
    logs = logs.merge(t[["game_id", "player_id", "pp_toi_minutes", "ev_toi_minutes", "sh_toi_minutes"]], on=["game_id", "player_id"], how="left")
    LOGS.mkdir(parents=True, exist_ok=True)
    logs.to_pickle(LOGS / f"season={season}.pkl")
    status.to_csv(LOGS / f"pp_status_season={season}.csv", index=False)
    ok = status.pp_status.eq("RECONCILED")
    print(f"season {season}: games {len(games)}, player-games {len(logs)}, PP reconciled {ok.sum()} ({100 * ok.mean():.1f}%); "
          f"failures {status[~ok].pp_status.str.split(':').str[0].value_counts().head(5).to_dict()} | stats API PP TOI "
          f"coverage {logs.pp_toi_minutes.notna().mean():.4f}", flush=True)
    return logs


def parity() -> int:
    """2023-24 built from raw against the database logs (read-only research identity)."""
    from backend.nhl.scripts import research_nhl_sog_hgb_count_model as research
    built = build(2023)
    db, _ = research.pull()
    db = db[db.season.eq(2023) & db.game_type.eq("02")]
    db = db.drop(columns=["goals", "assists"], errors="ignore")
    # the database holds no 2023-24 goals/assists; compare with the official outcomes used for training labels
    from backend.nhl.scripts import research_nhl_points_mem_role_lineup as mrl
    _, pm = mrl.frames()
    db = db.merge(pm[["player_id", "game_id", "goals", "assists"]].astype({"game_id": "int64", "player_id": "int64"}),
                  on=["player_id", "game_id"], how="left")
    keys = ["game_id", "player_id"]
    for f in (built, db):
        f[keys] = f[keys].astype("int64")
    m = built.merge(db, on=keys, suffixes=("_b", "_d"), how="outer", indicator=True)
    print("rows: built", len(built), "database", len(db), m._merge.value_counts().to_dict())
    m = m[m._merge.eq("both")]
    out = {}
    for c, tol, gate in (("goals", 0, .99), ("assists", 0, .99), ("shots_on_goal", 0, .99), ("toi_minutes", .1, .99),
                         ("pp_toi_minutes", .25, .95), ("shot_attempts", 0, .95)):
        a, b = pd.to_numeric(m[f"{c}_b"], errors="coerce"), pd.to_numeric(m[f"{c}_d"], errors="coerce")
        both = a.notna() & b.notna()
        share = float(((a - b).abs() <= tol + 1e-9)[both].mean())
        out[c] = {"compared": int(both.sum()), "within": round(share, 4), "tolerance": tol, "gate": gate,
                  "pass": None if gate is None else share >= gate, "mean_built": round(float(a[both].mean()), 4),
                  "mean_database": round(float(b[both].mean()), 4)}
        print(c, out[c], flush=True)
    (OUT / "parity_2023.json").write_text(json.dumps(out, indent=1))
    gated = [v["pass"] for v in out.values() if v["gate"] is not None]
    print("PARITY", "PASS" if all(gated) else "FAIL")
    return 0 if all(gated) else 1


def pp_rows(d: Path) -> list[dict]:
    """PP goals and assists per skater from the play-by-play (P2.114). A goal is on the power play when the scoring team has
    more skaters than the opponent, each side counted without an extra attacker for a pulled goalie (``situationCode`` =
    away goalie, away skaters, home skaters, home goalie)."""
    gid = int(d.name.split("=")[1])
    pbp = _load(d, "pbp")
    home = pbp["homeTeam"]["id"]
    out = []
    for e in pbp.get("plays", []):
        if e.get("typeDescKey") != "goal" or len(str(e.get("situationCode") or "")) != 4:
            continue
        ag, ask, hsk, hg = (int(c) for c in str(e["situationCode"]))
        dt = e.get("details") or {}
        is_home = dt.get("eventOwnerTeamId") == home
        own, opp = (hsk - (1 - hg), ask - (1 - ag)) if is_home else (ask - (1 - ag), hsk - (1 - hg))
        if own <= opp:
            continue
        for k, kind in (("scoringPlayerId", "pp_goals"), ("assist1PlayerId", "pp_assists"), ("assist2PlayerId", "pp_assists")):
            if dt.get(k):
                out.append({"game_id": gid, "player_id": int(dt[k]), "kind": kind})
    return out


def build_pp(season: int) -> pd.DataFrame:
    games = sorted((RAW / f"season={season}").glob("game=*"))
    with ProcessPoolExecutor(6) as ex:
        res = list(ex.map(pp_rows, games, chunksize=40))
    ev = pd.DataFrame([r for rows in res for r in rows], columns=["game_id", "player_id", "kind"])
    t = ev.assign(n=1).pivot_table(index=["game_id", "player_id"], columns="kind", values="n", aggfunc="sum", fill_value=0)
    t = t.reindex(columns=["pp_goals", "pp_assists"], fill_value=0).reset_index()
    logs = pd.read_pickle(LOGS / f"season={season}.pkl")[["game_id", "player_id"]].astype("int64")
    t = logs.merge(t, on=["game_id", "player_id"], how="left").fillna({"pp_goals": 0, "pp_assists": 0})
    t["pp_points"] = t.pp_goals + t.pp_assists
    t.to_pickle(LOGS / f"pp_season={season}.pkl")
    print(f"season {season}: PP points {int(t.pp_points.sum())} over {len(t)} player-games", flush=True)
    return t


def pp_parity() -> int:
    """2023-24 PP points built from play-by-play against the official skater/powerplay report (gate: 99% exact)."""
    from backend.nhl.scripts import research_nhl_points_pp_component as ppc
    built = build_pp(2023)
    off = ppc.pp_table()
    off = off[off.season.eq(2023)][["game_id", "player_id", "pp_points", "pp_goals"]]
    m = built.merge(off, on=["game_id", "player_id"], suffixes=("_b", "_o"), how="inner")
    out = {c: round(float((m[f"{c}_b"] == m[f"{c}_o"]).mean()), 4) for c in ("pp_points", "pp_goals")}
    out.update({"rows": len(m), "built_total": int(m.pp_points_b.sum()), "official_total": int(m.pp_points_o.sum())})
    print("PP parity 2023-24", out)
    ok = out["pp_points"] >= .99
    print("PP PARITY", "PASS" if ok else "FAIL")
    return 0 if ok else 1


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--parity", action="store_true")
    ap.add_argument("--pp", action="store_true")
    ap.add_argument("--seasons", type=int, nargs="*", default=[2016, 2017, 2018, 2019, 2020, 2021, 2022])
    args = ap.parse_args()
    if args.parity:
        return parity()
    if args.pp:
        if pp_parity():
            return 1
        for s_ in (2015, 2016, 2017, 2018, 2019, 2020, 2021, 2022):
            build_pp(s_)
        return 0
    for s in args.seasons:
        build(s)
    return 0


if __name__ == "__main__":
    sys.exit(main())
