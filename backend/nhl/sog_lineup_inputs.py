"""SOG lineup inputs: linemates, role and matchup from shift charts and play-by-play (NHL Backlog P2.82).

Shared by the research script (`scripts/research_nhl_sog_lineup_inputs.py`), the freeze and the SOG
candidate shadow ``SOG_MR_LINEUP``.

- From each player's previous game: his two most-shared teammates by on-ice time (``lm1``, ``lm2``), their
  SOG per 60 as of tonight (``lm_sog60``), how many of them are in tonight's rows (``lm_present``; training:
  dressed, live: tonight's candidate list), linemate stability against the game before (``lm_stable``) and
  his ice-time rank among his team's forwards or defence (``toi_rank_last``).
- Driver or passenger: his share of his on-ice team attempts, decayed half-life 10 (``att_share``).
- Matchup: tonight's opponent defence ranked by ``toi_avg_10``, on-ice attempts against per 60 of the top
  pair and of the rest (``opp_top_d_ca60``, ``opp_depth_d_ca60``).

Live: ``target_inputs`` rebuilds the research frame from the database (research login, read-only) with
tonight's rows appended, so the live inputs come from the same code as the training inputs. Per-game
play-by-play and shift counts are cached under ``CACHE``; games not yet cached are read from the
play-by-play store (fetched from the public NHL feed when missing) and ``nhl.shiftcharts_shifts``.
"""
from __future__ import annotations

import json
import os
import time
import urllib.error
import urllib.request
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
KEYS = ["game_id", "player_id"]
LINEUP = ["lm_sog60", "lm_present", "lm_stable", "toi_rank_last", "att_share", "opp_top_d_ca60", "opp_depth_d_ca60"]
CACHE = ROOT / "artifacts/operational/nhl/sog_candidate_shadows/lineup_cache"
PBP_URL = "https://api-web.nhle.com/v1/gamecenter/{game_id}/play-by-play"


def linemates(shifts: pd.DataFrame) -> pd.DataFrame:
    """Per player-game: his two teammates with the most shared on-ice seconds, and his total seconds."""
    rows = []
    for (gid, team), s in shifts.groupby(["game_id", "team_id"]):
        pid, st, en = s.player_id.to_numpy(), s.start.to_numpy(), s.end.to_numpy()
        ov = np.clip(np.minimum(en[:, None], en[None]) - np.maximum(st[:, None], st[None]), 0, None)
        players = np.unique(pid)
        ix = np.searchsorted(players, pid)
        m = np.zeros((len(players), len(players)))
        np.add.at(m, (ix[:, None], ix[None]), ov)
        tot = np.diag(m).copy()
        np.fill_diagonal(m, -1)
        top = np.argsort(-m, axis=1)[:, :2]
        for i, p in enumerate(players):
            rows.append((gid, int(team), int(p), int(players[top[i, 0]]), int(players[top[i, 1]]) if len(players) > 2 else -1, tot[i]))
    return pd.DataFrame(rows, columns=["game_id", "team_id", "player_id", "lm1", "lm2", "secs"])


def add_lineup(f: pd.DataFrame, lm: pd.DataFrame) -> pd.DataFrame:
    """LINEUP inputs on a frame with the play-by-play per-60 inputs (``research_nhl_sog_pbp_inputs.add_inputs``)."""
    f = f.sort_values(["player_id", "game_date", "game_id"]).reset_index(drop=True)
    f["team_id"] = np.where(f.is_home.astype(bool), f.home_team_id, f.away_team_id).astype(int)
    f["opp_id"] = np.where(f.is_home.astype(bool), f.away_team_id, f.home_team_id).astype(int)
    lm = lm.merge(f[KEYS + ["is_defense"]], on=KEYS, how="left")
    lm["toi_rank"] = lm.groupby(["game_id", "team_id", "is_defense"]).secs.rank(ascending=False)
    f["prev_gid"] = f.groupby("player_id").game_id.shift(1)
    f["prev2_gid"] = f.groupby("player_id").game_id.shift(2)
    last = lm.drop_duplicates(KEYS).set_index(KEYS)[["lm1", "lm2", "toi_rank"]]
    p1 = last.reindex(pd.MultiIndex.from_arrays([f.prev_gid.fillna(-1).astype(int), f.player_id])).to_numpy()
    p2 = last.reindex(pd.MultiIndex.from_arrays([f.prev2_gid.fillna(-1).astype(int), f.player_id])).to_numpy()
    f["toi_rank_last"] = p1[:, 2]
    a1, a2, b1, b2 = p1[:, 0], p1[:, 1], p2[:, 0], p2[:, 1]
    same = ((a1 == b1) | (a1 == b2)).astype(float) + ((a2 == b1) | (a2 == b2)).astype(float)
    f["lm_stable"] = np.where(np.isnan(a1) | np.isnan(b1), np.nan, same)  # 0-2 linemates kept from the game before
    # linemates' SOG per 60 as of tonight: their latest value on or before tonight's date (each row is strictly prior)
    tonight = set(zip(f.game_id, f.player_id))
    rate = f[["player_id", "game_date", "sog60_10"]].dropna().sort_values("game_date")
    vals, present = [], []
    for col in (a1, a2):
        q = pd.DataFrame({"player_id": col, "game_date": f.game_date.to_numpy(), "row": np.arange(len(f))}).dropna()
        q["player_id"] = q.player_id.astype(int)
        q = pd.merge_asof(q.sort_values("game_date"), rate, on="game_date", by="player_id", direction="backward")
        v = np.full(len(f), np.nan)
        v[q.row.to_numpy()] = q.sog60_10.to_numpy()
        vals.append(v)
        present.append(np.array([np.nan if np.isnan(c) else float((g, int(c)) in tonight) for g, c in zip(f.game_id, col)]))
    with np.errstate(all="ignore"):
        f["lm_sog60"] = np.nanmean(np.vstack(vals), axis=0) if len(f) else np.nan
    f["lm_present"] = np.where(np.isnan(a1), np.nan, np.nan_to_num(present[0]) + np.nan_to_num(present[1]))
    att = f.ev_sog60 + f.pp_sog60 + f.missed60 + f.blocked60
    f["att_share"] = (att / f.cf60).where(f.cf60 > 0)
    d = f[f.is_defense.astype(bool)][["game_id", "team_id", "toi_avg_10", "ca60"]].dropna()
    d["r"] = d.groupby(["game_id", "team_id"]).toi_avg_10.rank(ascending=False, method="first")
    top = d[d.r <= 2].groupby(["game_id", "team_id"]).ca60.mean().rename("opp_top_d_ca60")
    rest = d[d.r > 2].groupby(["game_id", "team_id"]).ca60.mean().rename("opp_depth_d_ca60")
    opp = pd.concat([top, rest], axis=1).reset_index().rename(columns={"team_id": "opp_id"})
    return f.merge(opp, on=["game_id", "opp_id"], how="left")


def fetch_pbp(game_id: int, store: Path, attempts: int = 5) -> bool:
    """Fetch one finished game's official play-by-play into the store; False if unavailable."""
    req = urllib.request.Request(PBP_URL.format(game_id=game_id), headers={"User-Agent": "proppadia-nhl-research/1.0"})
    for a in range(attempts):
        try:
            with urllib.request.urlopen(req, timeout=30) as r:
                body = r.read()
            d = json.loads(body)
            if int(d.get("id", -1)) != game_id or str(d.get("gameState")) not in ("OFF", "FINAL"):
                return False
            store.mkdir(parents=True, exist_ok=True)
            (store / f"game={game_id}.play-by-play.json").write_bytes(body)
            return True
        except (urllib.error.URLError, TimeoutError, json.JSONDecodeError):
            if a + 1 < attempts:
                time.sleep(min(2 ** a, 16))
    return False


def _db():
    import psycopg
    from dotenv import dotenv_values
    from backend.nhl.database_access import database_url
    env = {**os.environ, **{k: v for k, v in dotenv_values(ROOT / "backend/.env").items() if v is not None}}
    return psycopg.connect(database_url("research", environ=env), prepare_threshold=None)


def update_cache(before_date: str) -> dict:
    """Add per-game counts and linemates for finished regular-season games before ``before_date`` not yet cached."""
    from backend.nhl.scripts import research_nhl_points_onice_xg as ox
    from backend.nhl.scripts import research_nhl_sog_pbp_inputs as pbp
    pg_file, lm_file = CACHE / "per_game.pkl", CACHE / "linemates.pkl"
    pg, lm = pd.read_pickle(pg_file), pd.read_pickle(lm_file)
    with _db() as c, c.cursor() as cur:
        cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        cur.execute("SELECT game_id::bigint FROM nhl.games WHERE game_type = 2 AND season >= 2026 AND game_date < %s", (before_date,))
        todo = sorted({int(r[0]) for r in cur.fetchall()} - set(lm.game_id))
        shifts = pd.DataFrame()
        if todo:
            cur.execute("""SELECT s.game_id::bigint, s.player_id::bigint, s.team_id::bigint, s.period, s.start_time, s.end_time
                             FROM nhl.shiftcharts_shifts s WHERE s.game_id = ANY(%s) AND s.period <= 4""", (todo,))
            rows = cur.fetchall()
            shifts = pd.DataFrame([(g, p, t, ox.game_seconds(int(per), ox.mmss(str(a))), ox.game_seconds(int(per), ox.mmss(str(b))))
                                   for g, p, t, per, a, b in rows], columns=["game_id", "player_id", "team_id", "start", "end"])
    fetched, missing = 0, []
    att, fo = [], []
    for gid in todo:
        f = ox.PBP_2026 / f"game={gid}.play-by-play.json"
        if not f.is_file():
            fetched += fetch_pbp(gid, ox.PBP_2026)
        if not f.is_file() or shifts.empty or gid not in set(shifts.game_id):
            missing.append(gid)
            continue
        a, b = pbp.parse(json.load(open(f)))
        att += a
        fo += b
    done = [g for g in todo if g not in missing]
    if done:
        s = shifts[shifts.game_id.isin(done)]
        new_pg = pbp.per_game(pd.DataFrame(att).drop_duplicates(["game_id", "t", "team", "shooter", "kind"]), pd.DataFrame(fo).drop_duplicates(), s)
        pd.concat([pg, new_pg], ignore_index=True).to_pickle(pg_file)
        pd.concat([lm, linemates(s)], ignore_index=True).to_pickle(lm_file)
    return {"games_added": len(done), "pbp_fetched": int(fetched), "games_waiting": missing}


def target_inputs(frame: pd.DataFrame, slate_date: str) -> tuple[pd.DataFrame, dict]:
    """LINEUP inputs for tonight's rows (``frame``: the run's V2 inputs with team ids and MEM_ROLE)."""
    from backend.nhl.scripts import research_nhl_sog_hgb_count_model as research
    from backend.nhl.scripts import research_nhl_sog_pbp_inputs as pbp
    from backend.nhl.sog_hgb_features import build, normalize_logs
    meta = update_cache(slate_date)
    logs, pos = research.pull()
    f = build(normalize_logs(logs), pos)
    f = f[f.toi_avg_10.notna() & f.shrunk_lambda_180.notna() & f.game_date.lt(pd.Timestamp(slate_date))]
    t = frame[KEYS + ["is_home", "is_defense", "home_team_id", "away_team_id", "sog60_10", "toi_avg_10"]].copy()
    t["game_date"] = pd.Timestamp(slate_date)
    t["toi_minutes"] = np.nan
    allrows = pd.concat([f, t], ignore_index=True)
    allrows = pbp.add_inputs(allrows, pd.read_pickle(CACHE / "per_game.pkl"))
    out = add_lineup(allrows, pd.read_pickle(CACHE / "linemates.pkl"))
    out = out[out.game_date.eq(pd.Timestamp(slate_date))][KEYS + LINEUP]
    return out.drop_duplicates(KEYS), {**meta, "coverage": {c: float(out[c].notna().mean()) for c in LINEUP}}
