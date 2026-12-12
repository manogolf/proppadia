"""Points shadows TGS_COMBINED and TGS_COMBINED_A025 (operator 2026-12-11: "setup combined shadow for 0.5, 1.5";
NHL Backlog P2.122; research `scripts/research_nhl_points_team_goal_share.py`, `scripts/research_nhl_points_per_line.py`).

TGS (team goals x involvement share) prices each skater as Poisson(expected team goals x his points per team goal):
- expected team goals: league goals per team-game this season before the slate (plus K_L team-games of last season) x
  team offense x opponent defense (this season before the slate plus K_T games of last season's ratio) x home / away.
- points per team goal: his own, decayed per game (half-life HL games, C carried over a season break), shrunk by K_Q
  team goals to his role's rate (position x decayed TOI band x decayed PP TOI band, earlier seasons only), times
  (TOI last 3 / decayed TOI) ^ GAMMA.
The arms are derived from MATCHUP_SEASON (production Points from 2026-12-10) on the same capture: MATCHUP_SEASON splits
each team-game's points among its players, TGS sets the team-game's total:
    team total = H x r x (T / (H x r)) ^ alpha   (H, T = MATCHUP_SEASON / TGS sums over the team's rows that night,
                                                 r = the slate's TGS / MATCHUP_SEASON ratio)
- TGS_COMBINED: alpha 1, read at Points 0.5.
- TGS_COMBINED_A025: alpha 0.25 (chosen on 2025-26 at 1.5 + 2.5), read at Points 1.5.
Points 2.5 stays with MATCHUP_SEASON (production). Both arms write every line so the grader treats them like any arm.
Inputs, strictly before the slate: restored official outcomes 2023-2025 (`points_matchup_shadow.LAST_SEASON`) with PP
TOI from the official powerplay report (that file's own PP column is the pre-correction value, about 0.3 min a game in
2023-24 and 2024-25; replaced 2026-12-11), this season's postgame reconciliations, the capture's own skater logs (PP TOI, home) and slate, roster observations up to the
slate (positions). Parameters frozen 2026-12-11 from the research (chosen on 2024-25; retuned the same day after the PP TOI fix). No fitted artifact, no
calibration, no market input. Shadow only.
"""
from __future__ import annotations

import functools
import glob
import json
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd
from scipy.stats import poisson

from backend.nhl import points_candidate_shadows as shadow
from backend.nhl import points_matchup_shadow as pm

ARM, ARM_A025 = "TGS_COMBINED", "TGS_COMBINED_A025"
ALPHA = {ARM: 1.0, ARM_A025: 0.25}
ARMS = (ARM, ARM_A025)
READ_AT = {ARM: 0.5, ARM_A025: 1.5}
BASE_ARM = pm.ARM
FIRST_SLATE = "2026-11-16"
# Retuned 2026-12-11 on 2024-25 after the PP TOI fix (was HL 60, K_Q 32 on the pre-correction PP column).
PARAMS = {"HL": 30.0, "C": 0.8, "K_Q": 64.0, "GAMMA": 0.5, "K_T": 30.0, "K_L": 300.0}
PP_SOURCE = "official powerplay report (P2.114)"
TOI_EDGES = [0, 12, 15, 18, 21, 99]
PP_EDGES = [-1, 0.25, 1.0, 2.5, 99]
ROSTER_ROOT = shadow.ROOT / "artifacts/operational/nhl/roster_observations"
KEYS = shadow.KEYS


def _minutes(v) -> float:
    s = str(v)
    if ":" in s:
        m, sec = s.split(":")[:2]
        return float(m) + float(sec) / 60
    try:
        return float(s)
    except ValueError:
        return np.nan


def positions(until: str | None = None) -> dict:
    """Player id -> F / D / G from the roster observations (slates up to ``until`` when given)."""
    pos = {}
    for f in sorted(glob.glob(str(ROSTER_ROOT / "**/roster_snapshot.jsonl"), recursive=True)):
        day = f.split("slate_date=")[1][:10] if "slate_date=" in f else ""
        if until and day > until:
            continue
        for line in open(f):
            r = json.loads(line)
            if r.get("position"):
                pos[int(r["player_id"])] = "D" if r["position"] == "D" else ("G" if r["position"] == "G" else "F")
    return pos


@functools.lru_cache(maxsize=1)
def official_pp_minutes() -> pd.DataFrame:
    """PP TOI per player-game from the hash-checked official powerplay report (P2.114's source)."""
    from backend.nhl.scripts import research_nhl_points_pp_component as ppc
    return ppc.pp_table()[KEYS + ["pp_min"]].rename(columns={"pp_min": "pp_toi"})


def load_history(before: str, skater_logs: Path, home: dict, pos: dict) -> pd.DataFrame:
    """Regular-season player-games 2023-24 onward, strictly before ``before``, with team goals per team-game.
    Past seasons' PP TOI comes from the official powerplay report, not the restored file (see the module note)."""
    h = pd.read_csv(pm.LAST_SEASON, low_memory=False,
                    usecols=["player_id", "game_id", "game_date", "canonical_season", "team_id", "realized_points", "goals",
                             "is_home", "same_game_realized_toi_minutes"])
    h = h.rename(columns={"game_date": "date", "canonical_season": "season", "realized_points": "points",
                          "same_game_realized_toi_minutes": "toi"})
    h = h.merge(official_pp_minutes(), on=KEYS, how="left")
    cur = pm.season_games(before)
    cur = cur.rename(columns={"official_points": "points", "official_goals": "goals"})[
        ["player_id", "game_id", "date", "team_id", "points", "goals", "toi"]]
    cur["toi"] = cur.toi.map(_minutes)
    cur["season"] = int(shadow.season_of(before))
    logs = pd.read_csv(skater_logs, usecols=["game_id", "player_id", "pp_toi_minutes", "home_team_id"], low_memory=False)
    home = {**dict(logs.drop_duplicates("game_id")[["game_id", "home_team_id"]].itertuples(index=False)), **home}
    cur = cur.merge(logs[["game_id", "player_id", "pp_toi_minutes"]].rename(columns={"pp_toi_minutes": "pp_toi"}),
                    on=KEYS, how="left")
    cur["is_home"] = [float(home[g] == t) if g in home else np.nan for g, t in zip(cur.game_id, cur.team_id)]
    pg = pd.concat([h, cur], ignore_index=True)
    pg = pg[(pg.game_id // 10000) % 100 == 2].copy()
    pg["date"] = pg.date.astype(str).str[:10]
    pg = pg[pg.date < before]
    pg["opp_id"] = pm._opponents(pg)
    pg = pg.dropna(subset=["opp_id", "points"]).copy()
    pg["is_home"] = pg.is_home.fillna(0.5)     # unknown home flag: no home adjustment
    pg["pos"] = pg.player_id.map(pos).fillna("U")
    pg = pg[pg.pos != "G"]
    tg = pg.groupby(["game_id", "team_id"]).goals.sum().rename("team_goals")   # sum of its skaters' official goals
    pg = pg.join(tg, on=["game_id", "team_id"])
    return pg.sort_values(["date", "game_id", "player_id"]).reset_index(drop=True)


def team_lambda(pg: pd.DataFrame, K_T: float, K_L: float, days: set | None = None) -> pd.Series:
    """Expected team goals per row from games strictly before the row's date (this season + last season's ratios).
    ``days`` limits the work to those slate dates (other rows NaN); season-end ratios are always built."""
    games = pg.drop_duplicates(["game_id", "team_id"])[["season", "date", "game_id", "team_id", "opp_id", "is_home", "team_goals"]]
    out = {}
    prev = {"L": float(games[games.season == games.season.min()].team_goals.mean()), "off": {}, "def": {}, "home": 1.0, "away": 1.0}
    for season in sorted(games.season.unique()):
        g = games[games.season == season]
        for d in sorted(g.date.unique()):
            if days is not None and d not in days:
                continue
            before, today = g[g.date < d], g[g.date == d]
            L = (before.team_goals.sum() + K_L * prev["L"]) / (len(before) + K_L)
            gf = before.groupby("team_id").team_goals.agg(["sum", "size"])
            ga = before.groupby("opp_id").team_goals.agg(["sum", "size"])
            for r in today.itertuples(index=False):
                o = gf.loc[r.team_id] if r.team_id in gf.index else {"sum": 0.0, "size": 0}
                a = ga.loc[r.opp_id] if r.opp_id in ga.index else {"sum": 0.0, "size": 0}
                off = (o["sum"] + K_T * L * prev["off"].get(r.team_id, 1.0)) / (o["size"] + K_T) / L
                dfn = (a["sum"] + K_T * L * prev["def"].get(r.opp_id, 1.0)) / (a["size"] + K_T) / L
                ha = prev["home"] if r.is_home == 1 else (prev["away"] if r.is_home == 0 else 1.0)
                out[(r.game_id, r.team_id)] = L * off * dfn * ha
        lg = g.team_goals.mean()
        prev = {"L": lg, "off": (g.groupby("team_id").team_goals.mean() / lg).to_dict(),
                "def": (g.groupby("opp_id").team_goals.mean() / lg).to_dict(),
                "home": g[g.is_home == 1].team_goals.mean() / lg, "away": g[g.is_home == 0].team_goals.mean() / lg}
    return pd.Series([out.get((a, b), np.nan) for a, b in zip(pg.game_id, pg.team_id)], index=pg.index)


def player_share(pg: pd.DataFrame, HL: float, C: float, K_Q: float, GAMMA: float) -> pd.Series:
    """Points per team goal before each game: decayed own history shrunk to the role rate, times the TOI move."""
    decay = 0.5 ** (1 / HL)
    order = pg.sort_values(["player_id", "date", "game_id"]).index.to_numpy()
    pid, season = pg.player_id.to_numpy()[order], pg.season.to_numpy()[order]
    pts, tgl = pg.points.to_numpy(float)[order], pg.team_goals.to_numpy(float)[order]
    toi = pg.toi.to_numpy(float)[order]
    pp = np.nan_to_num(pg.pp_toi.to_numpy(float)[order])
    n = len(order)
    sp, st, stoi, spp, sw = (np.zeros(n) for _ in range(5))
    last3 = np.full(n, np.nan)
    a = b = t = p = w = 0.0
    recent: list[float] = []
    for i in range(n):
        if i == 0 or pid[i] != pid[i - 1]:
            a = b = t = p = w = 0.0
            recent = []
        elif season[i] != season[i - 1]:
            a, b, t, p, w = a * C, b * C, t * C, p * C, w * C
        sp[i], st[i], stoi[i], spp[i], sw[i] = a, b, t, p, w
        last3[i] = np.mean(recent[-3:]) if recent else np.nan
        a, b = a * decay + pts[i], b * decay + tgl[i]
        if np.isfinite(toi[i]):
            t, p, w = t * decay + toi[i], p * decay + pp[i], w * decay + 1
            recent.append(toi[i])
    f = pd.DataFrame({"sp": sp, "st": st, "toi_d": np.where(sw > 0, stoi / np.maximum(sw, 1e-9), np.nan),
                      "pp_d": np.where(sw > 0, spp / np.maximum(sw, 1e-9), np.nan), "last3": last3}, index=order).sort_index()
    pos = pg.pos.where(pg.pos != "U", np.where(f.toi_d > 20.5, "D?", "F?"))
    role = pos + "|" + pd.cut(f.toi_d.fillna(13), TOI_EDGES).astype(str) + "|" + pd.cut(f.pp_d.fillna(0), PP_EDGES).astype(str)
    # role rate from earlier seasons only (the first season uses its own rows: warm-up, never graded)
    q_role = pd.Series(np.nan, index=pg.index)
    for s in sorted(pg.season.unique()):
        src = (pg.season < s if s > pg.season.min() else pg.season == s) & pg.points.notna()
        r = pd.DataFrame({"role": role[src], "p": pg.points[src], "t": pg.team_goals[src]}).groupby("role")[["p", "t"]].sum()
        rate = (r.p / r.t.clip(lower=1)).to_dict()
        overall = float(pg.points[src].sum() / pg.team_goals[src].sum())
        q_role[pg.season == s] = role[pg.season == s].map(rate).fillna(overall)
    q = (f.sp + K_Q * q_role) / (f.st + K_Q)
    move = (f.last3 / f.toi_d).where(f.last3.notna() & f.toi_d.gt(0), 1.0).clip(0.5, 2.0) ** GAMMA
    return q * move


def combined(t: pd.DataFrame, hgb: str, alpha: float = 1.0, lineup: pd.Series | None = None) -> pd.Series:
    """The HGB splits each team-game's points among its players; TGS sets the team-game's total.
    Team total = H x r x (T / (H x r)) ^ alpha; alpha 1 = TGS's teams, alpha 0 = the HGB's teams at TGS's slate level.
    ``lineup`` (bool per row) limits the sums to those rows (live: each team's top LINEUP_SIZE skaters by the HGB, since
    who dresses is not known before the game); the scale then applies to every row of the team."""
    m = pd.Series(True, index=t.index) if lineup is None else lineup.astype(bool)
    key = ["game_id", "team_id"]
    s = t[m].groupby(key)[[hgb, "TGS"]].sum()
    d = t[m].groupby("date")[[hgb, "TGS"]].sum()
    H = t.join(s[hgb].rename("_H"), on=key)._H
    T = t.join(s.TGS.rename("_T"), on=key)._T
    r = t.date.map(d.TGS / d[hgb])
    return t[hgb] / H * (H * r) * (T / (H * r)) ** alpha


def projected_lineup(t: pd.DataFrame, hist: pd.DataFrame) -> pd.Series:
    """Pregame lineup guess: the skaters who played the team's previous game this season (strictly before the slate).
    A team without a previous game this season (or no match) uses all its rows."""
    cur = hist[hist.season == hist.season.max()]
    last = cur[cur.date == cur.groupby("team_id").date.transform("max")]
    dressed = set(zip(last.team_id.astype(int), last.player_id.astype(int)))
    m = pd.Series([(int(a), int(b)) in dressed for a, b in zip(t.team_id, t.player_id)], index=t.index)
    has = m.groupby([t.game_id, t.team_id]).transform("any")
    return m | ~has


def score_capture(capture_dir: Path, *, output_root: Path = shadow.OUTPUT_ROOT) -> dict:
    """Write both TGS arms for one capture from MATCHUP_SEASON's predictions; skips when done or not ready."""
    capture_dir = Path(capture_dir)
    outs = {a: shadow.output_dir(capture_dir, a, output_root) for a in ARMS}
    if all((o / "summary.json").is_file() for o in outs.values()):
        return {"status": "EXISTS", "path": str(capture_dir)}
    base_dir = shadow.output_dir(capture_dir, BASE_ARM, output_root)
    if not (base_dir / "predictions.csv").is_file():
        return {"status": "SKIPPED_BASE_ARM_MISSING", "path": str(capture_dir)}
    pred = pd.read_csv(base_dir / "predictions.csv")[KEYS + ["expected_points"]].rename(columns={"expected_points": BASE_ARM})
    slate = pd.read_csv(capture_dir / "source_input_00_canonical_slate.csv")[KEYS + ["team_id", "home_team_id", "away_team_id"]]
    day = str(pd.read_csv(capture_dir / "features.csv", usecols=["slate_date"]).slate_date.iloc[0])
    tonight = pred.merge(slate, on=KEYS, how="left", validate="one_to_one")
    tonight["opp_id"] = np.where(tonight.team_id == tonight.home_team_id, tonight.away_team_id, tonight.home_team_id)
    tonight["is_home"] = (tonight.team_id == tonight.home_team_id).astype(float)
    home = dict(slate.drop_duplicates("game_id")[["game_id", "home_team_id"]].itertuples(index=False))
    pos = positions(until=day)
    hist = load_history(day, capture_dir / "source_input_02_official_skater_logs.csv", home, pos)
    rows = tonight[KEYS + ["team_id", "opp_id", "is_home"]].assign(
        date=day, season=int(shadow.season_of(day)), points=np.nan, goals=np.nan, toi=np.nan, pp_toi=np.nan, team_goals=np.nan)
    rows["pos"] = rows.player_id.map(pos).fillna("U")
    pg = pd.concat([hist, rows], ignore_index=True)
    lam = team_lambda(pg, PARAMS["K_T"], PARAMS["K_L"], days={day})
    share = player_share(pg, PARAMS["HL"], PARAMS["C"], PARAMS["K_Q"], PARAMS["GAMMA"])
    today = pg.date.eq(day) & pg.points.isna()
    tgs = pg.loc[today, KEYS].assign(TGS=(lam * share)[today].to_numpy())
    frame = tonight.merge(tgs, on=KEYS, how="left", validate="one_to_one")
    frame["TGS"] = frame.TGS.fillna(frame[BASE_ARM])   # a player TGS cannot rate keeps MATCHUP_SEASON's own number
    frame["date"] = day
    team_level = frame.groupby(["game_id", "team_id"])[["TGS", BASE_ARM]].sum()
    stamp = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    for arm in ARMS:
        if (outs[arm] / "summary.json").is_file():
            continue
        f = frame.assign(expected_points=combined(frame, BASE_ARM, ALPHA[arm], lineup=projected_lineup(frame, hist)))
        for line in (0.5, 1.5, 2.5):
            f[f"prob_over_{str(line).replace('.', '_')}"] = poisson.sf(int(line), f.expected_points)
        outs[arm].mkdir(parents=True, exist_ok=True)
        f[KEYS + ["team_id", "opp_id", "TGS", BASE_ARM] + shadow.PRED_COLS].to_csv(outs[arm] / "predictions.csv", index=False,
                                                                                  float_format="%.10g")
        summary = {"schema_version": shadow.SCHEMA, "arm": arm, "derived_from": BASE_ARM, "slate_date": day,
                   "capture_dir": str(capture_dir.relative_to(shadow.ROOT)), "rows": int(len(f)), "alpha": ALPHA[arm],
                   "read_at_line": READ_AT[arm], "params": PARAMS, "pp_source": PP_SOURCE, "history_rows": int(len(hist)),
                   "tgs_missing_rows": int(tgs.TGS.isna().sum() + len(frame) - len(tgs)),
                   "lineup": "previous game's skaters", "slate_ratio_tgs_over_base": round(float(frame.TGS.sum() / frame[BASE_ARM].sum()), 4),
                   "team_ratio_range": [round(float((team_level.TGS / team_level[BASE_ARM]).min()), 4),
                                        round(float((team_level.TGS / team_level[BASE_ARM]).max()), 4)],
                   "scored_at_utc": stamp, "role": "SHADOW", "production_unchanged": True, "database_writes": 0}
        (outs[arm] / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    return {"status": "SCORED", "arms": list(ARMS), "rows": int(len(frame)), "path": str(capture_dir)}
