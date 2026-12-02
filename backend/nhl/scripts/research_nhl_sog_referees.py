#!/usr/bin/env python3
"""SOG candidate: referee crew (NHL Backlog P2.93; read-only apart from the saved assignments).

Fetches the two referees per regular-season game (2023-24 onward) from the public NHL feed into
``artifacts/analysis/nhl/sog_hgb_count_model/referees_2026-12-02/referee_assignments.csv`` (only games not yet saved).
Per referee, strictly before tonight: decayed (half-life 40 games) ratio of his games' PP minutes, and of total SOG, to the
season's league mean, shrunk to 1 with 10 games; crew inputs ``ref_pp`` and ``ref_sog`` are the two referees' mean.
Arms on V2's recipe: V2, REF, MR_LINEUP, MR_LINEUP_REF; windows as P2.82. Writes ``predictions.pkl`` beside the assignments.

    ./bin/python backend/nhl/scripts/research_nhl_sog_referees.py
"""
from __future__ import annotations

import json
import sys
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import numpy as np
import pandas as pd
from sklearn.ensemble import HistGradientBoostingRegressor

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
from backend.nhl.scripts import research_nhl_sog_hgb_count_model as research  # noqa: E402
from backend.nhl.scripts import research_nhl_sog_lineup_inputs as lineup_research  # noqa: E402
from backend.nhl.scripts import research_nhl_sog_pbp_inputs as pbp  # noqa: E402
from backend.nhl.sog_hgb_features import BASE_KW, FEATURES  # noqa: E402
from backend.nhl.sog_lineup_inputs import LINEUP  # noqa: E402
from backend.nhl.sog_memory_role import MEMORY, ROLE  # noqa: E402

OUT = ROOT / "artifacts/analysis/nhl/sog_hgb_count_model/referees_2026-12-02"
ASSIGN = OUT / "referee_assignments.csv"
URL = "https://api-web.nhle.com/v1/gamecenter/{game_id}/right-rail"
KEYS = ["game_id", "player_id"]
HALF_LIFE, K_GAMES = 40.0, 10.0
REF = ["ref_pp", "ref_sog"]
MR_LINEUP = FEATURES + MEMORY + ROLE + LINEUP
ARMS = {"V2": FEATURES, "REF": FEATURES + REF, "MR_LINEUP": MR_LINEUP, "MR_LINEUP_REF": MR_LINEUP + REF}


def _fetch_one(gid: int) -> dict:
    for attempt in range(5):
        try:
            req = urllib.request.Request(URL.format(game_id=gid), headers={"User-Agent": "research-client"})
            with urllib.request.urlopen(req, timeout=30) as r:
                info = json.load(r).get("gameInfo", {})
            refs = [x.get("fullName", {}).get("default") for x in info.get("referees", [])]
            return {"game_id": gid, "ref1": refs[0] if refs else None, "ref2": refs[1] if len(refs) > 1 else None,
                    "n_refs": len(refs)}
        except Exception as exc:   # ordinary retry with backoff
            err = f"{type(exc).__name__}: {exc}"[:120]
            time.sleep(2 ** attempt)
    return {"game_id": gid, "ref1": None, "ref2": None, "n_refs": -1, "error": err}


def fetch(game_ids: list[int]) -> pd.DataFrame:
    have = pd.read_csv(ASSIGN) if ASSIGN.is_file() else pd.DataFrame(columns=["game_id", "ref1", "ref2", "n_refs"])
    have = have[have.n_refs.ge(0)]
    todo = sorted(set(game_ids) - set(have.game_id.astype(int)))
    if todo:
        with ThreadPoolExecutor(4) as ex:
            new = pd.DataFrame(list(ex.map(_fetch_one, todo)))
        have = pd.concat([have, new], ignore_index=True)
        OUT.mkdir(parents=True, exist_ok=True)
        have.sort_values("game_id").to_csv(ASSIGN, index=False)
    return have[have.n_refs.ge(0)]


def game_table(logs: pd.DataFrame) -> pd.DataFrame:
    g = logs[logs.game_type.eq("02")].copy()
    g["team_id"] = np.where(g.is_home.astype(bool), g.home_team_id, g.away_team_id)
    team = g.groupby(["game_id", "game_date", "season", "team_id"], as_index=False).agg(pp=("pp_toi_minutes", "max"),
                                                                                      sog=("shots_on_goal", "sum"))
    return team.groupby(["game_id", "game_date", "season"], as_index=False)[["pp", "sog"]].sum().sort_values(["game_date", "game_id"])


def ref_factors(games: pd.DataFrame, assign: pd.DataFrame) -> pd.DataFrame:
    """Crew inputs per game from each referee's earlier games (decayed, shrunk to 1)."""
    g = games.merge(assign[["game_id", "ref1", "ref2"]], on="game_id")
    for c in ("pp", "sog"):
        g[f"{c}_r"] = g[c] / g.groupby("season")[c].transform("mean")
    long = pd.concat([g.rename(columns={"ref1": "ref"}), g.rename(columns={"ref2": "ref"})])[["game_id", "game_date", "ref", "pp_r", "sog_r"]]
    long = long[long.ref.notna()].sort_values(["game_date", "game_id"])
    a = 0.5 ** (1 / HALF_LIFE)
    out = []
    for ref, s in long.groupby("ref"):
        w = sp = ss = 0.0
        rows = []
        for r in s.itertuples(index=False):
            rows.append((r.game_id, ref, (sp + K_GAMES) / (w + K_GAMES), (ss + K_GAMES) / (w + K_GAMES), w))
            w, sp, ss = w * a + 1, sp * a + r.pp_r, ss * a + r.sog_r
        out += rows
    f = pd.DataFrame(out, columns=["game_id", "ref", "f_pp", "f_sog", "w"])
    crew = f.groupby("game_id", as_index=False).agg(ref_pp=("f_pp", "mean"), ref_sog=("f_sog", "mean"))
    return crew, g


def describe(crew: pd.DataFrame, g: pd.DataFrame) -> None:
    t = g.merge(crew, on="game_id")
    for c in REF:
        s = t[t.season.eq(2025)][c]
        print(f"{c} 2025-26 games: sd {s.std():.3f} p10/p90 {np.round(s.quantile([.1, .9]).to_numpy(), 3)}")
    print("game PP minutes vs crew ref_pp, 2025-26 correlation:", round(float(t[t.season.eq(2025)][["pp", "ref_pp"]].corr().iloc[0, 1]), 3),
          "| game SOG vs ref_sog:", round(float(t[t.season.eq(2025)][["sog", "ref_sog"]].corr().iloc[0, 1]), 3))
    long = pd.concat([g.rename(columns={"ref1": "ref"}), g.rename(columns={"ref2": "ref"})])
    per = long.groupby(["ref", "season"]).agg(n=("pp_r", "size"), pp=("pp_r", "mean"), sog=("sog_r", "mean")).reset_index()
    for a, b in ((2023, 2024), (2024, 2025)):
        x = per[per.season.eq(a) & per.n.ge(30)].merge(per[per.season.eq(b) & per.n.ge(30)], on="ref")
        print(f"referee persistence {a}->{b} (30+ games both, n {len(x)}): PP ratio corr {x.pp_x.corr(x.pp_y):.2f}, "
              f"SOG ratio corr {x.sog_x.corr(x.sog_y):.2f}; PP ratio sd {x.pp_y.std():.3f}")


def main() -> int:
    logs, _ = research.pull()
    games = game_table(logs)
    assign = fetch(games[games.season.ge(2023)].game_id.astype(int).tolist())
    print("assignments", len(assign), "of", len(games), "games; two referees:", int(assign.n_refs.eq(2).sum()), flush=True)
    crew, g = ref_factors(games, assign)
    describe(crew, g)
    f = lineup_research.frame().merge(crew, on="game_id", how="left")
    out = []
    for window, train, test in (
            ("2025-10..12", f.season.eq(2024), f.season.eq(2025) & f.date.lt("2026-01-01")),
            ("2026-01..04", f.season.isin([2024, 2025]) & f.date.lt("2026-01-01"), f.season.eq(2025) & f.date.ge("2026-01-01")),
            ("2026-10..", f.season.isin([2024, 2025]), f.season.eq(2026) & f.date.le(pbp.LAST_2026_PBP))):
        a, b = f[train], f[test].copy()
        for arm, cols in ARMS.items():
            m = HistGradientBoostingRegressor(**BASE_KW).fit(a[cols].astype(float).to_numpy(), a.shots_on_goal.to_numpy(int))
            b[arm] = m.predict(b[cols].astype(float).to_numpy())
        out.append(b.assign(window=window))
        print(window, "train", len(a), "test", len(b), "crew coverage", round(float(b.ref_pp.notna().mean()), 3), flush=True)
    cols = ["window", "date", "game_id", "player_id", "shots_on_goal", *ARMS, *REF]
    pd.concat(out)[cols].to_pickle(OUT / "predictions.pkl")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
