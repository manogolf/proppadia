#!/usr/bin/env python3
"""SOG: does deployment (PP unit, line, linemates) help V2, and is it what the market knows? (P2.44/P2.64, 2026-11-24)

Research only, read-only (operator: "Yes, test deployment"). The departure audit (2026-11-24) found
the model's distance from the market mostly unrealized and spread across every input segment,
pointing to information the model lacks. The Points research found the night's PP unit and
linemates behind most of its gap to the market (NHL Backlog, "Actual deployment 2023-2026").

Deployment per player-game from official shift charts, 2023-24..2026-27 (to 2026-11-21):
`tmp/points_lines_hist/actual_lines_2023_2026.pkl`, built by
`tmp/points_lines_hist/build_actual_lines.py` (5v5 trios/pairs by shared 5v5 time, ranked by
5v5 TOI; PP seconds when the team has more skaters; PP1 = top 5 by PP seconds).
Inputs: pp1 (0/1), pp_share (of team PP seconds), unit number (F1-F4 / D1-D3), ev5 share of TOI,
linemates' SOG/60 (their V2 `sog60_20`, strict prior).

  A     V2 recipe (sog_hgb_features.FEATURES)
  PREV  A + the player's previous game's deployment (knowable pregame)
  NOW   A + tonight's actual deployment (not knowable pregame; PP share and 5v5 share also move
        with the game's penalties, so this overstates what any lineup could tell)
  NOW_CARD  A + tonight's PP1, line number and linemates only: the upper bound of a perfect
        projected lineup with PP units (what Daily Faceoff publishes)
  NOW_PP1, NOW_LINE, NOW_MATES  A + one part of tonight's card; PREV_PP1  A + last game's PP1
  START_*  the same parts from the starting lineup (first-period 5v5 lines, first 60 PP seconds), which
        leaves out the night's benchings, injuries and game script

Windows as in the departure audit: 2025-26 fold A (fit 2024-25, score to 2025-12) and fold B
(score 2026-01..04) with the 7 pm ET books' median no-vig; 2026-27 live (fit both seasons) with
the weekly evaluation's two-sided consensus. Poisson log loss vs A on every row; on two-sided
SOG 1.5 lines, log loss vs the market and departure realization (slope of Over - market on
model - market; 1 = real, 0 = noise).
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

import numpy as np
import pandas as pd
from scipy.stats import poisson

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
from backend.nhl.scripts import research_nhl_points_hgb_month_end_refit as base  # noqa: E402
from backend.nhl.scripts import research_nhl_sog_departure_audit as audit  # noqa: E402
from backend.nhl.scripts import research_nhl_sog_game_lines_ppunit as glp  # noqa: E402
from backend.nhl.scripts import research_nhl_sog_hgb_count_model as research  # noqa: E402
from backend.nhl.scripts import research_nhl_sog_situation_ablation as abl  # noqa: E402
from backend.nhl.sog_hgb_features import FEATURES  # noqa: E402

OUT = ROOT / "artifacts/analysis/nhl/sog_deployment_input_2026-11-24"
LINES = ROOT / "tmp/points_lines_hist/actual_lines_2023_2026.pkl"
KEYS = audit.KEYS
DEPLOY = ["pp1", "pp_share", "unit_no", "ev5_share", "mate_sog60"]
PREV = [f"{c}_prev" for c in DEPLOY]
CARD = ["pp1", "unit_no", "mate_sog60"]   # what a projected lineup publishes (PP unit, line, linemates)
SETS = {"A": FEATURES, "PREV": FEATURES + PREV, "NOW": FEATURES + DEPLOY, "NOW_CARD": FEATURES + CARD,
        # the card's parts, one at a time (operator 2026-11-24: "split the gain")
        "NOW_PP1": FEATURES + ["pp1"], "NOW_LINE": FEATURES + ["unit_no"], "NOW_MATES": FEATURES + ["mate_sog60"],
        "PREV_PP1": FEATURES + ["pp1_prev"],
        # starting lineup (operator 2026-11-24: "Build the starting lineup version from shift charts and test
        # it"): first-period 5v5 lines and the first 60 PP seconds, `build_nhl_starting_lineups_history.py`
        "START_CARD": FEATURES + ["pp1_start", "unit_no_start", "mate_sog60_start"],
        "START_PP1": FEATURES + ["pp1_start"], "START_LINE": FEATURES + ["unit_no_start"],
        "START_MATES": FEATURES + ["mate_sog60_start"]}
STARTING = OUT / "starting_lines_2023_2026.pkl"


def _mate_rate(d: pd.DataFrame, frame: pd.DataFrame) -> pd.Series:
    rate = frame.set_index(KEYS).sog60_20
    mates = d[["game_id", "player_id", "mates"]].explode("mates").dropna()
    mates["mate"] = mates.mates.astype("int64")
    mates["r"] = rate.reindex(pd.MultiIndex.from_arrays([mates.game_id, mates.mate])).to_numpy()
    return mates.groupby(KEYS).r.mean().rename("mate_sog60")


def deployment(frame: pd.DataFrame) -> pd.DataFrame:
    """Tonight's and the previous game's deployment per player-game, joined to the V2 frame."""
    d = pd.read_pickle(LINES)
    d = d.astype({"game_id": "int64", "player_id": "int64"})
    d["pp1"] = (d.pp_rank <= 5).astype(float)
    d["unit_no"] = pd.to_numeric(d.unit.astype(str).str[1:], errors="coerce")
    d["ev5_share"] = (d.ev5_sec / d.toi_sec).where(d.toi_sec > 0)
    rate = frame.set_index(KEYS).sog60_20
    mates = d[["game_id", "player_id", "mates"]].explode("mates").dropna()
    mates["mate"] = mates.mates.astype("int64")
    mates["r"] = rate.reindex(pd.MultiIndex.from_arrays([mates.game_id, mates.mate])).to_numpy()
    d = d.merge(mates.groupby(KEYS).r.mean().rename("mate_sog60").reset_index(), on=KEYS, how="left")
    d = d.sort_values(["player_id", "game_date", "game_id"])
    for c in DEPLOY:
        d[f"{c}_prev"] = d.groupby("player_id")[c].shift(1)
    f = frame.merge(d[KEYS + DEPLOY + PREV], on=KEYS, how="left")
    st = pd.read_pickle(STARTING).astype({"game_id": "int64", "player_id": "int64"})
    st["pp1_start"] = st.pp1.astype(float)
    st["unit_no_start"] = pd.to_numeric(st.unit.astype(str).str[1:], errors="coerce")
    st = st.merge(_mate_rate(st, frame).rename("mate_sog60_start").reset_index(), on=KEYS, how="left")
    return f.merge(st[KEYS + ["pp1_start", "unit_no_start", "mate_sog60_start"]], on=KEYS, how="left")


def realization(g: pd.DataFrame, p: str) -> dict:
    dep, real = g[p] - g.market_p_over, g.y - g.market_p_over
    by = pd.DataFrame({"d": g.game_date, "xy": dep * real, "xx": dep ** 2}).groupby("d")[["xy", "xx"]].sum()
    rng = np.random.default_rng(20261124)
    idx = rng.integers(0, len(by), size=(500, len(by)))
    boot = by.xy.to_numpy()[idx].sum(1) / by.xx.to_numpy()[idx].sum(1)
    return {"slope": round(float(by.xy.sum() / by.xx.sum()), 3), "ci95": [round(float(v), 3) for v in np.percentile(boot, [2.5, 97.5])]}


def main() -> int:
    OUT.mkdir(parents=True, exist_ok=True)
    logs, pos = research.pull()
    frame = research.build(logs, pos)
    frame["game_id"], frame["player_id"] = frame.game_id.astype("int64"), frame.player_id.astype("int64")
    f = deployment(frame)
    ok = f.toi_avg_10.notna() & f.shrunk_lambda_180.notna()
    s24, s25 = f[f.season.eq(2024) & ok], f[f.season.eq(2025) & ok]
    cut = pd.Timestamp(abl.HOLDOUT_START)
    a, b = s25[s25.game_date < cut].copy(), s25[s25.game_date >= cut].copy()
    live = f[f.season.eq(2026) & ok & (f.game_date >= pd.Timestamp(audit.LIVE_START)) & f.pp1.notna()].copy()
    for k, cols in SETS.items():
        a[k] = abl._fit(s24, cols).predict(a[cols].astype(float).to_numpy())
        b[k] = abl._fit(pd.concat([s24, a]), cols).predict(b[cols].astype(float).to_numpy())
        live[k] = abl._fit(pd.concat([s24, s25]), cols).predict(live[cols].astype(float).to_numpy())
    summary = {"coverage": {"train_2024_with_deployment": float(s24.pp1.notna().mean()),
                            "2025_with_deployment": float(s25.pp1.notna().mean()),
                            "2025_with_previous_game": float(s25.pp1_prev.notna().mean())}}
    pd.set_option("display.width", 250)
    games, names = audit.reference()
    hist_mk = audit.history_market(games, names)
    live_mk = audit.live_market()
    for name, t, mk in (("2025-26 Oct-Dec", a, hist_mk), ("2025-26 Jan-Apr", b, hist_mk), ("2026-27 live", live, live_mk)):
        t = t[t.pp1.notna()]   # same rows for every set: games with a shift chart
        tab = glp.scores(t, list(SETS), "A")
        tab.round(5).to_csv(OUT / f"all_rows_{name.replace(' ', '_')}.csv", index=False)
        m = t.merge(mk, on=KEYS)
        m = m[m.market_p_over.between(0.02, 0.98)].copy()
        m["y"] = (m.shots_on_goal >= 2).astype(float)
        vs = {"rows": int(len(m)), "market_ll": float(base.log_loss_rows(m.market_p_over.to_numpy(), m.y.to_numpy()).mean())}
        for k in SETS:
            m[f"p_{k}"] = poisson.sf(1, m[k].clip(0.02))
            vs[k] = {"ll": float(base.log_loss_rows(m[f"p_{k}"].to_numpy(), m.y.to_numpy()).mean()), **realization(m, f"p_{k}")}
            if k != "A":
                d = base.paired_bootstrap(base.log_loss_rows(m[f"p_{k}"].to_numpy(), m.y.to_numpy()),
                                          base.log_loss_rows(m.p_A.to_numpy(), m.y.to_numpy()), m.game_date.to_numpy())
                vs[k]["minus_A_x1000"] = [round(d["mean_diff"] * 1e3, 2), [round(c * 1e3, 2) for c in d["ci95"]]]
        summary[name] = {"all_rows": tab.round(5).to_dict("records"), "two_sided_1_5": vs}
        print(name); print(tab.round(4).to_string(index=False)); print(json.dumps(vs, indent=1))
    (OUT / "summary.json").write_text(json.dumps(summary, indent=1, default=str) + "\n")
    print(json.dumps(summary["coverage"], indent=1))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
