#!/usr/bin/env python3
"""SOG: does the shooter's shot quality help V2? (NHL Backlog P2.44, 2026-11-24)

Research only, read-only (operator: "Run the shooter shot-quality test next"; candidate structure
item 5, "attempts and the player's on-target rate"). V2 reads shots on goal and all attempts per 60
but nothing about where the attempts come from or how often they hit the net.

Source: MoneyPuck shots, regular season 2023-24..2026-27 (`artifacts/raw/nhl/moneypuck/2026-11-24/
unzipped/`; research use, non-commercial terms). Unblocked attempts only (MoneyPuck excludes
blocked shots). NHL game id = season x 1,000,000 + MoneyPuck game_id. Per player, strict prior over
his last 20 games (games without an attempt count as zero):

  on_net        shots on goal / unblocked attempts, shrunk to the position's prior-season rate (40 attempts)
  x_on_net      MoneyPuck's expected on-net probability of his attempts (location, type, angle)
  on_net_vs_x   on_net - x_on_net (accuracy beyond shot location)
  fen60         unblocked attempts per 60
  avg_distance  mean shot distance (feet)
  rebound_share, rush_share

  A V2 recipe   ACC  A + on_net, x_on_net, on_net_vs_x   VOL  A + fen60, avg_distance   QUAL  A + all seven

Windows, markets and measures as in `research_nhl_sog_deployment_input.py`.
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
from backend.nhl.scripts import research_nhl_sog_deployment_input as dep  # noqa: E402
from backend.nhl.scripts import research_nhl_sog_game_lines_ppunit as glp  # noqa: E402
from backend.nhl.scripts import research_nhl_sog_hgb_count_model as research  # noqa: E402
from backend.nhl.scripts import research_nhl_sog_situation_ablation as abl  # noqa: E402
from backend.nhl.sog_hgb_features import FEATURES  # noqa: E402

SHOTS = ROOT / "artifacts/raw/nhl/moneypuck/2026-11-24/unzipped"
OUT = ROOT / "artifacts/analysis/nhl/sog_shot_quality_2026-11-24"
KEYS = audit.KEYS
ACC = ["on_net", "x_on_net", "on_net_vs_x"]
VOL = ["fen60", "avg_distance"]
QUAL = ACC + VOL + ["rebound_share", "rush_share"]
SETS = {"A": FEATURES, "ACC": FEATURES + ACC, "VOL": FEATURES + VOL, "QUAL": FEATURES + QUAL}
WINDOW, PRIOR_ATTEMPTS = 20, 40


def shots() -> pd.DataFrame:
    """Per player-game sums of unblocked attempts (regular season)."""
    paths = [SHOTS / "shots_2023.csv", SHOTS / "shots_2024.csv", SHOTS / "shots_2025/shots_2025.csv", SHOTS / "shots_2026/shots_2026.csv"]
    cols = ["season", "game_id", "shooterPlayerId", "isPlayoffGame", "shotWasOnGoal", "xShotWasOnGoal", "shotDistance",
            "shotRebound", "shotRush"]
    s = pd.concat([pd.read_csv(p, usecols=cols) for p in paths], ignore_index=True)
    s = s[s.isPlayoffGame.eq(0) & s.shooterPlayerId.notna()]
    s["game_id"] = (s.season * 1_000_000 + s.game_id).astype("int64")
    s["player_id"] = s.shooterPlayerId.astype("int64")
    g = s.groupby(KEYS).agg(fen=("shotWasOnGoal", "size"), on=("shotWasOnGoal", "sum"), xon=("xShotWasOnGoal", "sum"),
                            dist=("shotDistance", "sum"), reb=("shotRebound", "sum"), rush=("shotRush", "sum"))
    return g.reset_index()


def add_quality(frame: pd.DataFrame) -> pd.DataFrame:
    f = frame.merge(shots(), on=KEYS, how="left")
    for c in ("fen", "on", "xon", "dist", "reb", "rush"):
        f[c] = f[c].fillna(0.0)
    f = f.sort_values(["player_id", "game_date", "game_id"]).reset_index(drop=True)
    g = f.groupby("player_id", sort=False)
    roll = {c: g[c].transform(lambda x: x.shift(1).rolling(WINDOW, min_periods=1).sum()) for c in ("fen", "on", "xon", "dist", "reb", "rush", "toi_minutes")}
    # position's on-net rate in the previous season (strict prior)
    lg = f.groupby(["season", "is_defense"]).agg(on=("on", "sum"), fen=("fen", "sum")).reset_index()
    lg["lg_on"] = lg.on / lg.fen
    lg["season"] += 1
    f = f.merge(lg[["season", "is_defense", "lg_on"]], on=["season", "is_defense"], how="left")
    att = roll["fen"]
    f["on_net"] = (roll["on"] + f.lg_on * PRIOR_ATTEMPTS) / (att + PRIOR_ATTEMPTS)
    f["x_on_net"] = (roll["xon"] / att).where(att > 0)
    f["on_net_vs_x"] = f.on_net - f.x_on_net
    f["fen60"] = (att / roll["toi_minutes"] * 60).where(roll["toi_minutes"] > 0)
    f["avg_distance"] = (roll["dist"] / att).where(att > 0)
    f["rebound_share"] = (roll["reb"] / att).where(att > 0)
    f["rush_share"] = (roll["rush"] / att).where(att > 0)
    return f


def main() -> int:
    OUT.mkdir(parents=True, exist_ok=True)
    logs, pos = research.pull()
    frame = research.build(logs, pos)
    frame["game_id"], frame["player_id"] = frame.game_id.astype("int64"), frame.player_id.astype("int64")
    f = add_quality(frame)
    ok = f.toi_avg_10.notna() & f.shrunk_lambda_180.notna()
    s24, s25 = f[f.season.eq(2024) & ok], f[f.season.eq(2025) & ok]
    cut = pd.Timestamp(abl.HOLDOUT_START)
    a, b = s25[s25.game_date < cut].copy(), s25[s25.game_date >= cut].copy()
    live = f[f.season.eq(2026) & ok & (f.game_date >= pd.Timestamp(audit.LIVE_START))].copy()
    for k, cols in SETS.items():
        a[k] = abl._fit(s24, cols).predict(a[cols].astype(float).to_numpy())
        b[k] = abl._fit(pd.concat([s24, a]), cols).predict(b[cols].astype(float).to_numpy())
        live[k] = abl._fit(pd.concat([s24, s25]), cols).predict(live[cols].astype(float).to_numpy())
    # check the join: MoneyPuck on-goal shots vs the official SOG in the skater logs
    chk = f[f.season.between(2024, 2026)]
    summary = {"sog_match_share": float((chk.on == chk.shots_on_goal).mean()),
               "coverage": {c: float(s25[c].notna().mean()) for c in QUAL},
               "spread_2025": {c: [round(float(v), 3) for v in s25[c].quantile([0.1, 0.5, 0.9])] for c in QUAL}}
    games, names = audit.reference()
    hist_mk, live_mk = audit.history_market(games, names), audit.live_market()
    pd.set_option("display.width", 250)
    for name, t, mk in (("2025-26 Oct-Dec", a, hist_mk), ("2025-26 Jan-Apr", b, hist_mk), ("2026-27 live", live, live_mk)):
        tab = glp.scores(t, list(SETS), "A")
        tab.round(5).to_csv(OUT / f"all_rows_{name.replace(' ', '_')}.csv", index=False)
        m = t.merge(mk, on=KEYS)
        m = m[m.market_p_over.between(0.02, 0.98)].copy()
        m["y"] = (m.shots_on_goal >= 2).astype(float)
        vs = {"rows": int(len(m)), "market_ll": float(base.log_loss_rows(m.market_p_over.to_numpy(), m.y.to_numpy()).mean())}
        for k in SETS:
            m[f"p_{k}"] = poisson.sf(1, m[k].clip(0.02))
            vs[k] = {"ll": float(base.log_loss_rows(m[f"p_{k}"].to_numpy(), m.y.to_numpy()).mean()), **dep.realization(m, f"p_{k}")}
        summary[name] = {"all_rows": tab.round(5).to_dict("records"), "two_sided_1_5": vs}
        print(name); print(tab.round(4).to_string(index=False))
        print("  1.5 lines", vs["rows"], "market", round(vs["market_ll"], 4), {k: (round(vs[k]["ll"], 4), vs[k]["slope"]) for k in SETS})
    (OUT / "summary.json").write_text(json.dumps(summary, indent=1, default=str) + "\n")
    print(json.dumps({k: summary[k] for k in ("sog_match_share", "coverage", "spread_2025")}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
