#!/usr/bin/env python3
"""SOG: does tonight's line's shot rate together help? (NHL Backlog P2.44, 2026-11-24)

Research only, read-only (operator: "Run the line shot-rates test next"). The deployment test found
linemates' individual SOG/60 adds little; this asks whether the trio (or pair) generates shots as a
unit, measured on the games it actually played together.

Tonight's unit = the starting lineup from shift charts (`build_nhl_starting_lineups_history.py`: the
player and his starting linemates), the information a pregame projection supplies. Its history =
MoneyPuck game-by-game 5v5 lines and pairings (`artifacts/raw/nhl/moneypuck/2026-11-24/unzipped/
lines_gbg_<season>/`; research use, non-commercial terms), lineId = the members' 7-digit NHL ids.
Strict prior (games before tonight, from 2023-24 on):

  line_sog60   the unit's 5v5 shots on goal per 60 together, shrunk to the league line or pair
               rate over 30 minutes
  line_min     5v5 minutes the unit has played together (familiarity; 0 = new combination)

  A           V2 recipe
  START_CARD  A + starting PP1, line number, linemates' SOG/60 (the deployment test's card)
  LINE        A + line_sog60, line_min
  CARD_LINE   START_CARD + line_sog60, line_min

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

LINES = ROOT / "artifacts/raw/nhl/moneypuck/2026-11-24/unzipped"
OUT = ROOT / "artifacts/analysis/nhl/sog_line_rates_2026-11-24"
KEYS = audit.KEYS
CARD = ["pp1_start", "unit_no_start", "mate_sog60_start"]
LINE = ["line_sog60", "line_min"]
SETS = {"A": FEATURES, "START_CARD": FEATURES + CARD, "LINE": FEATURES + LINE, "CARD_LINE": FEATURES + CARD + LINE}
PRIOR_MIN = 30


def unit_history() -> pd.DataFrame:
    """Per unit (frozenset of ids) and game date: 5v5 minutes and SOG together, cumulative before that date."""
    parts = []
    for y in (2023, 2024, 2025, 2026):
        t = pd.read_csv(LINES / f"lines_gbg_{y}" / f"{y}.csv", usecols=["lineId", "gameId", "gameDate", "position", "icetime", "shotsOnGoalFor"])
        parts.append(t)
    t = pd.concat(parts, ignore_index=True)
    t = t[t.gameId.astype(str).str[4:6].eq("02")]
    s = t.lineId.astype(str)
    t["unit"] = [frozenset(int(x[i:i + 7]) for i in range(0, len(x), 7)) for x in s]
    t["date"] = pd.to_datetime(t.gameDate.astype(str))
    g = t.groupby(["unit", "date", "position"], as_index=False).agg(sec=("icetime", "sum"), sog=("shotsOnGoalFor", "sum"))
    g = g.sort_values(["unit", "date"])
    g["cum_sec"] = g.groupby("unit").sec.cumsum() - g.sec          # strictly before this date
    g["cum_sog"] = g.groupby("unit").sog.cumsum() - g.sog
    return g


def add_line_rates(f: pd.DataFrame) -> pd.DataFrame:
    st = pd.read_pickle(dep.STARTING).astype({"game_id": "int64", "player_id": "int64"})
    st["unit"] = [frozenset([p, *m]) for p, m in zip(st.player_id, st.mates)]
    f = f.merge(st[KEYS + ["unit"]], on=KEYS, how="left")
    h = unit_history()
    # league 5v5 rate per 60 for lines and pairs (all seasons; a level only)
    lg = h.groupby("position").apply(lambda x: x.sog.sum() / x.sec.sum() * 3600).to_dict()
    last = h.groupby("unit")   # for each player-game: the unit's totals before tonight
    hist = {u: (d.date.to_numpy(), (d.cum_sec + d.sec).to_numpy(), (d.cum_sog + d.sog).to_numpy()) for u, d in last}
    sec, sog = [], []
    for u, day in zip(f.unit, f.game_date.to_numpy()):
        rec = hist.get(u) if isinstance(u, frozenset) else None
        if rec is None:
            sec.append(0.0); sog.append(0.0); continue
        i = np.searchsorted(rec[0], day, side="left") - 1          # last date strictly before tonight
        sec.append(float(rec[1][i]) if i >= 0 else 0.0); sog.append(float(rec[2][i]) if i >= 0 else 0.0)
    f["line_min"] = np.array(sec) / 60
    rate = np.where(f.is_defense.eq(1), lg.get("pairing"), lg.get("line"))
    f["line_sog60"] = (np.array(sog) + rate * PRIOR_MIN / 60) / (f.line_min + PRIOR_MIN) * 60
    f.loc[f.unit.isna(), ["line_min", "line_sog60"]] = np.nan
    return f.drop(columns="unit")


def main() -> int:
    OUT.mkdir(parents=True, exist_ok=True)
    logs, pos = research.pull()
    frame = research.build(logs, pos)
    frame["game_id"], frame["player_id"] = frame.game_id.astype("int64"), frame.player_id.astype("int64")
    f = add_line_rates(dep.deployment(frame))
    ok = f.toi_avg_10.notna() & f.shrunk_lambda_180.notna()
    s24, s25 = f[f.season.eq(2024) & ok], f[f.season.eq(2025) & ok]
    cut = pd.Timestamp(abl.HOLDOUT_START)
    a, b = s25[s25.game_date < cut].copy(), s25[s25.game_date >= cut].copy()
    live = f[f.season.eq(2026) & ok & (f.game_date >= pd.Timestamp(audit.LIVE_START)) & f.pp1_start.notna()].copy()
    for k, cols in SETS.items():
        a[k] = abl._fit(s24, cols).predict(a[cols].astype(float).to_numpy())
        b[k] = abl._fit(pd.concat([s24, a]), cols).predict(b[cols].astype(float).to_numpy())
        live[k] = abl._fit(pd.concat([s24, s25]), cols).predict(live[cols].astype(float).to_numpy())
    summary = {"coverage_2025": float(s25.line_sog60.notna().mean()),
               "new_unit_share_2025": float((s25.line_min == 0).mean()),
               "line_min_median_2025": float(s25.line_min.median()),
               "line_sog60_spread_2025": [round(float(v), 2) for v in s25.line_sog60.quantile([0.1, 0.5, 0.9])]}
    games, names = audit.reference()
    hist_mk, live_mk = audit.history_market(games, names), audit.live_market()
    pd.set_option("display.width", 250)
    for name, t, mk in (("2025-26 Oct-Dec", a, hist_mk), ("2025-26 Jan-Apr", b, hist_mk), ("2026-27 live", live, live_mk)):
        t = t[t.pp1_start.notna()]
        tab = glp.scores(t, list(SETS), "A")
        tab.round(5).to_csv(OUT / f"all_rows_{name.replace(' ', '_')}.csv", index=False)
        card_vs = glp.scores(t, ["START_CARD", "CARD_LINE"], "START_CARD").round(5).to_dict("records")
        m = t.merge(mk, on=KEYS)
        m = m[m.market_p_over.between(0.02, 0.98)].copy()
        m["y"] = (m.shots_on_goal >= 2).astype(float)
        vs = {"rows": int(len(m)), "market_ll": float(base.log_loss_rows(m.market_p_over.to_numpy(), m.y.to_numpy()).mean())}
        for k in SETS:
            m[f"p_{k}"] = poisson.sf(1, m[k].clip(0.02))
            vs[k] = {"ll": float(base.log_loss_rows(m[f"p_{k}"].to_numpy(), m.y.to_numpy()).mean()), **dep.realization(m, f"p_{k}")}
        summary[name] = {"all_rows": tab.round(5).to_dict("records"), "card_line_vs_card": card_vs, "two_sided_1_5": vs}
        print(name); print(tab.round(4).to_string(index=False))
        print("  CARD_LINE vs START_CARD", [(x["model"], x.get("poisson_diff_x1000") and round(x["poisson_diff_x1000"], 2), x.get("ci95_x1000")) for x in card_vs])
        print("  1.5 lines", vs["rows"], "market", round(vs["market_ll"], 4), {k: (round(vs[k]["ll"], 4), vs[k]["slope"]) for k in SETS})
    (OUT / "summary.json").write_text(json.dumps(summary, indent=1, default=str) + "\n")
    print(json.dumps({k: summary[k] for k in ("coverage_2025", "new_unit_share_2025", "line_min_median_2025", "line_sog60_spread_2025")}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
