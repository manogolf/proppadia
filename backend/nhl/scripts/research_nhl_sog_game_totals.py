#!/usr/bin/env python3
"""SOG: do the morning game total and win probability help V2? (NHL Backlog P2.44, 2026-11-24)

Research only, read-only (operator: "Yes, test totals"; SOG candidate structure item 4, game script:
trailing teams shoot more, high-total games have more shots). For Points the same inputs were the
largest gain tested (P2.55, 2026-11-16). Game inputs are reused from
`research_nhl_points_game_totals.game_inputs`: Odds API 14:00 UTC snapshots 2023-24..2025-26
(`artifacts/analysis/nhl/game_lines_history_2026-11-16/`) and the 2026-27 morning observation,
median no-vig across books: game_total (line plus Over lean), team_win_p, team_implied_goals.

  A V2 recipe   TOT  A + the three   CARD  A + starting card   CARD_TOT  A + card + the three

Windows, markets and measures as in `research_nhl_sog_deployment_input.py`.
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

import pandas as pd
from scipy.stats import poisson

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
from backend.nhl.scripts import research_nhl_points_game_totals as gt  # noqa: E402
from backend.nhl.scripts import research_nhl_points_hgb_month_end_refit as base  # noqa: E402
from backend.nhl.scripts import research_nhl_sog_departure_audit as audit  # noqa: E402
from backend.nhl.scripts import research_nhl_sog_deployment_input as dep  # noqa: E402
from backend.nhl.scripts import research_nhl_sog_game_lines_ppunit as glp  # noqa: E402
from backend.nhl.scripts import research_nhl_sog_hgb_count_model as research  # noqa: E402
from backend.nhl.scripts import research_nhl_sog_situation_ablation as abl  # noqa: E402
from backend.nhl.sog_hgb_features import FEATURES  # noqa: E402

OUT = ROOT / "artifacts/analysis/nhl/sog_game_totals_2026-11-24"
KEYS = audit.KEYS
TOT = gt.TOT
CARD = ["pp1_start", "unit_no_start", "mate_sog60_start"]
SETS = {"A": FEATURES, "TOT": FEATURES + TOT, "CARD": FEATURES + CARD, "CARD_TOT": FEATURES + CARD + TOT}


def main() -> int:
    OUT.mkdir(parents=True, exist_ok=True)
    logs, pos = research.pull()
    frame = research.build(logs, pos)
    for c in ("game_id", "player_id", "team_id_bound"):
        frame[c] = frame[c].astype("int64")
    gi, cov = gt.game_inputs()
    gi = gi.astype({"game_id": "int64", "team_id": "int64"}).rename(columns={"team_id": "team_id_bound"})
    f = dep.deployment(frame).merge(gi, on=["team_id_bound", "game_id"], how="left")
    ok = f.toi_avg_10.notna() & f.shrunk_lambda_180.notna()
    s24, s25 = f[f.season.eq(2024) & ok], f[f.season.eq(2025) & ok]
    cut = pd.Timestamp(abl.HOLDOUT_START)
    a, b = s25[s25.game_date < cut].copy(), s25[s25.game_date >= cut].copy()
    live = f[f.season.eq(2026) & ok & (f.game_date >= pd.Timestamp(audit.LIVE_START)) & f.pp1_start.notna()].copy()
    for k, cols in SETS.items():
        a[k] = abl._fit(s24, cols).predict(a[cols].astype(float).to_numpy())
        b[k] = abl._fit(pd.concat([s24, a]), cols).predict(b[cols].astype(float).to_numpy())
        live[k] = abl._fit(pd.concat([s24, s25]), cols).predict(live[cols].astype(float).to_numpy())
    summary = {"game_lines": cov, "coverage": {"2024": float(s24.game_total.notna().mean()), "2025": float(s25.game_total.notna().mean()),
                                               "live": float(live.game_total.notna().mean())}}
    games, names = audit.reference()
    hist_mk, live_mk = audit.history_market(games, names), audit.live_market()
    pd.set_option("display.width", 250)
    for name, t, mk in (("2025-26 Oct-Dec", a, hist_mk), ("2025-26 Jan-Apr", b, hist_mk), ("2026-27 live", live, live_mk)):
        t = t[t.pp1_start.notna()]
        tab = glp.scores(t, list(SETS), "A")
        tab.round(5).to_csv(OUT / f"all_rows_{name.replace(' ', '_')}.csv", index=False)
        add = glp.scores(t, ["CARD", "CARD_TOT"], "CARD").round(5).to_dict("records")
        m = t.merge(mk, on=KEYS)
        m = m[m.market_p_over.between(0.02, 0.98)].copy()
        m["y"] = (m.shots_on_goal >= 2).astype(float)
        vs = {"rows": int(len(m)), "market_ll": float(base.log_loss_rows(m.market_p_over.to_numpy(), m.y.to_numpy()).mean())}
        for k in SETS:
            m[f"p_{k}"] = poisson.sf(1, m[k].clip(0.02))
            vs[k] = {"ll": float(base.log_loss_rows(m[f"p_{k}"].to_numpy(), m.y.to_numpy()).mean()), **dep.realization(m, f"p_{k}")}
        summary[name] = {"all_rows": tab.round(5).to_dict("records"), "card_tot_vs_card": add, "two_sided_1_5": vs}
        print(name); print(tab.round(4).to_string(index=False))
        print("  CARD_TOT vs CARD", [(x["model"], x.get("poisson_diff_x1000") and round(x["poisson_diff_x1000"], 2), x.get("ci95_x1000")) for x in add])
        print("  1.5 lines", vs["rows"], "market", round(vs["market_ll"], 4), {k: (round(vs[k]["ll"], 4), vs[k]["slope"], vs[k]["ci95"]) for k in SETS})
    (OUT / "summary.json").write_text(json.dumps(summary, indent=1, default=str) + "\n")
    print(json.dumps({k: summary[k] for k in ("game_lines", "coverage")}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
