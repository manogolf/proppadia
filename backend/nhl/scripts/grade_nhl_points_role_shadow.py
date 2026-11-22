#!/usr/bin/env python3
"""Grade the NHL Points line-role shadow against production and the market at Points 0.5 (operator 2026-11-21).

Governed production rows: the weekly evaluation's Points rows (latest pregame prediction per
player-game, outcome graded once). Each slate's governed rows are matched to the production
capture they came from (identical P(over 0.5)); the role shadow of that same capture is the
paired prediction. Market: the median same-book no-vig on two-sided 0.5 lines (weekly cache).
Points 0.5 only (the paper-traded Points line). Reports paired log loss and Brier (role -
production, x1000, slate-clustered bootstrap 5,000), both against the market, weekly splits,
and the Over/Under side W/L at positive edge vs the market no-vig.

    ./bin/python backend/nhl/scripts/grade_nhl_points_role_shadow.py [--start 2026-11-22] [--end YYYY-MM-DD]
"""
from __future__ import annotations

import argparse
import json
import sys
import tempfile
from datetime import date
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
from backend.nhl import points_role_shadow as rs  # noqa: E402
from backend.nhl import two_sided_lines  # noqa: E402
from backend.nhl.scripts import build_nhl_weekly_model_evaluation as W  # noqa: E402


def logloss(p, y):
    p = np.clip(np.asarray(p, float), 1e-12, 1 - 1e-12)
    return -(y * np.log(p) + (1 - y) * np.log(1 - p))


def boot(x: pd.DataFrame, col: str, rng) -> str:
    a = x.groupby("slate_date")[col].agg(["sum", "size"])
    if len(a) < 2:
        return f"{1000 * x[col].mean():.2f} [n/a]"
    sl = a.index.to_numpy()
    b = [(s := a.loc[rng.choice(sl, len(sl))])["sum"].sum() / s["size"].sum() for _ in range(5000)]
    return f"{1000 * x[col].mean():.2f} [{1000 * np.percentile(b, 2.5):.2f}, {1000 * np.percentile(b, 97.5):.2f}]"


def paired_rows(day: str, summary: dict) -> pd.DataFrame:
    rows = W._cached_rows("points", day, summary["summary_identity"])
    rows = rows[rows.line.eq(0.5)].copy()
    if rows.empty:
        return rows
    rows["y"] = (rows.grading_state.eq("WIN") == rows.selected_side.eq("OVER")).astype(int)
    caps = sorted((W.OPERATIONAL / "points_hgb_shadow" / f"season={day[:4] if day[5:7] >= '07' else int(day[:4]) - 1}"
                   / f"slate_date={day}").glob("run_id=*/phase=*/captured_at=*"))
    out = []
    for cap in reversed(caps):                      # newest first: the governed row is the latest pregame prediction
        role = rs.OUTPUT_ROOT / cap.relative_to(rs.CAPTURE_ROOT) / "predictions.csv"
        if not role.is_file():
            continue
        prod = pd.read_csv(cap / "predictions.csv")[["game_id", "player_id", "prob_over_0_5"]]
        m = rows.merge(prod, on=["game_id", "player_id"])
        m = m[np.isclose(m.p_over, m.prob_over_0_5, atol=1e-12)]
        if m.empty:
            continue
        r = pd.read_csv(role)[["game_id", "player_id", "prob_over_0_5"]].rename(columns={"prob_over_0_5": "p_role"})
        out.append(m.merge(r, on=["game_id", "player_id"]))
        rows = rows[~rows.set_index(["game_id", "player_id"]).index.isin(m.set_index(["game_id", "player_id"]).index)]
    return pd.concat(out, ignore_index=True) if out else pd.DataFrame()


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--start", default="2026-11-22")
    ap.add_argument("--end", default=date.today().isoformat())
    a = ap.parse_args()
    tempfile.tempdir = str(ROOT / "tmp")
    summaries = {d: s for d in W._days(a.start, a.end) if (s := W._summary(d))}
    loaded: list = []

    def candidates():
        if not loaded:
            loaded.append(two_sided_lines.candidate_export.load_candidates(W.OPERATIONAL)[0])
        return loaded[0]

    frames = []
    for day, summary in summaries.items():
        x = paired_rows(day, summary)
        if x.empty:
            continue
        x["mkt"] = W.market_p_over(x, W._cached_two_sided_keys(day, candidates).get("points")).to_numpy()
        frames.append(x)
    if not frames:
        print("NO_PAIRED_ROLE_SHADOW_ROWS")
        return 0
    x = pd.concat(frames, ignore_index=True)
    rng = np.random.default_rng(20261121)
    x["d_ll"] = logloss(x.p_role, x.y) - logloss(x.p_over, x.y)
    x["d_br"] = (x.p_role - x.y) ** 2 - (x.p_over - x.y) ** 2
    res = {"window": [a.start, a.end], "rows": int(len(x)), "slates": int(x.slate_date.nunique()),
           "model_identity_sha256": rs.load_model()[1]["model_identity_sha256"]}
    print(f"Points 0.5, role shadow vs production: {len(x)} player-games, {x.slate_date.nunique()} slates")
    print("  role - production log loss x1000", boot(x, "d_ll", rng), "| Brier", boot(x, "d_br", rng))
    tw = x.dropna(subset=["mkt"]).copy()
    if len(tw):
        tw["dp"] = logloss(tw.p_over, tw.y) - logloss(tw.mkt, tw.y)
        tw["dr"] = logloss(tw.p_role, tw.y) - logloss(tw.mkt, tw.y)
        print(f"  two-sided lines {len(tw)}: production - market {boot(tw, 'dp', rng)} | role - market {boot(tw, 'dr', rng)}")
        for name, col in (("production", "p_over"), ("role", "p_role")):
            for side, sign in (("OVER", 1), ("UNDER", -1)):
                pick = tw[sign * (tw[col] - tw.mkt) > 0]
                won = (pick.y == 1) if side == "OVER" else (pick.y == 0)
                print(f"    {name:10} {side:5} vs market, positive edge: {int(won.sum())}-{int((~won).sum())}")
        res["two_sided_lines"] = int(len(tw))
    x["week"] = pd.to_datetime(x.slate_date).dt.to_period("W-SAT").astype(str)
    wk = x.groupby("week")[["d_ll", "d_br"]].mean() * 1000
    print("  weeks (role - production x1000):", wk.round(2).to_dict("index"))
    out = rs.OUTPUT_ROOT / "grades" / f"window={a.start}_{a.end}"
    out.mkdir(parents=True, exist_ok=True)
    x.to_csv(out / "paired_rows.csv", index=False)
    (out / "summary.json").write_text(json.dumps({**res, "weeks": wk.round(3).to_dict("index")}, indent=1) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
