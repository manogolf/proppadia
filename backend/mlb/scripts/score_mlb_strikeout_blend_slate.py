#!/usr/bin/env python3
"""Score one MLB slate with the adopted strikeout blend (MLB 2027 off-season, 2026-11-21) -- REPLAY stage.

Research only, read-only (no database writes; writes one folder under
artifacts/analysis/mlb/strikeout_blend_slates/<date>/). Operator 2026-11-21: build the live scoring path
for the adopted strikeout candidate (wager filters first: none adopted beyond the regular-start rule).

This stage replays a completed date end to end from the same files the live path will use:
  market    the day's Odds API snapshots in backend/mlb/exports/odds_history/<date>/odds_*.json (the
            five daily captures); per event the latest snapshot before first pitch; per pitcher the
            main strikeout line (most books quoting both sides; hold <= 1.15; 2+ books), median
            no-vig P(Over); REGULAR START = a main pitcher-outs line from 2+ books;
  model     the saved candidate (`candidate_2022_2026_milb.joblib`) or, for the parity check, the
            walk-forward fit for that season (2022 to the season before);
  blend     logit p = logit market + w x (logit model - logit market); w from the blend spec
            (0.4752) or, with --model walkforward, that season's walk-forward weight;
  inputs    REPLAY ONLY: the research inputs for that date's starts (`starts.csv.gz` + minor-league
            inputs), built from completed games strictly before the date.
--check compares market, model and blend with the research rows for the same starts.

Not yet live (the next stage, before 2027): inputs for unplayed games (probable starters from StatsAPI
with `hydrate=probablePitcher`; projected or posted lineups; a daily Statcast refresh of the platform)
and the append-only prediction / outcome ledgers (the DH-forward pattern).

    ./bin/python backend/mlb/scripts/score_mlb_strikeout_blend_slate.py --date 2025-08-15 --model walkforward --check
"""
from __future__ import annotations

import argparse
import glob
import importlib.util
import json
import sys
from pathlib import Path

import joblib
import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))


def _load(name, rel):
    spec = importlib.util.spec_from_file_location(name, ROOT / "backend/mlb/scripts" / rel)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


wf = _load("wf", "research_mlb_strikeout_walk_forward.py")
milb = _load("milb", "research_mlb_strikeout_minor_league_priors.py")
k = wf.k
HIST = ROOT / "backend/mlb/exports/odds_history"
OUT = ROOT / "artifacts/analysis/mlb/strikeout_blend_slates"
CAND = k.OUT / "walk_forward"
WALK_FORWARD_W = {2025: 0.441, 2026: 0.4345}       # research_mlb_strikeout_blend_test.py fits (2024; 2024-25)


def slate_quotes(day: str, markets: set[str]) -> pd.DataFrame:
    """Per book, side and point: each event's latest snapshot before first pitch THAT CARRIES the markets.

    The folder also holds other captures under `odds_*.json` (full-game totals from 2026-08-06, Pinnacle
    main markets); taken without the market check, their later snapshots shadowed the player-prop
    snapshots and pitcher lines dropped from about 25 to 3-10 pitchers a day (found 2026-11-21)."""
    best = {}
    for f in glob.glob(str(HIST / day / "odds_*.json")):
        try:
            j = json.load(open(f))
        except Exception:
            continue
        events = j.get("events") if isinstance(j, dict) else j
        cap = j.get("captured_at_utc") if isinstance(j, dict) else None
        if not events:
            continue
        cap = pd.Timestamp(cap) if cap else pd.Timestamp("1970-01-01", tz="UTC")
        for e in events:
            if not isinstance(e, dict) or "commence_time" not in e or cap >= pd.Timestamp(e["commence_time"]):
                continue
            if not any(m.get("key") in markets for b in e.get("bookmakers", []) for m in b.get("markets", [])):
                continue
            if e.get("id") not in best or best[e["id"]][0] < cap:
                best[e["id"]] = (cap, e)
    rows = []
    for cap, e in best.values():
        for b in e.get("bookmakers", []):
            for m in b.get("markets", []):
                if m.get("key") not in markets:
                    continue
                if m.get("last_update") and pd.Timestamp(m["last_update"]) >= pd.Timestamp(e["commence_time"]):
                    continue
                for o in m.get("outcomes", []):
                    rows.append((e["commence_time"], b["key"], m["key"], o.get("description"), o.get("name"), o.get("point"), o.get("price")))
    return pd.DataFrame(rows, columns=["commence", "book", "market", "pitcher", "side", "point", "price"])


def main_lines(q: pd.DataFrame, market: str) -> pd.DataFrame:
    """Median no-vig P(Over) per pitcher and point (2+ books, hold <= 1.15); the main line = most books."""
    q = q[q.market.eq(market)].copy()
    if q.empty:
        return pd.DataFrame(columns=["game_date", "who", "point", "market_p_over", "books"])
    q["commence"] = pd.to_datetime(q.commence, utc=True)
    q["game_date"] = q.commence.dt.tz_convert("America/New_York").dt.normalize().dt.tz_localize(None)
    q["who"] = q.pitcher.map(k.norm)
    q["dec"] = np.where(q.price > 0, 1 + q.price / 100, 1 + 100 / -q.price)
    two = q.pivot_table(index=["game_date", "who", "point", "book"], columns="side", values="dec", aggfunc="last")
    two = two.dropna(subset=["Over", "Under"]).reset_index()
    io, iu = 1 / two.Over, 1 / two.Under
    two = two.assign(p_over=io / (io + iu))[(io + iu) <= k.HOLD_CAP]
    mk = two.groupby(["game_date", "who", "point"]).agg(market_p_over=("p_over", "median"), books=("book", "nunique")).reset_index()
    mk = mk[mk.books >= 2]
    mk = mk[mk.books.eq(mk.groupby(["game_date", "who"]).books.transform("max"))].drop_duplicates(["game_date", "who"])
    return mk


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--date", required=True)
    ap.add_argument("--model", choices=("candidate", "walkforward"), default="candidate")
    ap.add_argument("--check", action="store_true")
    a = ap.parse_args()
    day, season = a.date, int(a.date[:4])
    q = slate_quotes(day, {"pitcher_strikeouts", "pitcher_outs"})
    kl, ol = main_lines(q, "pitcher_strikeouts"), main_lines(q, "pitcher_outs")
    kl["regular"] = kl.who.isin(set(ol.who))
    names = k.name_map()
    kl["pitcher"] = kl.who.map(names)
    starts = pd.read_csv(k.OUT / "starts.csv.gz")
    starts["pitcher"] = starts.pitcher.astype("int64")
    starts, _ = milb.add_minor_league_inputs(starts)
    starts["game_date"] = pd.to_datetime(starts.game_date)
    feats = wf.FEATS + milb.MILB_FEATURES
    if a.model == "candidate":
        saved = joblib.load(CAND / "candidate_2022_2026_milb.joblib")
        parts_, feats = saved["parts"], saved["features"]
        w = json.load(open(CAND / "candidate_2022_2026_milb_blend.json"))["w"]
    else:
        tr = starts[starts.k_bf_shrunk.notna() & starts.season.between(2022, season - 1)]
        k.KW = dict(loss="poisson", **wf.SETTINGS[wf.CHOSEN], **wf.COMMON)
        k.RATE_KW = dict(loss="squared_error", **wf.SETTINGS[wf.CHOSEN], **wf.COMMON)
        parts_ = k._with_features(feats, k.fit_two_part, tr)
        w = WALK_FORWARD_W[season]
    today = starts[starts.game_date.eq(pd.Timestamp(day))]
    rows = kl.dropna(subset=["pitcher"]).astype({"pitcher": "int64"}).merge(today[["game_pk", "pitcher", "k"] + feats], on="pitcher", how="inner")
    rows["p_model"] = k._with_features(feats, k.two_part_p_over, rows, rows.point.to_numpy(float), parts_)[0]
    lg = lambda p: np.log(np.clip(p, 1e-4, 1 - 1e-4) / (1 - np.clip(p, 1e-4, 1 - 1e-4)))  # noqa: E731
    rows["p_blend"] = 1 / (1 + np.exp(-(lg(rows.market_p_over) + w * (lg(rows.p_model) - lg(rows.market_p_over)))))
    rows["lean_pts"] = 100 * (rows.p_blend - rows.market_p_over)
    rows["side"] = np.where(rows.lean_pts > 0, "Over", "Under")
    out = OUT / day
    out.mkdir(parents=True, exist_ok=True)
    keep = ["game_pk", "pitcher", "who", "point", "books", "regular", "market_p_over", "p_model", "p_blend", "lean_pts", "side", "k"]
    rows[keep].sort_values("lean_pts", key=abs, ascending=False).to_csv(out / f"slate__{a.model}.csv", index=False)
    summary = {"date": day, "model": a.model, "w": w, "strikeout_main_lines": int(len(kl)), "outs_main_lines": int(len(ol)),
               "scored": int(len(rows)), "regular": int(rows.regular.sum()), "unmatched_names": int(kl.pitcher.isna().sum())}
    if a.check:
        ref = pd.read_csv(k.OUT / "blend_test/rows.csv.gz", parse_dates=["game_date"])
        ref = ref[ref.game_date.eq(pd.Timestamp(day))]
        c = rows[rows.regular].merge(ref[["game_pk", "pitcher", "point", "market_p_over", "p_model", "p_shrink_reg"]],
                                     on=["game_pk", "pitcher"], suffixes=("", "_ref"))
        summary["check"] = {"research_rows": int(len(ref)), "matched": int(len(c)),
                            "same_point": float((c.point == c.point_ref).mean()) if len(c) else None,
                            "max_abs_diff_market": float((c.market_p_over - c.market_p_over_ref).abs().max()) if len(c) else None,
                            "max_abs_diff_model": float((c.p_model - c.p_model_ref).abs().max()) if len(c) else None,
                            "max_abs_diff_blend": float((c.p_blend - c.p_shrink_reg).abs().max()) if len(c) else None}
    (out / f"summary__{a.model}.json").write_text(json.dumps(summary, indent=1) + "\n")
    print(json.dumps(summary, indent=1))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
