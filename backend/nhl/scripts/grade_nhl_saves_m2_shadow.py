#!/usr/bin/env python3
"""Grade the NHL Saves M2 shadow against production V1 (route A evidence; operator 2026-11-21, "Shadow M2").

Governed outcomes: each slate's latest reconciliation ``graded_saves.csv`` (SETTLED, actual
starters). Each production row is paired with the M2 shadow package of the SAME run_id
(``artifacts/operational/nhl/saves_m2_shadow``); ``--recompute`` instead derives M2 from the
governed row's expected saves with the frozen parameters (for retrospective windows only).

Spines (pushes dropped):
  ladder     production's 18.5-30.5 lines (production probability as published)
  your_books every saves line BetOnline / Novig / Pinnacle quoted before the game (latest odds
             observation before commence_time; standard and alternate; V1 is extended to lines
             outside its ladder with its own negative binomial)
  all_books  the same for every book in the feed
Reports, per spine: paired M2 - V1 log loss and Brier x1000 with a slate-clustered bootstrap
(5,000), weekly (Sun-Sat), line bands, A4 line-and-side segments (n >= 200, V1's side), both
models against the median same-book no-vig on two-sided lines, and W/L at the best price at
your books (side with positive edge; all lines, then two-sided).

    ./bin/python backend/nhl/scripts/grade_nhl_saves_m2_shadow.py [--start 2026-11-22] [--end YYYY-MM-DD] [--recompute]
"""
from __future__ import annotations

import argparse
import datetime as dt
import glob
import json
import os
import re
import sys
import unicodedata
from pathlib import Path

import numpy as np
import pandas as pd
from scipy.stats import nbinom

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
from backend.nhl import saves_mixture_shadow as m2  # noqa: E402
from backend.nhl import saves_production  # noqa: E402

OPS = ROOT / "artifacts/operational/nhl"
MY_BOOKS = {"betonlineag", "novig", "pinnacle"}
V1_MODEL = "NHL_SAVES_SHOTS_X_SAVE_RATE_V1"


def slug(s) -> str:
    return re.sub(r"[^a-z0-9]+", "-", unicodedata.normalize("NFKD", str(s)).encode("ascii", "ignore").decode().lower()).strip("-")


def implied(a: float) -> float:
    return 100 / (a + 100) if a > 0 else -a / (-a + 100)


def governed(start: str, end: str) -> pd.DataFrame:
    frames = []
    for day_dir in sorted((OPS / "postgame_reconciliation").glob("20*")):
        day = day_dir.name
        if not start <= day <= end:
            continue
        files = sorted(day_dir.glob("*/graded_saves.csv"), key=os.path.getmtime)
        if files:
            frames.append(pd.read_csv(files[-1]).assign(slate=day))
    if not frames:
        raise SystemExit("NO_GOVERNED_SAVES_GRADES_IN_WINDOW")
    g = pd.concat(frames, ignore_index=True)
    g = g[g.grading_status.eq("SETTLED") & g.actual_start_flag.astype(str).eq("True") & g.official_saves.notna()
          & g.model.eq(V1_MODEL)].copy()
    return g


def v1_prob(expected, line, ratio):
    q = 1 / ratio
    return nbinom.sf(np.floor(np.asarray(line, float)).astype(int), np.asarray(expected, float) * q / (1 - q), q)


def shadow_rows(g: pd.DataFrame) -> tuple[pd.DataFrame, int, pd.DataFrame]:
    """Production goalie-games that have a shadow package of the same run_id, the count without, and the shadow rows."""
    goalies = g.drop_duplicates(["run_id", "game_id", "goalie_id"])[["slate", "run_id", "game_id", "goalie_id", "goalie_name",
                                                                     "expected_saves", "official_saves", "phase"]]
    frames, missing = [], 0
    for (slate, phase, run_id), _ in goalies.groupby(["slate", "phase", "run_id"]):
        path = m2.OUTPUT_ROOT / f"season={slate[:4]}" / f"slate_date={slate}" / f"phase={phase}" / f"run_id={run_id}" / "shadow_predictions.csv"
        if path.is_file():
            frames.append(pd.read_csv(path))
        else:
            missing += 1
    s = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame(columns=["run_id", "game_id", "goalie_id", "line", "prob_over"])
    return goalies.merge(s[["run_id", "game_id", "goalie_id"]].drop_duplicates(), on=["run_id", "game_id", "goalie_id"]), missing, s


def quotes(start: str, end: str) -> pd.DataFrame:
    rows = []
    for d in sorted(glob.glob(str(OPS / "odds_observations/season=*/slate_date=*"))):
        day = d[-10:]
        if not start <= day <= end:
            continue
        for o in sorted(glob.glob(f"{d}/observation=*/normalized_odds.jsonl")):
            ots = dt.datetime.strptime(re.search(r"observation=(\d{8}T\d{6})", o).group(1), "%Y%m%dT%H%M%S").replace(tzinfo=dt.timezone.utc)
            for line in open(o):
                if "total_saves" not in line:
                    continue
                r = json.loads(line)
                if not r.get("description") or r.get("point") is None:
                    continue
                if ots >= dt.datetime.fromisoformat(r["commence_time"].replace("Z", "+00:00")):
                    continue
                rows.append((day, ots, r["bookmaker"], r["market"].endswith("_alternate"), slug(r["description"]),
                             float(r["point"]), r["outcome"].lower(), r["price"]))
    q = pd.DataFrame(rows, columns=["slate", "ots", "book", "alt", "SEL", "line", "side", "price"])
    if q.empty:
        return q
    q = q.sort_values("ots").drop_duplicates(["slate", "book", "alt", "SEL", "line", "side"], keep="last")
    q = q.sort_values("alt").drop_duplicates(["slate", "book", "SEL", "line", "side"], keep="first")
    q["ip"] = q.price.map(implied)
    return q


def logloss(p, y):
    p = np.clip(np.asarray(p, float), 1e-12, 1 - 1e-12)
    return -(y * np.log(p) + (1 - y) * np.log(1 - p))


def boot(x: pd.DataFrame, col: str, rng) -> list:
    a = x.groupby("slate")[col].agg(["sum", "size"])
    if len(a) < 2:
        return [None, None]
    sl = a.index.to_numpy()
    b = []
    for _ in range(5000):
        s = a.loc[rng.choice(sl, len(sl))]
        b.append(s["sum"].sum() / s["size"].sum())
    return [round(1000 * float(np.percentile(b, 2.5)), 2), round(1000 * float(np.percentile(b, 97.5)), 2)]


def evaluate(x: pd.DataFrame, rng, q: pd.DataFrame | None, books: set | None) -> dict:
    x = x[x.official_saves != x.line].copy()
    x["y"] = (x.official_saves > x.line).astype(int)
    for m in ("v1", "m2"):
        x[f"ll_{m}"] = logloss(x[f"p_{m}"], x.y)
        x[f"br_{m}"] = (x[f"p_{m}"] - x.y) ** 2
    x["d_ll"], x["d_br"] = x.ll_m2 - x.ll_v1, x.br_m2 - x.br_v1
    out = {"lines": int(len(x)), "starts": int(x[["slate", "goalie_id"]].drop_duplicates().shape[0]),
           "slates": int(x.slate.nunique()),
           "log_loss_m2_minus_v1_x1000": round(1000 * float(x.d_ll.mean()), 2), "log_loss_ci": boot(x, "d_ll", rng),
           "brier_m2_minus_v1_x1000": round(1000 * float(x.d_br.mean()), 2), "brier_ci": boot(x, "d_br", rng),
           "over_hit": round(float(x.y.mean()), 4), "p_over_v1": round(float(x.p_v1.mean()), 4), "p_over_m2": round(float(x.p_m2.mean()), 4)}
    x["week"] = pd.to_datetime(x.slate).dt.to_period("W-SAT").astype(str)
    wk = x.groupby("week").agg(n=("y", "size"), ll=("d_ll", "mean"), br=("d_br", "mean"))
    out["weeks"] = {w: {"n": int(r.n), "log_loss_x1000": round(1000 * r.ll, 2), "brier_x1000": round(1000 * r.br, 2)} for w, r in wk.iterrows()}
    out["weeks_better_on_both"] = int(((wk.ll < 0) & (wk.br < 0)).sum())
    x["band"] = pd.cut(x.line, [0, 18.5, 21.5, 24.5, 27.5, 30.5, 33.5, 99],
                       labels=["<=18.5", "19.5-21.5", "22.5-24.5", "25.5-27.5", "28.5-30.5", "31.5-33.5", "34.5+"])
    out["bands"] = {str(b): {"n": int(len(s)), "over_hit": round(float(s.y.mean()), 4), "p_v1": round(float(s.p_v1.mean()), 4),
                             "p_m2": round(float(s.p_m2.mean()), 4), "brier_x1000": round(1000 * float(s.d_br.mean()), 2)}
                    for b, s in x.groupby("band", observed=True)}
    x["side_v1"] = np.where(x.p_v1 >= 0.5, "OVER", "UNDER")
    seg = x.groupby(["line", "side_v1"]).agg(n=("y", "size"), d=("d_br", "mean"))
    seg = seg[seg.n >= 200]
    out["a4_segments_over_2_brier_points"] = [f"{ln} {sd} {1000*r.d:.2f} (n {int(r.n)})" for (ln, sd), r in seg.iterrows() if 1000 * r.d > 2]
    out["a4_worst"] = [f"{ln} {sd} {1000*r.d:.2f}" for (ln, sd), r in seg.sort_values("d", ascending=False).head(3).iterrows()]
    if q is not None and not q.empty:
        b = q[q.book.isin(books)]
        w = b.pivot_table(index=["slate", "book", "SEL", "line"], columns="side", values="ip", aggfunc="first").reset_index()
        if {"over", "under"} <= set(w.columns):
            w["nv"] = w.over / (w.over + w.under)
            mk = w.dropna(subset=["nv"]).groupby(["slate", "SEL", "line"]).nv.median().rename("mkt").reset_index()
            t = x.merge(mk, on=["slate", "SEL", "line"])
            if len(t):
                t["dv1"], t["dm2"] = t.ll_v1 - logloss(t.mkt, t.y), t.ll_m2 - logloss(t.mkt, t.y)
                out["vs_market_two_sided"] = {"lines": int(len(t)), "v1_minus_market_x1000": round(1000 * float(t.dv1.mean()), 2),
                                              "v1_ci": boot(t, "dv1", rng), "m2_minus_market_x1000": round(1000 * float(t.dm2.mean()), 2),
                                              "m2_ci": boot(t, "dm2", rng), "over_hit": round(float(t.y.mean()), 4),
                                              "market_p_over": round(float(t.mkt.mean()), 4)}
        best = q[q.book.isin(MY_BOOKS)].sort_values("ip").groupby(["slate", "SEL", "line", "side"]).first().reset_index()
        two = set(map(tuple, q[q.book.isin(MY_BOOKS)].groupby(["slate", "book", "SEL", "line"]).side.nunique()
                      .reset_index().query("side == 2")[["slate", "SEL", "line"]].to_numpy()))
        wl = {}
        for m in ("v1", "m2"):
            picks = []
            for side, sign in (("over", 1), ("under", -1)):
                s = x.merge(best[best.side.eq(side)][["slate", "SEL", "line", "ip", "price"]], on=["slate", "SEL", "line"])
                p = s[f"p_{m}"] if side == "over" else 1 - s[f"p_{m}"]
                s = s[p > s.ip].assign(side=side, won=(s.y == 1) if side == "over" else (s.y == 0))
                picks.append(s)
            pk = pd.concat(picks)
            pk["two"] = [tuple(k) in two for k in pk[["slate", "SEL", "line"]].to_numpy()]
            pk["profit"] = np.where(pk.won, 10 * np.where(pk.price > 0, pk.price / 100, 100 / pk.price.abs()), -10)
            for lvl, s in (("all", pk), ("two_sided", pk[pk.two])):
                wl[f"{m}_{lvl}"] = {"won": int(s.won.sum()), "lost": int((~s.won).sum()),
                                    "break_even": round(float(s.ip.mean()), 4) if len(s) else None,
                                    "profit_at_10": round(float(s.profit.sum()), 2)}
        out["wl_best_price_your_books"] = wl
    return out


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--start", default="2026-11-22")
    ap.add_argument("--end", default=dt.date.today().isoformat())
    ap.add_argument("--recompute", action="store_true", help="derive M2 from governed expected saves (retrospective only)")
    a = ap.parse_args()
    params = m2.load_params()
    v1_ratio = saves_production.load_refit()[0]["variance_ratio"]
    g = governed(a.start, a.end)
    rng = np.random.default_rng(20261121)
    res = {"model": m2.MODEL_ID, "model_identity_sha256": params["model_identity_sha256"], "window": [a.start, a.end],
           "source": "RECOMPUTED_FROM_GOVERNED_EXPECTED_SAVES" if a.recompute else "SHADOW_PACKAGES_SAME_RUN_ID"}
    if a.recompute:
        goalies, missing, shadow = g.drop_duplicates(["run_id", "game_id", "goalie_id"]), 0, None
    else:
        goalies, missing, shadow = shadow_rows(g)
    res["production_runs_without_shadow"] = missing
    goalies = goalies.drop_duplicates(["run_id", "game_id", "goalie_id"])[["slate", "run_id", "game_id", "goalie_id", "goalie_name",
                                                                          "expected_saves", "official_saves"]]
    goalies["SEL"] = goalies.goalie_name.map(slug)

    def m2_prob(frame):
        if shadow is None:
            return m2.prob_over(params, frame.expected_saves, frame.line)
        s = frame.merge(shadow[["run_id", "game_id", "goalie_id", "line", "prob_over"]], on=["run_id", "game_id", "goalie_id", "line"], how="left")
        if s.prob_over.isna().any():
            raise RuntimeError("SAVES_M2_SHADOW_LINE_MISSING")
        return s.prob_over.to_numpy()

    ladder = g.merge(goalies[["run_id", "game_id", "goalie_id", "SEL"]], on=["run_id", "game_id", "goalie_id"])
    ladder = ladder.rename(columns={"raw_prob_over": "p_v1"})
    ladder["p_m2"] = m2_prob(ladder)
    res["ladder"] = evaluate(ladder, rng, None, None)
    q = quotes(a.start, a.end)
    for name, books in (("your_books", MY_BOOKS), ("all_books", set(q.book) if not q.empty else set())):
        lines = q[q.book.isin(books)][["slate", "SEL", "line"]].drop_duplicates() if not q.empty else pd.DataFrame(columns=["slate", "SEL", "line"])
        x = lines.merge(goalies, on=["slate", "SEL"])
        x = x[x.line.between(min(m2.SHADOW_LINES), max(m2.SHADOW_LINES))]
        if x.empty:
            res[name] = {"lines": 0}
            continue
        x["p_v1"] = v1_prob(x.expected_saves, x.line, v1_ratio)
        x["p_m2"] = m2_prob(x)
        res[name] = evaluate(x, rng, q, books)
    dest = m2.OUTPUT_ROOT / "grades" / f"window={a.start}_{a.end}{'_recomputed' if a.recompute else ''}"
    dest.mkdir(parents=True, exist_ok=True)
    (dest / "summary.json").write_text(json.dumps(res, indent=1, default=str) + "\n")
    for k in ("ladder", "your_books", "all_books"):
        r = res[k]
        if r.get("lines"):
            print(f"{k:10} lines {r['lines']:5d} starts {r['starts']:4d} | M2-V1 log loss {r['log_loss_m2_minus_v1_x1000']} {r['log_loss_ci']} "
                  f"Brier {r['brier_m2_minus_v1_x1000']} {r['brier_ci']} | weeks better {r['weeks_better_on_both']}/{len(r['weeks'])} | "
                  f"A4 over limit {r['a4_segments_over_2_brier_points']}")
            if "vs_market_two_sided" in r:
                v = r["vs_market_two_sided"]
                print(f"{'':10} vs market ({v['lines']}): V1 {v['v1_minus_market_x1000']} {v['v1_ci']}  M2 {v['m2_minus_market_x1000']} {v['m2_ci']}")
            if "wl_best_price_your_books" in r:
                print(f"{'':10} W/L at your books: " + "; ".join(f"{k2} {v2['won']}-{v2['lost']} be {v2['break_even']} ${v2['profit_at_10']}"
                                                            for k2, v2 in r["wl_best_price_your_books"].items()))
    print(f"production runs without a shadow package: {missing}; summary: {dest.relative_to(ROOT)}/summary.json")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
