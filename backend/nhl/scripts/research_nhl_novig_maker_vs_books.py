#!/usr/bin/env python3
"""Book prices vs Novig's fair for paper-maker orders (NHL Backlog P2.65; pre-registered 2026-11-25, commit 7919e0f8).

Research only, read-only. Operator 2026-11-25: "is it advantageous to view book prices when making?"

For each paper order (L = live ledger 11-22..11-24; R = season replay, posted 3 h before start, margin
1 point) the book fair at posting is the latest odds observation at or before posting and no older
than 3.5 hours: median proportional no-vig of the books other than Novig quoting both sides of the same
player, market and line (alternates folded into the main market; pairs above HOLD_CAP dropped; 2+
books). Pinnacle alone is reported too. Gap = book fair minus Novig's fair at posting, our side, points.

    ./bin/python backend/nhl/scripts/research_nhl_novig_maker_vs_books.py
"""
from __future__ import annotations

import glob
import json
import re
import sys
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
from backend.nhl import two_sided_lines  # noqa: E402
from backend.nhl.scripts import research_nhl_novig_markouts as mk  # noqa: E402
from backend.nhl.scripts.research_nhl_qualified_plays_vs_market import dec, norm  # noqa: E402

OBS = ROOT / "artifacts/operational/nhl/odds_observations/season=2026"
OUT = ROOT / "artifacts/analysis/nhl/novig_maker_vs_books_2026-11-25"
MARKET = {"POINTS": "player_points", "SHOTS_ON_GOAL": "player_shots_on_goal", "SAVES": "player_total_saves"}
MAX_AGE = pd.Timedelta(hours=3.5)
BINS = [-np.inf, -0.02, -0.01, 0.01, 0.02, np.inf]
LABELS = ["<= -2", "-2..-1", "-1..+1", "+1..+2", ">= +2"]


def book_quotes() -> pd.DataFrame:
    """Two-sided no-vig P(Over) per observation, book, player, market, line (Novig excluded)."""
    parts = []
    for f in glob.glob(str(OBS / "slate_date=*/observation=*/normalized_odds.jsonl")):
        t = pd.read_json(f, lines=True)
        if "market" not in t:
            continue
        t["market"] = t.market.str.replace("_alternate", "", regex=False)
        t = t[t.market.isin(MARKET.values()) & t.outcome.isin(["Over", "Under"]) & t.bookmaker.ne("novig")]
        if t.empty:
            continue
        t["obs"] = pd.Timestamp(re.search(r"observation=(\d{8}T\d{6})", f).group(1), tz="UTC")
        parts.append(t[["obs", "bookmaker", "market", "description", "outcome", "point", "price", "commence_time"]])
    q = pd.concat(parts, ignore_index=True)
    q["who"] = q.description.map(norm)
    q["start"] = pd.to_datetime(q.commence_time, utc=True)
    w = q.pivot_table(index=["obs", "start", "bookmaker", "market", "who", "point"], columns="outcome",
                      values="price", aggfunc="last").dropna().reset_index()
    io, iu = 1 / dec(w.Over), 1 / dec(w.Under)
    w = w[(io + iu) <= two_sided_lines.HOLD_CAP]
    w["p_over"] = (1 / dec(w.Over)) / (1 / dec(w.Over) + 1 / dec(w.Under))
    return w


def attach(rows: list[dict], q: pd.DataFrame) -> pd.DataFrame:
    """Book fair (median of other books) and Pinnacle fair at posting, for each order."""
    o = pd.DataFrame(rows)
    o["who"] = o.description.map(lambda d: norm(" ".join(str(d).split()[:-2])))
    o["market"] = o.market_type.map(MARKET)
    o["start"] = pd.to_datetime(o.starts_ts, unit="ms", utc=True)
    o["posted"] = pd.to_datetime(o.posted_ms, unit="ms", utc=True)
    keys = o[["market_id", "who", "market", "strike", "start", "posted"]].drop_duplicates("market_id")
    groups = dict(tuple(q.groupby(["who", "market", "point"])))
    out = []
    for k in keys.itertuples(index=False):
        x = groups.get((k.who, k.market, float(k.strike)))
        rec = {"market_id": k.market_id, "book_over": np.nan, "n_books": 0, "pin_over": np.nan, "book_age_min": np.nan}
        if x is not None:
            x = x[(abs(x.start - k.start) <= pd.Timedelta(hours=2)) & (x.obs <= k.posted) & (x.obs >= k.posted - MAX_AGE)]
            if len(x):
                x = x[x.obs.eq(x.obs.max())]
                rec["book_age_min"] = (k.posted - x.obs.max()).total_seconds() / 60
                if x.bookmaker.nunique() >= 2:
                    rec["book_over"], rec["n_books"] = x.p_over.median(), x.bookmaker.nunique()
                pin = x[x.bookmaker.eq("pinnacle")]
                if len(pin):
                    rec["pin_over"] = pin.p_over.iloc[-1]
        out.append(rec)
    o = o.merge(pd.DataFrame(out), on="market_id", how="left")
    side_over = o.side.eq("Over")
    o["book_side"] = np.where(side_over, o.book_over, 1 - o.book_over)
    o["pin_side"] = np.where(side_over, o.pin_over, 1 - o.pin_over)
    o["gap"] = o.book_side - o.fair_post
    o["gap_bin"] = pd.cut(o.gap, BINS, labels=LABELS)
    o["pin_gap_bin"] = pd.cut(o.pin_side - o.fair_post, BINS, labels=LABELS)
    o["lane"] = np.where(o.market_type.eq("SAVES"), "SAVES", o.market_type + " " + o.strike.astype(str))
    o["traded"] = o.lane.isin(["SHOTS_ON_GOAL 1.5", "POINTS 0.5"])
    return o


def bin_table(o: pd.DataFrame, ev: pd.DataFrame, keys: list[str]) -> pd.DataFrame:
    o = o[o.gap_bin.notna() if "gap_bin" in keys else o.pin_gap_bin.notna()]
    filled = ev.groupby(["market_id", "outcome_id"]).amount.sum()
    o = o.assign(filled=o.set_index(["market_id", "outcome_id"]).index.map(filled).fillna(0).to_numpy())
    e = ev.drop(columns=[c for c in keys if c in ev]).merge(o[["market_id", "outcome_id"] + keys], on=["market_id", "outcome_id"])
    rows = []
    for k, x in o.groupby(keys, observed=True):
        k = k if isinstance(k, tuple) else (k,)
        y = e[np.logical_and.reduce([e[c].eq(v) for c, v in zip(keys, k)])] if len(e) else e
        r = dict(zip(keys, k))
        r.update(orders=len(x), markets=x.market_id.nunique(), fill_rate_pct=100 * (x.filled > 0).mean(), fills=len(y))
        for col in ("markout_close_c", "realized_c"):
            r[col], r[col[:-2] + "_se"] = mk.wmean_se(y, col) if len(y) else (np.nan, np.nan)
        rows.append(r)
    return pd.DataFrame(rows).round(3)


def logloss(o: pd.DataFrame) -> pd.DataFrame:
    """Per market: Over outcome vs Novig fair, book fair and their average (x1000; paired SEs vs Novig)."""
    m = o[o.side.eq("Over") & o.book_over.notna() & o.value.isin([0, 1])].drop_duplicates("market_id")
    y = m.value.to_numpy()
    def ll(p):
        p = np.clip(np.asarray(p, float), 1e-4, 1 - 1e-4)
        return -(y * np.log(p) + (1 - y) * np.log(1 - p))
    nov, bk = ll(m.fair_post), ll(m.book_over)
    avg = ll((m.fair_post.to_numpy() + m.book_over.to_numpy()) / 2)
    rows = []
    for name, x in (("novig", nov), ("books", bk), ("average", avg)):
        d = x - nov
        rows.append({"fair": name, "markets": len(m), "log_loss_x1000": 1000 * x.mean(),
                     "minus_novig_x1000": 1000 * d.mean(), "se_x1000": 1000 * d.std(ddof=1) / np.sqrt(len(d)) if len(d) > 1 else np.nan})
    pm = m[m.pin_over.notna()]
    if len(pm) > 1:
        y2 = pm.value.to_numpy()
        l = lambda p: -(y2 * np.log(np.clip(p, 1e-4, 1 - 1e-4)) + (1 - y2) * np.log(1 - np.clip(p, 1e-4, 1 - 1e-4)))
        d = l(pm.pin_over.to_numpy()) - l(pm.fair_post.to_numpy())
        rows.append({"fair": "pinnacle (its markets)", "markets": len(pm), "log_loss_x1000": 1000 * l(pm.pin_over.to_numpy()).mean(),
                     "minus_novig_x1000": 1000 * d.mean(), "se_x1000": 1000 * d.std(ddof=1) / np.sqrt(len(d))})
    return pd.DataFrame(rows).round(2)


def main() -> int:
    OUT.mkdir(parents=True, exist_ok=True)
    q = book_quotes()
    s = mk.samples()
    pd.set_option("display.width", 250)
    summary = {}
    for name, (_, rows, ev) in (("L_ledger_2026-11-22_11-24", s["L"]), ("R_replay_3h_m1", s["R"])):
        o = attach(rows, q)
        o = o[o.value.notna()]
        o.to_csv(OUT / f"orders_{name}.csv.gz", index=False)
        tabs = {"gap": bin_table(o, ev, ["gap_bin"]),
                "traded_gap": bin_table(o[o.traded], ev, ["lane", "side", "gap_bin"]),
                "pinnacle_gap": bin_table(o, ev, ["pin_gap_bin"]),
                "log_loss": logloss(o)}
        for k, v in tabs.items():
            v.to_csv(OUT / f"{name}__{k}.csv", index=False)
        summary[name] = {"orders": int(len(o)), "with_book_fair": int(o.book_over.notna().sum()),
                         "with_pinnacle": int(o.pin_over.notna().sum()),
                         "median_book_age_min": float(o.book_age_min.median()) if o.book_age_min.notna().any() else None,
                         "gap_abs_median_pts": float(100 * o.gap.abs().median()) if o.gap.notna().any() else None}
        print("=====", name, json.dumps(summary[name]))
        for k, v in tabs.items():
            print("--", k); print(v.to_string(index=False))
    (OUT / "summary.json").write_text(json.dumps(summary, indent=1) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
