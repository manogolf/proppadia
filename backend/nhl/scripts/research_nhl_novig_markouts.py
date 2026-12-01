#!/usr/bin/env python3
"""Markouts on Novig paper-maker fills: does the price move against us after we are filled? (NHL Backlog P2.65)

Research only, read-only. Pre-registered 2026-11-25 (backlog commit b0c51752) before this ran.

  Sample L  the live paper ledger's posted orders, 2026-11-22..11-24 (orders.csv + graded.csv)
  Sample R  the season replay: static, posted 3 h before start, margin 1 point (fair = last taker no-vig)

A fill event is one taker trade that fills one of our resting orders, under the shared rule in
``novig_paper_maker.fill`` (the taker paid strictly more than 1 - our price; queue order by time).
Novig fair for our side at time x = no-vig of each side's last taker price at or before x.

  markout_h   fair(fill + h) - fair(just before the fill), cents per contract, our side (negative = against us)
  spread      fair(just before the fill) - our price
  realized    settled value - our price

    ./bin/python backend/nhl/scripts/research_nhl_novig_markouts.py
"""
from __future__ import annotations

import json
import re
import sys
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
from backend.nhl.novig_paper_maker import fill, settled_value  # noqa: E402
from backend.nhl.scripts import research_nhl_novig_paper_maker as replay  # noqa: E402

NOVIG = ROOT / "artifacts/operational/nhl/novig"
LEDGER = NOVIG / "paper_maker/season=2026"
WATCH = ROOT / "artifacts/operational/nhl/input_watch"
OUT = ROOT / "artifacts/analysis/nhl/novig_markouts_2026-11-25"
HORIZONS = {"5m": 5 * 60_000, "30m": 30 * 60_000}
REPLAY_POST_HOURS, REPLAY_MARGIN, REPLAY_SIZE = 3.0, 0.01, 100.0
TO_START = [0, 30, 60, 120, 180, 360, 10**9]
TO_START_LABELS = ["<30m", "30-60m", "1-2h", "2-3h", "3-6h", "6h+"]


class Fair:
    """Novig no-vig P(side) from each side's last taker price, per market."""

    def __init__(self, t: pd.DataFrame, o: pd.DataFrame):
        t = t.merge(o[["outcome_id", "market_id", "side"]], on="outcome_id")
        self.by = {}
        for (m, side), g in t.groupby(["market_id", "side"]):
            self.by[(m, side)] = (g.ts.to_numpy(), g.price.to_numpy())
        self.all_ts = {m: np.sort(g.ts.to_numpy()) for m, g in t.groupby("market_id")}

    def _last(self, m, side, x, strict):
        ts, pr = self.by.get((m, side), (np.array([]), np.array([])))
        i = np.searchsorted(ts, x, side="left" if strict else "right") - 1
        return pr[i] if i >= 0 else np.nan

    def p(self, m, side, x, strict=False):
        over, under = self._last(m, "Over", x, strict), self._last(m, "Under", x, strict)
        p_over = over / (over + under)
        return p_over if side == "Over" else 1 - p_over

    def p_after(self, m, side, x_fill, until):
        """Fair from trades after the fill only (the filling print and same-ms prints excluded);
        a side with no later trade keeps its last price before the fill. Robustness check added
        2026-11-25 after the first run, not in the pre-registration."""
        last = {}
        for sd in ("Over", "Under"):
            ts, pr = self.by.get((m, sd), (np.array([]), np.array([])))
            j = np.searchsorted(ts, until, side="right") - 1
            if j >= 0 and ts[j] > x_fill:
                last[sd] = pr[j]
            else:
                last[sd] = self._last(m, sd, x_fill, strict=True)
        p_over = last["Over"] / (last["Over"] + last["Under"])
        return p_over if side == "Over" else 1 - p_over

    def traded_between(self, m, a, b):
        ts = self.all_ts.get(m, np.array([]))
        return bool(((ts > a) & (ts <= b)).any())


def fill_events(order_rows, hits_for, size_of, n_scale):
    """One row per taker trade that fills a resting order (same rule and order as ``fill``)."""
    ev = []
    for r in order_rows:
        hit = hits_for(r)
        if hit is None or hit.empty:
            continue
        left, size = size_of(r), size_of(r)
        for ts, q, n in zip(hit.ts.to_numpy(), hit.price.to_numpy(), hit.qty.to_numpy() * n_scale):
            if q > 1 - r["price"] + 1e-9:
                amt = min(left, n)
                left -= amt
                ev.append({**r, "fill_ts": int(ts), "amount": amt})
                if left <= 0:
                    break
        got = size - left
        want = fill(1 - r["price"], hit.price.to_numpy(), hit.qty.to_numpy() * n_scale, size)
        assert abs(got - want) < 1e-6, (r, got, want)
    return pd.DataFrame(ev)


def score(ev: pd.DataFrame, fair: Fair) -> pd.DataFrame:
    ev = ev.copy()
    before = [fair.p(m, s, x, strict=True) for m, s, x in zip(ev.market_id, ev.side, ev.fill_ts)]
    ev["fair_before"] = before
    ev["spread_c"] = 100 * (ev.fair_before - ev.price)
    for h, ms in HORIZONS.items():
        until = np.minimum(ev.fill_ts + ms, ev.starts_ts - 1)
        ev[f"markout_{h}_c"] = 100 * (np.array([fair.p(m, s, x) for m, s, x in zip(ev.market_id, ev.side, until)]) - ev.fair_before)
        ev[f"moved_{h}"] = [fair.traded_between(m, a, b) for m, a, b in zip(ev.market_id, ev.fill_ts, until)]
    close = [fair.p(m, s, x - 1) for m, s, x in zip(ev.market_id, ev.side, ev.starts_ts)]
    ev["markout_close_c"] = 100 * (np.array(close) - ev.fair_before)
    close_x = [fair.p_after(m, s, a, x - 1) for m, s, a, x in zip(ev.market_id, ev.side, ev.fill_ts, ev.starts_ts)]
    ev["markout_close_x_c"] = 100 * (np.array(close_x) - ev.fair_before)
    ev["moved_close"] = [fair.traded_between(m, a, b - 1) for m, a, b in zip(ev.market_id, ev.fill_ts, ev.starts_ts)]
    ev["realized_c"] = 100 * (ev.value - ev.price)
    ev["to_start"] = pd.cut((ev.starts_ts - ev.fill_ts) / 60_000, TO_START, labels=TO_START_LABELS, right=False)
    ev["lane"] = np.where(ev.market_type.eq("SAVES"), "SAVES", ev.market_type + " " + ev.strike.astype(str))
    ev["traded"] = ev.lane.isin(["SHOTS_ON_GOAL 1.5", "POINTS 0.5"])
    return ev[ev.fair_before.notna()]


def wmean_se(g: pd.DataFrame, col: str):
    """Contract-weighted mean and market-clustered SE."""
    g = g[g[col].notna()]
    w = g.amount
    if w.sum() == 0:
        return np.nan, np.nan
    mu = (w * g[col]).sum() / w.sum()
    c = (w * (g[col] - mu)).groupby(g.market_id).sum()
    return mu, np.sqrt((c ** 2).sum()) / w.sum() if len(c) > 1 else np.nan


def table(ev: pd.DataFrame, keys: list[str]) -> pd.DataFrame:
    rows = []
    for k, g in ev.groupby(keys, observed=True):
        r = dict(zip(keys, k if isinstance(k, tuple) else (k,)))
        r.update(fills=len(g), markets=g.market_id.nunique(), contracts=g.amount.sum())
        for col in ("spread_c", "markout_5m_c", "markout_30m_c", "markout_close_c", "markout_close_x_c", "realized_c"):
            r[col], r[col[:-2] + "_se"] = wmean_se(g, col)
        r["no_later_trade_close_pct"] = 100 * (1 - g.moved_close.mean())
        rows.append(r)
    return pd.DataFrame(rows).round(3)


def samples() -> dict:
    """Ledger (L) and season replay (R): (orders frame, order rows, scored fill events)."""
    o = replay.outcomes(NOVIG)
    g0 = pd.concat([pd.read_csv(f) for f in sorted(LEDGER.glob("slate_date=*/graded.csv"))], ignore_index=True)
    if "margin" in g0:   # 2-point orders from 2026-12-01 are a separate ledger; the study is the 1-point one
        g0 = g0[pd.to_numeric(g0.margin).fillna(0.01).eq(0.01)]
    t_all = replay.taker_trades(NOVIG, set(o.outcome_id) | set(g0.outcome_id))
    t = t_all[t_all.outcome_id.isin(set(o.outcome_id))]
    fair = Fair(t, o)
    by_outcome = dict(tuple(t.groupby("outcome_id")))
    other = o.groupby("market_id").outcome_id.apply(list).to_dict()
    value = {(r.market_id, r.outcome_id): settled_value(r.status) for r in o.itertuples()}

    # Sample L: the ledger's own orders (contracts; Novig trade qty x 100 = contracts)
    g = g0.copy()
    g["posted_ms"] = pd.to_datetime(g.posted_at_utc, format="ISO8601").astype("int64") // 10**6
    bid = np.where(g.side.eq("Over"), g.best_bid_over, g.best_bid_under)
    d = (g.maker_price - bid).round(4)
    g["placement"] = np.select([d < 0, d == 0, d <= 0.01], ["below best bid", "join best bid", "ahead <=1 pt"], "ahead 2+ pts")
    g["value"] = g.status.map(settled_value)
    rows_l = [dict(market_id=r.market_id, outcome_id=r.outcome_id, side=r.side, market_type=r.market_type, strike=r.strike,
                   starts_ts=int(r.starts_ts), posted_ms=int(r.posted_ms), price=r.maker_price, contracts=r.contracts,
                   value=r.value, placement=r.placement, slate_date=r.slate_date, description=r.description,
                   fair_post=r.fair_over if r.side == "Over" else 1 - r.fair_over)
              for r in g.itertuples()]
    led_trades = t_all[t_all.outcome_id.isin(set(g.outcome_id))]
    led_by = dict(tuple(led_trades.groupby("outcome_id")))
    led_other = g.groupby("market_id").outcome_id.apply(list).to_dict()

    def hits_l(r):
        opp = [x for x in led_other[r["market_id"]] if x != r["outcome_id"]]
        h = led_by.get(opp[0]) if opp else None
        return None if h is None else h[(h.ts >= r["posted_ms"]) & (h.ts < r["starts_ts"])]

    ev_l = fill_events(rows_l, hits_l, lambda r: r["contracts"], 100)
    filled_check = ev_l.groupby(["market_id", "outcome_id"]).amount.sum()
    graded = g.set_index(["market_id", "outcome_id"]).filled_contracts
    assert np.allclose(filled_check, graded.reindex(filled_check.index)), "ledger fills differ from graded.csv"
    led_fair = Fair(led_trades, g[["outcome_id", "market_id", "side"]].drop_duplicates())
    ev_l = score(ev_l, led_fair)

    # Sample R: the season replay, static, 3 h, margin 1 point (payout dollars; qty is dollars)
    wide = o.pivot_table(index=["market_id", "market_type", "strike", "starts_ts"], columns="side",
                         values="outcome_id", aggfunc="first").reset_index()
    desc = pd.read_csv(NOVIG / "market_history/markets.csv", usecols=["market_id", "description"]).set_index("market_id").description
    rows_r = []
    for w in wide.itertuples(index=False):
        post = w.starts_ts - REPLAY_POST_HOURS * 3600_000
        f = fair.p(w.market_id, "Over", post, strict=True)
        if np.isnan(f):
            continue
        for side, p, oid in (("Over", f - REPLAY_MARGIN, w.Over), ("Under", 1 - f - REPLAY_MARGIN, w.Under)):
            if 0.01 <= p <= 0.99:
                rows_r.append(dict(market_id=w.market_id, outcome_id=oid, side=side, market_type=w.market_type, strike=w.strike,
                                   starts_ts=int(w.starts_ts), posted_ms=int(post), price=p, value=value[(w.market_id, oid)],
                                   description=desc.get(w.market_id), fair_post=f if side == "Over" else 1 - f))

    def hits_r(r):
        opp = [x for x in other[r["market_id"]] if x != r["outcome_id"]]
        h = by_outcome.get(opp[0]) if opp else None
        return None if h is None else h[(h.ts >= r["posted_ms"]) & (h.ts < r["starts_ts"])]

    ev_r = score(fill_events(rows_r, hits_r, lambda r: REPLAY_SIZE, 1), fair)
    ev_r = ev_r[ev_r.value.notna()]

    return {"L": (g, rows_l, ev_l), "R": (o, rows_r, ev_r)}


def main() -> int:
    OUT.mkdir(parents=True, exist_ok=True)
    s = samples()
    g, _, ev_l = s["L"]
    _, _, ev_r = s["R"]
    ev_l = ev_l.merge(watch_flags(g), on=["slate_date", "description"], how="left")
    ev_l[["role", "unexplained"]] = ev_l[["role", "unexplained"]].fillna({"role": "none", "unexplained": False})
    pd.set_option("display.width", 250)
    out = {}
    for name, ev, extra in (("L_ledger_2026-11-22_11-24", ev_l, [["placement"], ["role", "side"], ["unexplained", "side"]]),
                            ("R_replay_3h_m1", ev_r, [])):
        ev.to_csv(OUT / f"fills_{name}.csv.gz", index=False)
        tabs = {"all": table(ev.assign(all="all"), ["all"]), "lane_side": table(ev, ["traded", "lane", "side"]).sort_values(["traded", "lane", "side"], ascending=[False, True, True]),
                "to_start": table(ev, ["to_start"])}
        for k in extra:
            tabs["_".join(k)] = table(ev, k)
        for k, v in tabs.items():
            v.to_csv(OUT / f"{name}__{k}.csv", index=False)
        out[name] = {"fills": int(len(ev)), "markets": int(ev.market_id.nunique()),
                     "first": pd.to_datetime(ev.fill_ts.min(), unit="ms").isoformat(), "last": pd.to_datetime(ev.fill_ts.max(), unit="ms").isoformat()}
        print("=====", name, json.dumps(out[name]))
        cols = lambda v: [c for c in v.columns if not c.endswith("_se") or c in ("markout_close_se", "markout_close_x_se", "realized_se")]
        for k, v in tabs.items():
            print("--", k); print(v[cols(v)].to_string(index=False))
    (OUT / "summary.json").write_text(json.dumps(out, indent=1) + "\n")
    return 0


def watch_flags(g: pd.DataFrame) -> pd.DataFrame:
    """Input watch role direction and unexplained-gap flag per player, from the last watch run before posting."""
    rows = []
    for (slate, posted), x in g.groupby(["slate_date", "posted_at_utc"]):
        runs = sorted((WATCH / f"slate_date={slate}").glob("run_id=*/input_watch.json"))
        posted_tag = pd.Timestamp(posted).strftime("%Y%m%dT%H%M%S")
        runs = sorted((r for r in runs if re.search(r"nhldaily_(\d{8}T\d{6})", r.parent.name).group(1) <= posted_tag), key=lambda r: re.search(r"nhldaily_(\d{8}T\d{6})", r.parent.name).group(1))
        if not runs:
            continue
        j = json.loads(runs[-1].read_text())
        role = {p["player_name"]: p["direction"] for p in (j.get("role_changes") or {}).get("players") or []}
        unexpl = {p["player"] for picks in ((j.get("disagreements") or {}).get("lanes") or {}).values()
                  for p in picks if p["reasons"][0].startswith("no input stands out")}
        for desc in x.description.unique():
            name = " ".join(str(desc).split()[:-2])
            rows.append({"slate_date": slate, "description": desc, "role": role.get(name, "none"), "unexplained": name in unexpl})
    return pd.DataFrame(rows).drop_duplicates(["slate_date", "description"])


if __name__ == "__main__":
    raise SystemExit(main())
