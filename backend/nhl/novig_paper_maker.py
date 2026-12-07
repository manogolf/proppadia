"""Daily paper-maker ledger on Novig NHL props (NHL Backlog P2.65; paper only, no orders sent).

Operator 2026-11-22 ("build that"): learn making with no money at risk. Each Novig capture posts
paper maker orders for games starting 1-6 hours later; once Novig publishes that day's trade file,
each order is filled from the real takers and settled from Novig's market history.

Rules (the season replay, ``research_nhl_novig_paper_maker.py``, chose margin 1 point):
- Lines: ``LANES`` (Points 0.5, SOG 1.5 and 2.5, Saves; anytime goals, PLAYER_GOALS 0.5, from 2026-11-27:
  operator "Add anytime goals to the live paper ledger" after the goals replay matched SOG, P2.65).
- Fair = midpoint of the best bids on the two sides of the captured book (a book row is a resting
  order to buy that outcome; a taker buys Over at 1 - best Under bid). A price level worth less
  than ``MIN_LEVEL_USD`` to buy (all orders at that price together) is ignored (operator
  2026-11-23: dust orders such as a 15-cent bid set the best price on 40 of 162 markets and moved
  fair up to 20 points). Skipped when either side has no bid or the gap between the two prices is
  wider than ``MAX_SPREAD``.
- Orders: for each margin in ``MARGINS`` (1 point; 2 points from 2026-12-01), buy Over at fair - margin
  and buy Under at (1 - fair) - margin, rounded down to
  Novig's price grid, ``CONTRACTS`` contracts each (a contract pays 1 cent), resting from the
  capture until puck drop (the API's post-only order with a time-to-live does the same).
- Fill (``fill``): a taker who bought the other side at a price above 1 - our price would have hit
  our better bid first; equal price is behind the queue. Fills are a floor.
- Settlement: ``GET /v3/history/markets/{id}`` with the read-only key; WIN 1, LOSS 0, and a void (player
  scratched) at Novig's Fair Value Settlement price - the pre-news market price, not a refund.

The margins are separate what-if ledgers on the same markets: a taker can fill both, so never add them.

Skip filter (operator 2026-11-25, "I'm a big fan of knowing what not to bet. Add the filter"; markout
study P2.65): every order is still posted to the paper ledger, and ``skip_reason`` marks the ones a live
maker would not post, read from the latest input watch run at or before posting (``watch_run``):
- ``unexplained gap``: the player has a model-vs-market gap the input watch could not explain ("no
  input stands out"; likely news) in any lane: both sides of all his markets. Markout study: Over
  fills moved -2 cents against us (5 fills; thin evidence).
- ``role down Over``: SOG Over orders for a player whose role shrank (input watch role changes,
  direction DOWN). 2026-11-24 check: these Overs won 47% against a 54% market price.
``summary.csv`` reports each line for all orders, the kept ones and the skipped ones (``orders_set``).

Model agreement (operator 2026-12-07, "Yes, build it"; P2.65): measurement only, the order price is unchanged. Each
order carries the production model's probability for its side (``model_p``) and ``model_edge`` = model_p - maker_price,
read from the latest 8rain upload file of the slate exported at or before posting (``model_file``; the fair the station
shows: SOG, Points and Saves at every line). Anytime goals has no model, so those stay blank. ``summary.csv`` adds the
sets ``model_for`` (model_edge > 0) and ``model_against`` (model_edge <= 0).

Output under ``artifacts/operational/nhl/novig/paper_maker/``: ``season=<s>/slate_date=<d>/orders.csv``
(posted orders), ``graded.csv`` once graded, and ``summary.csv`` (season to date by line and side).
"""
from __future__ import annotations

import json
import math
from zoneinfo import ZoneInfo
import re
import unicodedata
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd

LANES = {"POINTS": {0.5}, "SHOTS_ON_GOAL": {1.5, 2.5}, "SAVES": None, "PLAYER_GOALS": {0.5}}   # None = every strike
MARGIN = 0.01                 # first margin; ledger rows written before the margin column are this one
MARGINS = (MARGIN, 0.02)      # 0.02 added 2026-12-01 (operator: "yes, add a 2 point margin")
CONTRACTS = 1000          # $10 payout per order
MAX_SPREAD = 0.06
MIN_LEVEL_USD = 1.0      # ignore price levels that cost less than this to buy (book qty is in contracts)
POST_WINDOW_HOURS = (1.0, 6.0)
ORDER_FIELDS = ["slate_date", "posted_at_utc", "observation", "event_id", "starts_ts", "market_id", "description",
                "market_type", "strike", "outcome_id", "side", "best_bid_over", "best_bid_under", "fair_over",
                "margin", "maker_price", "american", "contracts", "payout_usd", "watch_run", "skip_reason", "model_file", "model_p", "model_edge"]
MODEL_FIELDS = ["model_file", "model_p", "model_edge"]
MODEL_MARKETS = {"POINTS": "points", "SHOTS_ON_GOAL": "shots_on_goal", "SAVES": "saves"}   # no anytime goals model
EXPORT_STAMP = re.compile(r"_upload_\d{4}-\d{2}-\d{2}_(\d{8}T\d{6})\d*EST_")
ET = ZoneInfo("America/New_York")
SKIP_UNEXPLAINED, SKIP_ROLE_DOWN_OVER = "unexplained gap", "role down Over"


def grid_floor(p: float) -> float:
    """Round a probability down to Novig's submittable grid (0.001 steps at the ends, 0.005 between)."""
    if 0.055 <= p <= 0.945:
        return round(math.floor(round(p / 0.005, 6)) * 0.005, 3)
    return round(math.floor(round(p / 0.001, 6)) * 0.001, 3)


def american(p: float) -> int:
    return int(round(-100 * p / (1 - p))) if p >= 0.5 else int(round(100 * (1 - p) / p))


def fill(offer_price: float, taker_prices, taker_qty, size: float) -> float:
    """Contracts filled on a resting order that, seen from the taker, offers a side at ``offer_price``.

    Takers who bought that side while the order rested, in time order; each who paid strictly
    more than the offer is filled by us first.
    """
    left = size
    for q, n in zip(taker_prices, taker_qty):
        if q > offer_price + 1e-9:
            left -= min(left, n)
            if left <= 0:
                break
    return size - left


def _in_lanes(market_type: str, strike) -> bool:
    if market_type not in LANES:
        return False
    strikes = LANES[market_type]
    return strikes is None or float(strike) in strikes


def build_orders(books: pd.DataFrame, events: list[dict], *, slate_date: str, posted_at: datetime,
                 observation: str, already: set[str]) -> pd.DataFrame:
    """Paper orders for slate markets whose game starts 1-6 hours after ``posted_at``."""
    if books.empty:
        return pd.DataFrame(columns=ORDER_FIELDS)
    now_ms = posted_at.timestamp() * 1000
    lo, hi = (now_ms + h * 3600_000 for h in POST_WINDOW_HOURS)
    starts = {e["eventId"]: int(e.get("startsTs") or 0) for e in events}
    lanes = np.array([_in_lanes(t, s) for t, s in zip(books.market_type, books.strike)], dtype=bool)
    b = books[lanes & ~books.market_id.isin(already).to_numpy()].copy()
    b["starts_ts"] = b.event_id.map(starts)
    b = b[(b.starts_ts >= lo) & (b.starts_ts <= hi)]
    b["side"] = b.outcome.astype(str).str.split().str[0]
    b["price"], b["qty"] = pd.to_numeric(b.price), pd.to_numeric(b.qty)   # the live API sends them as text
    level_usd = (b.qty * b.price / 100).groupby([b.market_id, b.side, b.price]).transform("sum")
    b = b[level_usd >= MIN_LEVEL_USD]
    rows = []
    for market_id, g in b.groupby("market_id"):
        best = g.groupby("side").price.max()
        ids = g.groupby("side").outcome_id.first()
        if not {"Over", "Under"} <= set(best.index):
            continue
        bid_over, bid_under = float(best["Over"]), float(best["Under"])
        if 1 - bid_over - bid_under > MAX_SPREAD:
            continue
        fair = (bid_over + 1 - bid_under) / 2
        first = g.iloc[0]
        for margin, side, p in ((m, sd, (fair if sd == "Over" else 1 - fair) - m) for m in MARGINS for sd in ("Over", "Under")):
            price = grid_floor(p)
            if not 0.02 <= price <= 0.98:
                continue
            rows.append({"slate_date": slate_date, "posted_at_utc": posted_at.isoformat().replace("+00:00", "Z"),
                         "observation": observation, "event_id": first.event_id, "starts_ts": int(first.starts_ts),
                         "market_id": market_id, "description": first.description, "market_type": first.market_type,
                         "strike": first.strike, "outcome_id": ids[side], "side": side, "best_bid_over": bid_over,
                         "best_bid_under": bid_under, "fair_over": round(fair, 4), "margin": margin, "maker_price": price,
                         "american": american(price), "contracts": CONTRACTS, "payout_usd": CONTRACTS / 100})
    return pd.DataFrame(rows, columns=ORDER_FIELDS)


def _name(s) -> str:
    s = unicodedata.normalize("NFKD", str(s)).encode("ascii", "ignore").decode()
    return re.sub(r"[^a-z ]", "", s.lower()).strip()


def watch_flags(watch_root: Path, slate_date: str, posted_at: datetime) -> tuple[str, dict[str, str], set[str]]:
    """(run folder, role direction by player, players with an unexplained gap) from the latest input
    watch run of the slate at or before ``posted_at``; ("", {}, set()) when there is none."""
    tag = posted_at.astimezone(timezone.utc).strftime("%Y%m%dT%H%M%S")
    runs = []
    for f in (watch_root / f"slate_date={slate_date}").glob("run_id=*/input_watch.json"):
        m = re.search(r"nhldaily_(\d{8}T\d{6})", f.parent.name)
        late = re.search(r"late_lineup_(\d{8}T\d{6})", f.parent.name)
        when = (late or m).group(1) if (late or m) else None
        if when and when <= tag:
            runs.append((when, f))
    if not runs:
        return "", {}, set()
    f = max(runs)[1]
    j = json.loads(f.read_text())
    role = {_name(p["player_name"]): p["direction"] for p in (j.get("role_changes") or {}).get("players") or []}
    unexplained = {_name(p["player"]) for picks in ((j.get("disagreements") or {}).get("lanes") or {}).values()
                   for p in picks if str((p.get("reasons") or [""])[0]).startswith("no input stands out")}
    return f.parent.name, role, unexplained


def skip_reasons(orders: pd.DataFrame, role: dict[str, str], unexplained: set[str]) -> list[str]:
    out = []
    for desc, side, mtype in zip(orders.description, orders.side, orders.market_type):
        name = _name(" ".join(str(desc).split()[:-2]))   # "Mitch Marner 0.5 POINTS" -> "mitch marner"
        if name in unexplained:
            out.append(SKIP_UNEXPLAINED)
        elif role.get(name) == "DOWN" and side == "Over" and mtype == "SHOTS_ON_GOAL":
            out.append(SKIP_ROLE_DOWN_OVER)
        else:
            out.append("")
    return out


def _p_american(a) -> float:
    a = float(str(a).replace("+", ""))
    return -a / (-a + 100) if a < 0 else 100 / (a + 100)


def _model_keys(name: str) -> tuple[str, str]:
    """Spelling-proof keys for one player: the name with spaces dropped and German umlaut spellings folded (O'Reilly =
    o-reilly, Nugent-Hopkins, Stuetzle = Stutzle), then first initial + surname (Alex = Alexander Wennberg)."""
    n = _name(name.replace("-", " ")).split()
    full = "".join(n)
    full = full.replace("ue", "u").replace("oe", "o").replace("ae", "a")
    short = (n[0][:1] + "".join(n[1:])).replace("ue", "u").replace("oe", "o").replace("ae", "a") if len(n) > 1 else full
    return full, short


def model_view(upload_root: Path, slate_date: str, posted_at: datetime) -> tuple[str, dict]:
    """(file name, probability by (market, player, line, side)) from the slate's latest 8rain upload file exported at or
    before ``posted_at`` (export stamps are Eastern time); ("", {}) when there is none."""
    tag = posted_at.astimezone(ET).strftime("%Y%m%dT%H%M%S")
    files = [(m.group(1), f) for f in (upload_root / slate_date).glob("nhl_8rain_raw_manual_upload_*.csv")
             if (m := EXPORT_STAMP.search(f.name)) and m.group(1) <= tag]
    if not files:
        return "", {}
    f = max(files)[1]
    d = pd.read_csv(f, dtype={"WIN %": str})
    d = d[d.SECTION.eq("player_prop")]
    view, shorts = {}, {}
    for mk, sel, pt, sd, w in zip(d.MARKET, d.SELECTOR, d.POINT, d.SIDE, d["WIN %"]):
        full, short = _model_keys(str(sel))
        view[(mk, full, float(pt), str(sd).capitalize())] = _p_american(w)
        shorts.setdefault((mk, short), set()).add(full)
    for (mk, short), fulls in shorts.items():      # initial + surname only where it names one player
        if len(fulls) == 1:
            full = next(iter(fulls))
            for (m2, f2, pt, sd), p in list(view.items()):
                if m2 == mk and f2 == full:
                    view.setdefault((mk, "~" + short, pt, sd), p)
    return f.name, view


def model_columns(orders: pd.DataFrame, upload_root: Path) -> pd.DataFrame:
    """``MODEL_FIELDS`` for each order from the model view at its posting time (sent time for live orders)."""
    when = orders["posted_at_utc"] if "posted_at_utc" in orders else orders["sent_at_utc"]
    if "market_type" not in orders:   # the live ledger keeps only the description: "Mitch Marner 0.5 POINTS"
        parts = orders.description.astype(str).str.rsplit(n=2)
        orders = orders.assign(market_type=parts.str[-1], strike=pd.to_numeric(parts.str[-2], errors="coerce"))
    out = pd.DataFrame({"model_file": "", "model_p": np.nan, "model_edge": np.nan}, index=orders.index)
    for (slate, t), g in orders.groupby([orders.slate_date.astype(str), when.astype(str)]):
        name, view = model_view(upload_root, slate, pd.Timestamp(t).to_pydatetime())
        if not view:
            continue
        p = []
        for mt, desc, k, sd in zip(g.market_type, g.description, g.strike, g.side):
            full, short = _model_keys(" ".join(str(desc).split()[:-2]))
            mk = MODEL_MARKETS.get(mt)
            p.append(view.get((mk, full, float(k), sd), view.get((mk, "~" + short, float(k), sd))))
        p = pd.Series(p, index=g.index, dtype=float)
        out.loc[g.index[p.notna().to_numpy()], "model_file"] = name
        out.loc[g.index, "model_p"] = p.round(4)
        out.loc[g.index, "model_edge"] = (p - pd.to_numeric(g.maker_price)).round(4)
    return out


def with_margin(d: pd.DataFrame) -> pd.DataFrame:
    """Rows written before 2026-12-01 have no margin column: they are the 1-point orders."""
    m = pd.to_numeric(d["margin"], errors="coerce") if "margin" in d else pd.Series(np.nan, index=d.index)
    return d.assign(margin=m.fillna(MARGIN))


def post(root: Path, books: pd.DataFrame, events: list[dict], *, slate_date: str, season: int,
         posted_at: datetime, observation: str) -> dict:
    """Append this capture's paper orders to the slate's ``orders.csv``; a market is posted once."""
    folder = root / "paper_maker" / f"season={season}" / f"slate_date={slate_date}"
    path = folder / "orders.csv"
    already = set(pd.read_csv(path, usecols=["market_id"]).market_id) if path.is_file() else set()
    orders = build_orders(books, events, slate_date=slate_date, posted_at=posted_at, observation=observation, already=already)
    skipped = 0
    if not orders.empty:
        run, role, unexplained = watch_flags(root.parent / "input_watch", slate_date, posted_at)
        orders["watch_run"] = run
        orders["skip_reason"] = skip_reasons(orders, role, unexplained)
        orders[MODEL_FIELDS] = model_columns(orders, root.parent / "8rain_uploads")
        skipped = int(orders.skip_reason.ne("").sum())
        folder.mkdir(parents=True, exist_ok=True)
        if path.is_file():   # rewrite so an older file gains any new columns
            orders = with_margin(pd.concat([pd.read_csv(path, keep_default_na=False), orders], ignore_index=True))
        orders.to_csv(path, index=False)
    posted = orders[~orders.market_id.isin(already)] if len(orders) else orders
    return {"orders_posted": int(len(posted)), "markets_posted": int(posted.market_id.nunique()) if len(posted) else 0,
            "markets_already_posted": len(already), "orders_skip_flagged": skipped}


def _trades_for(root: Path, slate_date: str) -> pd.DataFrame | None:
    """Taker trades from the slate's trade file and the next day's (late games cross 05:00 UTC)."""
    files = [root / "trades" / f"date={slate_date}" / "nhl_trades.csv.gz"]
    if not files[0].is_file():
        return None
    nxt = (pd.Timestamp(slate_date) + pd.Timedelta(days=1)).strftime("%Y-%m-%d")
    files.append(root / "trades" / f"date={nxt}" / "nhl_trades.csv.gz")
    parts = [pd.read_csv(f, usecols=["timestamp", "outcomeId", "cost", "qty", "side"]) for f in files if f.is_file()]
    t = pd.concat(parts, ignore_index=True)
    t = t[t.side == "TAKER"].rename(columns={"outcomeId": "outcome_id"})
    if t.empty:
        return t.assign(ts=pd.Series(dtype="int64"), price=pd.Series(dtype=float))
    t["ts"] = pd.to_datetime(t.timestamp, format="ISO8601").astype("int64") // 10**6
    t["price"] = t.cost / t.qty
    return t.sort_values("ts", kind="stable")


def settled_value(status) -> float:
    """What one contract pays at settlement: WIN 1, LOSS 0; a void (DNP) pays Novig's settled value, e.g. 0.371."""
    if status == "WIN":
        return 1.0
    if status == "LOSS":
        return 0.0
    try:
        v = float(status)
    except (TypeError, ValueError):
        return np.nan
    return v if 0 <= v <= 1 else np.nan


def grade_orders(orders: pd.DataFrame, trades: pd.DataFrame, settled: dict[str, dict[str, str]]) -> pd.DataFrame:
    """Fill each order from the takers on the other side between posting and puck drop; settle at the paid value."""
    g = orders.copy()
    g["posted_ms"] = pd.to_datetime(g.posted_at_utc, format="ISO8601").astype("int64") // 10**6
    by_outcome = dict(tuple(trades.groupby("outcome_id"))) if len(trades) else {}
    other = g.groupby("market_id").outcome_id.apply(list).to_dict()
    filled, status = [], []
    for r in g.itertuples(index=False):
        opp = [o for o in other[r.market_id] if o != r.outcome_id]
        hit = by_outcome.get(opp[0]) if opp else None
        if hit is not None:
            hit = hit[(hit.ts >= r.posted_ms) & (hit.ts < r.starts_ts)]
            filled.append(fill(1 - r.maker_price, hit.price.to_numpy(), (hit.qty * 100).round().to_numpy(), r.contracts))
        else:
            filled.append(0.0)
        status.append(settled.get(r.market_id, {}).get(r.outcome_id))
    g["filled_contracts"] = filled
    g["status"] = status
    g["stake_usd"] = g.filled_contracts * g.maker_price / 100
    value = g.status.map(settled_value)
    g["return_usd"] = (g.filled_contracts * value / 100).fillna(0.0)
    g["profit_usd"] = np.where(value.notna(), g.return_usd - g.stake_usd, np.nan)
    return g.drop(columns="posted_ms")


def summary(root: Path) -> pd.DataFrame:
    files = sorted((root / "paper_maker").glob("season=*/slate_date=*/graded.csv"))
    if not files:
        return pd.DataFrame()
    g = pd.concat([pd.read_csv(f) for f in files], ignore_index=True)
    g = with_margin(g[g.status.map(settled_value).notna()])
    g["line"] = np.where(g.market_type == "SAVES", "SAVES", g.market_type + " " + g.strike.astype(str))
    def s(x):
        f = x[x.filled_contracts > 0]
        stake = f.stake_usd.sum()
        return pd.Series({"slates": x.slate_date.nunique(), "orders": len(x), "filled_orders": len(f),
                          "fill_rate": len(f) / len(x) if len(x) else np.nan, "stake_usd": round(stake, 2),
                          "profit_usd": round(f.profit_usd.sum(), 2), "roi": f.profit_usd.sum() / stake if stake else np.nan,
                          "first_slate": x.slate_date.min(), "last_slate": x.slate_date.max()})
    reason = g.skip_reason.fillna("").astype(str) if "skip_reason" in g else pd.Series("", index=g.index)
    flagged = g.watch_run.fillna("").astype(str).ne("") if "watch_run" in g else pd.Series(False, index=g.index)
    edge = pd.to_numeric(g["model_edge"], errors="coerce") if "model_edge" in g else pd.Series(np.nan, index=g.index)
    sets = [("all", g), ("kept", g[flagged & reason.eq("")]), ("skipped", g[flagged & reason.ne("")]),
            ("model_for", g[edge.gt(0)]), ("model_against", g[edge.le(0)])]
    parts = []
    for margin, name, x in ((m, n, x[x.margin.eq(m)]) for m in MARGINS for n, x in sets):   # never pooled across margins
        if x.empty:
            continue
        parts += [x.groupby(["line", "side"]).apply(s).reset_index(),
                  x.groupby("line").apply(s).reset_index().assign(side="both"),
                  pd.DataFrame([s(x)]).assign(line="ALL", side="both")]
        parts[-3:] = [p.assign(margin=margin, orders_set=name) for p in parts[-3:]]
    out = pd.concat(parts, ignore_index=True)
    lead = ["margin", "orders_set"]
    out = out[lead + [c for c in out.columns if c not in lead]]
    out.to_csv(root / "paper_maker" / "summary.csv", index=False)
    return out


def grade_pending(root: Path, get_market) -> list[dict]:
    """Grade every posted slate whose trade file is saved and that has no ``graded.csv`` yet.

    ``get_market(market_id)`` returns Novig's history record (outcomes with WIN/LOSS status, or a settled value).
    A slate whose markets are not all settled is left for the next run.
    """
    done = []
    for path in sorted((root / "paper_maker").glob("season=*/slate_date=*/orders.csv")):
        folder = path.parent
        if (folder / "graded.csv").is_file():
            continue
        slate = folder.name.split("=", 1)[1]
        trades = _trades_for(root, slate)
        if trades is None:
            continue
        orders = pd.read_csv(path)
        settled, open_markets = {}, 0
        for market_id in orders.market_id.unique():
            m = get_market(market_id)
            st = {o.get("outcomeId"): o.get("status") for o in m.get("outcomes") or []}
            if not set(st.values()) & {"WIN", "LOSS"} and not any(str(v).replace(".", "", 1).isdigit() for v in st.values()):
                open_markets += 1
            settled[market_id] = st
        if open_markets:
            continue
        graded = grade_orders(orders, trades, settled)
        graded.to_csv(folder / "graded.csv", index=False)
        for margin, x in with_margin(graded).groupby("margin"):
            done.append({"slate_date": slate, "margin": margin, "orders": len(x), "filled": int((x.filled_contracts > 0).sum()),
                         "profit_usd": round(float(x.profit_usd.sum()), 2)})
    if done:
        summary(root)
    return done


def utc_now() -> datetime:
    return datetime.now(timezone.utc)
