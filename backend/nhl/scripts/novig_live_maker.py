#!/usr/bin/env python3
"""Operator-run live maker on Novig, one line (NHL Backlog P2.116; real money, run by the operator only).

Operator 2026-12-03: "Instead of paper trading, let's set up a live trading." Answers: a script the operator runs with their
own trading key pasted at run time, and one line at $10 orders, at most $25 per game (2026-12-05; was $100 a day split evenly, 2026-12-04). The line is SOG 2.5 Under, the one
positive in the replay (+4.0%, SE 3.2), the paper ledger (+5.1%) and real makers' last three weeks (+8.3%, SE 4.8).

Orders follow the paper maker exactly (``novig_paper_maker.build_orders``: fair = midpoint of the best bids, dust levels
ignored, spread at most 6 points, games starting 1-6 hours out, margin 1 point, rounded down to Novig's grid) and its skip
flags (input watch: unexplained gap). Each order is post-only (``tif`` PO) and expires 30 minutes before puck drop (``ttl``,
``EXPIRE_BEFORE_START_MS``; operator 2026-12-12, was puck drop), so it can only rest and never takes. Nothing is sent until the operator types ``yes`` after seeing the list.

The trading key is given at run time (a path to your .pem, or pasted with echo off), held in memory only, and never
written to disk, ``backend/.env``, logs or the ledger. Its ID comes from ``setup_novig_maker_account.py`` (backend/.env). The pipeline never runs this script.

    ./bin/python backend/nhl/scripts/novig_live_maker.py --dry-run      # list today's orders; no key, nothing sent
    ./bin/python backend/nhl/scripts/novig_live_maker.py --paper        # Novig's paper exchange (paper key)
    ./bin/python backend/nhl/scripts/novig_live_maker.py                # live, games 1-6h out now
    ./bin/python backend/nhl/scripts/novig_live_maker.py --approve-day  # live, approve the day, then each game at send time
    ./bin/python backend/nhl/scripts/novig_live_maker.py --balance      # subaccount cash and positions (read key; no trading key)
    ./bin/python backend/nhl/scripts/novig_live_maker.py --reconcile    # fills, results and running totals (read keys; sends nothing)

Morning approval (``--approve-day``, operator 2026-12-04): run it in the morning, check the day's games, type ``yes`` and give
the trading key once. The process then stays running (keeping the Mac awake with ``caffeinate``) and sends each game's order
when the game is about 4.5 hours away (``SEND_AT_HOURS``, the paper maker's typical posting time; never under 1 hour), priced
from the book at that moment, with the same skip flags and the same daily cap. If it stops, nothing more is sent that day;
running it again resumes without sending any market twice (the ledger).

Review at send (operator 2026-12-10, "before sending orders a review list is wanted for decision purposes"; "Per game at
send"): when a game is due, its list (orders to send and skipped orders, each with the upload model's and SOG_MEM_ROLE's
Under chance) waits for ``yes``, ``no`` or ``drop 2,3``. Declined orders are logged as skips (``operator declined``). After
a drop, the next orders the $25 game cap had cut are offered for the same answer (refill, operator 2026-12-12). An
answer more than ``REVIEW_STALE_SECONDS`` after pricing re-prices the game and asks again; nothing goes out inside 1 hour.

Ledger: ``artifacts/operational/nhl/novig/live_maker/season=<s>/slate_date=<d>/orders.csv`` (one row per order sent, with
Novig's order ID or the refusal). ``--reconcile`` (operator 2026-12-07) adds ``graded.csv`` beside it (Novig's fills by order,
cost, settlement, profit) and ``season=<s>/summary.csv`` (per slate and running totals, high shooters apart).
"""
from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import requests

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
from backend.nhl import novig_api  # noqa: E402
from backend.nhl import novig_paper_maker as paper  # noqa: E402
from backend.nhl.two_sided_lines import HOLD_CAP  # noqa: E402
from backend.nhl.scripts import collect_nhl_novig_books as books  # noqa: E402

LIVE_HOST, PAPER_HOST = "https://api.novig.com", "https://api.paper.novig.com"
LINE = {"market_type": "SHOTS_ON_GOAL", "strike": 2.5, "side": "Under"}
MARGIN = 0.01
PAYOUT_USD = 10.0          # $10 payout per order = 1,000 contracts
PER_GAME_USD = 25.0        # most staked (price x payout) per game; the day's cap is this x the slate's games (operator 2026-12-05)
SEND_AT_HOURS = 4.5        # --approve-day: a game's order goes out once it is this close (paper maker posts ~4.5h out)
MIN_LEAD_HOURS = 1.0       # the paper window's near edge; no order inside it
POLL_SECONDS = 300
OUT = books.OUT / "live_maker"
# Live-only skips (operator 2026-12-08 after 12-08 went 4-14, "yes, remove the orders that will lose"; P2.116 fill study:
# filled Unders the model disagreed with ran -17 pts under price, high shooters -16). The paper ledger is unchanged.
SKIP_MODEL_AGAINST = "model against Under"            # model_p - maker_price <= 0 (model view at send time)
SKIP_HIGH_SHOOTER_WEAK_D = "high shooter vs weak D"   # Under priced below HIGH_SHOOTER_PRICE and the opponent allows
                                                      # at least the slate median shots (last 10 games, SOG features)
SKIP_BOOKS_LEAN_OVER = "books lean Over"             # other books' median no-vig P(Under) is more than BOOKS_LEAN below
BOOKS_LEAN = 0.005                                    # Novig's (maker price + margin), last odds snapshot before send
# (operator 2026-12-08 "Yes, add it": books are not sharper than Novig, but takers fill where they lean Over and those lose)
ODDS = ROOT / "artifacts/operational/nhl/odds_observations"
SKIP_HIGH_VOLUME = "high-volume shooter"          # V2 expects at least HIGH_VOLUME_SOG shots, any opponent (operator
HIGH_VOLUME_SOG = 2.3                             # 2026-12-09 "Yes, add the rule"; fills 12-04..12-08: these Unders 42
                                                  # fills won 33.3% at .501, -$76.26; everyone else +$19.95)
# Live test (operator 2026-12-10, "I would rather live test"; "Replace in the rule"): SOG_MEM_ROLE's Under chance decides the
# against-the-Under skip in place of the upload model's. 12-04..12-09 orders graded on outcome: upload against / MEM_ROLE for
# 27 won 74.1% at .559; upload for / MEM_ROLE against 12 won 50.0% at .594. Without a MEM_ROLE figure the upload model decides.
SKIP_MEM_ROLE_AGAINST = "MEM_ROLE against Under"      # P(SOG <= 2 | MEM_ROLE expected SOG) - maker_price <= 0
SKIP_DECLINED = "operator declined"                   # struck on the review list at send time
# Orders expire this long before puck drop (operator 2026-12-12 "Yes, 30 minutes"): fills in the last 30 minutes lost 19.6%
# (SE 6.1) in the season replay and went 7-13, -$41.46 live; the rest of the replay earned +5.4% (backlog P2.116).
EXPIRE_BEFORE_START_MS = 30 * 60_000
REVIEW_STALE_SECONDS = 600                            # an answer later than this after pricing re-prices the game
SOG_SHADOWS = ROOT / "artifacts/operational/nhl/sog_candidate_shadows"
MEM_ROLE_FIELDS = ["mem_role_expected_sog", "mem_role_p", "mem_role_edge"]
ALL_LIVE_RULES = (SKIP_MEM_ROLE_AGAINST, SKIP_MODEL_AGAINST, SKIP_HIGH_VOLUME, SKIP_HIGH_SHOOTER_WEAK_D, SKIP_BOOKS_LEAN_OVER)
# Rules switched on (operator 2026-12-10, "Yes, switch"): books lean Over only. Every combination replayed on 17 saved days
# (11-22..12-09, fills estimated from Novig's public trades): books lean Over alone est +$64.10 on 136 fills, positive in both
# halves; no rules +$37.91; the full set -$6.76; the against-the-Under, high-volume and weak-D skips each removed winning fills.
# The others stay in the code and their inputs stay on every order, so they can be replayed; they skip nothing.
LIVE_RULES_ON = (SKIP_BOOKS_LEAN_OVER,)
DAILY_RUNS = ROOT / "backend/nhl/data/processed/daily_runs"
SOG_FEATURES = ROOT / "artifacts/operational/nhl/sog_feature_inputs"
NAMES = ROOT / "backend/nhl/exports/daily/names"
LEDGER_FIELDS = ["slate_date", "environment", "sent_at_utc", "event_id", "starts_ts", "market_id", "description", "outcome_id",
                 "side", "best_bid_over", "best_bid_under", "fair_over", "margin", "maker_price", "american", "contracts",
                 "payout_usd", "stake_usd", "ttl_ms", "watch_run", "client_id", "order_id", "http_status", "error",
                 *paper.MODEL_FIELDS,   # model columns: measurement only (operator 2026-12-07, P2.65)
                 *MEM_ROLE_FIELDS, "opp_sa", "books_p_under", "v2_expected_sog"]   # inputs of the rules switched off, for replay


def ledger_path(slate_date: str) -> Path:
    return OUT / f"season={books.season_of(slate_date)}" / f"slate_date={slate_date}" / "orders.csv"


def sent_today(slate_date: str, environment: str) -> pd.DataFrame:
    p = ledger_path(slate_date)
    if not p.is_file():
        return pd.DataFrame(columns=LEDGER_FIELDS)
    d = pd.read_csv(p, keep_default_na=False)
    return d[d.environment.eq(environment)]


def select(orders: pd.DataFrame, sent: pd.DataFrame, *, payout: float = PAYOUT_USD, cap: float = float("inf"),
           per_game: float | None = None) -> pd.DataFrame:
    """The line's orders not yet sent, skip-flagged ones dropped, earliest games first, within the day's cap and, when
    ``per_game`` is given, within each game's even share of it (operator 2026-12-04: "spread evenly")."""
    o = orders[orders.market_type.eq(LINE["market_type"]) & (pd.to_numeric(orders.strike) == LINE["strike"])
               & orders.side.eq(LINE["side"]) & (pd.to_numeric(orders.margin).round(3) == MARGIN)]
    if "skip_reason" in o:
        o = o[o.skip_reason.fillna("").eq("")]
    sent_ok = sent[sent.order_id.astype(str).ne("")]
    o = o[~o.market_id.isin(set(sent_ok.market_id))].sort_values(["starts_ts", "market_id"]).copy()
    o["contracts"] = int(round(payout * 100))
    o["payout_usd"] = payout
    o["stake_usd"] = (o.maker_price * payout).round(2)
    if per_game is not None and len(o):
        used = pd.to_numeric(sent_ok.get("stake_usd", pd.Series(dtype=float))).groupby(sent_ok.get("event_id", pd.Series(dtype=str))).sum()
        o = o[o.groupby("event_id").stake_usd.cumsum() + o.event_id.map(used).fillna(0) <= per_game + 1e-9]
    room = cap - float(pd.to_numeric(sent_ok.get("stake_usd", pd.Series(dtype=float))).sum())
    return o[o.stake_usd.cumsum() <= room + 1e-9]


def game_share(events: list[dict]) -> float:
    """Each game's share: a flat $25 (operator 2026-12-05, "make it $25 per game"; was $100 split evenly)."""
    return PER_GAME_USD


def day_cap(events: list[dict]) -> float:
    """The day's cap: $25 x the slate's games, counting orders already sent."""
    return PER_GAME_USD * len(events)


def order_body(row, now_ms: int) -> dict:
    """Post-only buy of our side at our price, expiring ``EXPIRE_BEFORE_START_MS`` before puck drop."""
    return {"clientId": str(uuid.uuid4()), "outcomeId": row.outcome_id, "price": f"{row.maker_price:.3f}",
            "qty": int(row.contracts), "tif": "PO", "ttl": int(row.starts_ts) - EXPIRE_BEFORE_START_MS - now_ms}


def send(host: str, key: tuple, body: dict) -> tuple[int | None, str, str]:
    """POST /v3/orders. Retries only when Novig says it did not take the request (429/503); a transport error is not
    retried, since a repeat could place a second order."""
    raw = json.dumps(body, separators=(",", ":")).encode()
    for attempt in range(3):
        headers = novig_api.signed_headers(key[0], key[1], "POST", "/v3/orders", "", raw)
        try:
            r = requests.post(host + "/v3/orders", data=raw, headers=headers, timeout=30)
        except requests.RequestException as exc:
            return None, "", f"TRANSPORT_UNKNOWN:{type(exc).__name__}"
        if r.status_code in (429, 503) and attempt < 2:
            time.sleep(min(float(r.headers.get("Retry-After", 5 * (attempt + 1))), 30))
            continue
        if r.status_code == 201:
            return 201, str(r.json().get("orderId", "")), ""
        try:
            err = r.json().get("code", "")
        except ValueError:
            err = ""
        return r.status_code, "", err or f"HTTP_{r.status_code}"
    return None, "", "RETRIES_EXHAUSTED"


def pasted_key() -> tuple[str, object]:
    """The trading key ID (NOVIG_MAKER_SUBACCOUNT_ID from setup, else typed) and the private key: a .pem path, or pasted
    with echo off (``setup_novig_read_key.pasted_key_pem``). Never saved."""
    from cryptography.hazmat.primitives.serialization import load_pem_private_key
    from dotenv import dotenv_values
    from backend.nhl.scripts import setup_novig_read_key as rk
    key_id = dotenv_values(novig_api.ENV_FILE).get("NOVIG_MAKER_SUBACCOUNT_ID") or input("Trading key ID: ").strip()
    pem = rk.key_pem("Trading key")
    return key_id, load_pem_private_key(pem, None)


def slate_events(slate_date: str) -> list[dict]:
    events = books.paged("/v3/public/catalog/events", {"league": "NHL", "limit": 500})
    lo, hi = books.slate_window(slate_date)
    return [e for e in events if lo <= int(e.get("startsTs") or 0) < hi]


def current_orders(slate_date: str, events: list[dict], now: datetime, only_events: set | None = None) -> pd.DataFrame:
    """The paper maker's orders for the line right now (books fetched now), with its skip flags."""
    wanted = {e["eventId"] for e in events} if only_events is None else set(only_events)
    markets = books.paged("/v3/public/catalog/markets", {"league": "NHL", "limit": 5000})
    rows = []
    for m in markets:
        if m.get("eventId") in wanted and m.get("marketType") == LINE["market_type"] and float(m.get("strike") or 0) == LINE["strike"]:
            book = books.get(f"{books.API}/v3/public/catalog/markets/{m['marketId']}/book", {"depth": books.BOOK_DEPTH}).json()
            rows += books.book_rows(m, book, now.isoformat().replace("+00:00", "Z"))
            time.sleep(books.PAUSE_SECONDS)
    orders = paper.build_orders(pd.DataFrame(rows), events, slate_date=slate_date, posted_at=now, observation="live", already=set())
    if len(orders):
        run, role, unexplained = paper.watch_flags(books.OUT.parent / "input_watch", slate_date, now)
        orders["watch_run"], orders["skip_reason"] = run, paper.skip_reasons(orders, role, unexplained)
        orders[paper.MODEL_FIELDS] = paper.model_columns(orders, books.OUT.parent / "8rain_uploads")
        opp_sa, books_p = opponent_shots_allowed(slate_date, now), books_under_p(slate_date, now)
        v2, mem = v2_expected_sog(slate_date, now), mem_role_expected_sog(slate_date, now)
        orders["opp_sa"] = [_lookup(opp_sa, d) for d in orders.description]
        orders["books_p_under"] = [_lookup(books_p, d) for d in orders.description]
        orders["v2_expected_sog"] = [_lookup(v2, d) for d in orders.description]
        orders["mem_role_expected_sog"] = pd.to_numeric(pd.Series([_lookup(mem, d) for d in orders.description],
                                                                  index=orders.index, dtype=object), errors="coerce")
        orders["mem_role_p"] = mem_role_under_p(orders.mem_role_expected_sog)
        orders["mem_role_edge"] = (orders.mem_role_p - pd.to_numeric(orders.maker_price)).round(4)
        orders["skip_reason"] = live_skips(orders, opp_sa, books_p, v2, mem)
        teams = team_codes(slate_date)
        orders["team"] = [_lookup(teams, d) or "" for d in orders.description]
    return orders


def opponent_shots_allowed(slate_date: str, now: datetime) -> dict[str, float]:
    """Player name key -> opponent shots allowed per game (last 10), from the slate's latest SOG feature run at or before
    ``now``; empty when none."""
    runs = []
    for d in sorted((SOG_FEATURES / f"season={books.season_of(slate_date)}" / f"slate_date={slate_date}").glob("run_id=*")):
        m = re.search(r"(\d{8}T\d{6})", d.name)      # run_id=nhldaily_20261208T193033741814Z_aad945c0
        stamp = m.group(1) if m else ""
        try:
            t = datetime.strptime(stamp[:15], "%Y%m%dT%H%M%S").replace(tzinfo=timezone.utc)
        except ValueError:
            continue
        if t <= now and (d / "sog_features.csv").is_file():
            runs.append((t, d / "sog_features.csv"))
    names = NAMES / f"names_{slate_date}.csv"
    if not runs or not names.is_file():
        return {}
    f = pd.read_csv(max(runs)[1], usecols=["player_id", "opp_d10_sf_allowed_per_game"]).drop_duplicates("player_id")
    f = f.merge(pd.read_csv(names, usecols=["player_id", "full_name"]).drop_duplicates("player_id"), on="player_id")
    out = {}
    for name, v in zip(f.full_name, f.opp_d10_sf_allowed_per_game):
        if pd.notna(v):
            full, short = paper._model_keys(str(name))
            out.setdefault(full, float(v))
            out.setdefault("~" + short, float(v))
    return out


def v2_expected_sog(slate_date: str, now: datetime) -> dict[str, float]:
    """Player name key -> V2's expected SOG (``hgb_expected_sog``) from the slate's latest daily run at or before ``now``
    (the run named by its SOG feature folder); empty when none."""
    runs = []
    for d in (SOG_FEATURES / f"season={books.season_of(slate_date)}" / f"slate_date={slate_date}").glob("run_id=*"):
        m = re.search(r"(\d{8}T\d{6})", d.name)
        run_id = d.name.split("=", 1)[1]
        f = DAILY_RUNS / run_id / "sog_hgb_features.csv"
        if m and f.is_file():
            t = datetime.strptime(m.group(1), "%Y%m%dT%H%M%S").replace(tzinfo=timezone.utc)
            if t <= now:
                runs.append((t, f))
    names = NAMES / f"names_{slate_date}.csv"
    if not runs or not names.is_file():
        return {}
    f = pd.read_csv(max(runs)[1], usecols=["player_id", "hgb_expected_sog"]).drop_duplicates("player_id")
    f = f.merge(pd.read_csv(names, usecols=["player_id", "full_name"]).drop_duplicates("player_id"), on="player_id")
    out = {}
    for name, v in zip(f.full_name, f.hgb_expected_sog):
        if pd.notna(v):
            full, short = paper._model_keys(str(name))
            out.setdefault(full, float(v))
            out.setdefault("~" + short, float(v))
    return out


def mem_role_expected_sog(slate_date: str, now: datetime) -> dict[str, float]:
    """Player name key -> SOG_MEM_ROLE's expected SOG from the slate's latest SOG shadow run at or before ``now``; empty when
    none."""
    runs = []
    for d in (SOG_SHADOWS / f"season={books.season_of(slate_date)}" / f"slate_date={slate_date}").glob("run_id=*"):
        m = re.search(r"(\d{8}T\d{6})", d.name)
        f = d / "arm=SOG_MEM_ROLE" / "predictions.csv"
        if m and f.is_file():
            t = datetime.strptime(m.group(1), "%Y%m%dT%H%M%S").replace(tzinfo=timezone.utc)
            if t <= now:
                runs.append((t, f))
    names = NAMES / f"names_{slate_date}.csv"
    if not runs or not names.is_file():
        return {}
    f = pd.read_csv(max(runs)[1], usecols=["player_id", "expected_sog"]).drop_duplicates("player_id")
    f = f.merge(pd.read_csv(names, usecols=["player_id", "full_name"]).drop_duplicates("player_id"), on="player_id")
    out = {}
    for name, v in zip(f.full_name, f.expected_sog):
        if pd.notna(v):
            full, short = paper._model_keys(str(name))
            out.setdefault(full, float(v))
            out.setdefault("~" + short, float(v))
    return out


def mem_role_under_p(expected_sog) -> pd.Series:
    """P(Under the line) from MEM_ROLE's expected SOG (Poisson, as the shadow grades it); NaN where missing."""
    from scipy.stats import poisson
    lam = pd.to_numeric(pd.Series(expected_sog), errors="coerce")
    return pd.Series(poisson.cdf(int(LINE["strike"]), lam.to_numpy()), index=lam.index).where(lam.notna()).round(4)


def _p(american) -> float:
    a = float(american)
    return -a / (-a + 100) if a < 0 else 100 / (a + 100)


def books_under_p(slate_date: str, now: datetime) -> dict[str, float]:
    """Player name key -> the other books' median no-vig P(Under) at SOG 2.5 from that player's latest odds snapshot at or
    before ``now`` (Novig excluded; two-sided quotes only; late snapshots hold only some games, so each player takes his
    own latest); empty when none. A pair whose implied chances sum above ``HOLD_CAP`` is an exchange placeholder, not a price,
    and is dropped first (operator 2026-12-12, "Yes, fix it"; ProphetX). Otherwise as
    ``research_nhl_novig_maker_vs_books.book_quotes``, one slate."""
    parts = []
    for d in (ODDS / f"season={books.season_of(slate_date)}" / f"slate_date={slate_date}").glob("observation=*"):
        m = re.search(r"observation=(\d{8}T\d{6})", d.name)
        f = d / "normalized_odds.jsonl"
        if not (m and f.is_file()):
            continue
        t = datetime.strptime(m.group(1), "%Y%m%dT%H%M%S").replace(tzinfo=timezone.utc)
        if t > now:
            continue
        q = pd.read_json(f, lines=True)
        if "market" in q:
            q = q[q.market.eq("player_shots_on_goal") & (pd.to_numeric(q.point) == LINE["strike"])
                  & q.outcome.isin(["Over", "Under"]) & q.bookmaker.ne("novig")]
            parts.append(q.assign(snap=t)[["snap", "description", "bookmaker", "outcome", "price"]])
    q = pd.concat(parts, ignore_index=True) if parts else pd.DataFrame()
    if q.empty:
        return {}
    w = q.pivot_table(index=["snap", "description", "bookmaker"], columns="outcome", values="price", aggfunc="last")
    if not {"Over", "Under"} <= set(w.columns):
        return {}
    w = w.dropna()
    w = w[[_p(u) + _p(o) <= HOLD_CAP for u, o in zip(w.Under, w.Over)]].reset_index()
    w = w[w.snap.eq(w.groupby("description").snap.transform("max"))].set_index(["description", "bookmaker"])
    pu = pd.Series([_p(u) / (_p(u) + _p(o)) for u, o in zip(w.Under, w.Over)], index=w.index)
    out = {}
    for name, v in pu.groupby(level="description").median().items():
        full, short = paper._model_keys(str(name))
        out.setdefault(full, float(v))
        out.setdefault("~" + short, float(v))
    return out


def _lookup(by_name: dict[str, float], description: str):
    full, short = paper._model_keys(" ".join(str(description).split()[:-2]))
    return by_name.get(full, by_name.get("~" + short))


SKIPPED_FIELDS = ["slate_date", "environment", "priced_at_utc", "event_id", "starts_ts", "market_id", "description", "outcome_id",
                  "side", "maker_price", "model_p", "model_edge", "opp_sa", "books_p_under", "v2_expected_sog",
                  *MEM_ROLE_FIELDS, "skip_reason"]


def line_orders(orders: pd.DataFrame) -> pd.DataFrame:
    return orders[orders.market_type.eq(LINE["market_type"]) & (pd.to_numeric(orders.strike) == LINE["strike"])
                  & orders.side.eq(LINE["side"]) & (pd.to_numeric(orders.margin).round(3) == MARGIN)]


def log_skipped(orders: pd.DataFrame, slate_date: str, env: str, now: datetime) -> None:
    """Append the line's skip-flagged orders to ``skipped.csv`` beside the ledger, so ``--reconcile`` can grade what each
    skip removed (operator 2026-12-08: "keep track of each steps contribution"). Nothing is sent for them."""
    if not len(orders) or "skip_reason" not in orders:
        return
    o = line_orders(orders)
    o = o[o.skip_reason.fillna("").ne("")]
    if not len(o):
        return
    o = o.assign(slate_date=slate_date, environment=env, priced_at_utc=now.isoformat().replace("+00:00", "Z"))
    path = ledger_path(slate_date).with_name("skipped.csv")
    path.parent.mkdir(parents=True, exist_ok=True)
    o.reindex(columns=SKIPPED_FIELDS).to_csv(path, mode="a", header=not path.is_file(), index=False)


def skipped_note(orders: pd.DataFrame) -> str:
    """'; skipped: 3 model against Under, 1 high shooter vs weak D' for the line's orders, or ''."""
    if not len(orders) or "skip_reason" not in orders:
        return ""
    o = line_orders(orders)
    c = o.skip_reason.fillna("").replace("", pd.NA).dropna().value_counts()
    return ("; skipped: " + ", ".join(f"{n} {r}" for r, n in c.items())) if len(c) else ""


def live_skips(orders: pd.DataFrame, opp_sa: dict[str, float], books_p: dict[str, float] | None = None,
               v2: dict[str, float] | None = None, mem: dict[str, float] | None = None,
               rules: tuple[str, ...] | None = None) -> list[str]:
    """The paper skip reason, else the live-only rules switched on (``LIVE_RULES_ON`` unless ``rules`` is given). The
    against-the-Under check uses SOG_MEM_ROLE where it has the player and the upload model otherwise. A missing model price,
    opponent figure, book quote or V2 figure skips nothing."""
    books_p, v2, mem = books_p or {}, v2 or {}, mem or {}
    rules = LIVE_RULES_ON if rules is None else rules
    vals = [v for k, v in opp_sa.items() if not k.startswith("~")]
    median = float(pd.Series(vals).median()) if vals else float("inf")
    out = []
    for desc, price, edge, reason in zip(orders.description, pd.to_numeric(orders.maker_price),
                                         pd.to_numeric(orders.model_edge), orders.skip_reason.fillna("")):
        full, short = paper._model_keys(" ".join(str(desc).split()[:-2]))
        sa = opp_sa.get(full, opp_sa.get("~" + short))
        lam_mr = mem.get(full, mem.get("~" + short))
        mr_edge = float(mem_role_under_p([lam_mr]).iloc[0]) - price if lam_mr is not None else None
        if reason:
            out.append(reason)
        elif SKIP_MEM_ROLE_AGAINST in rules and mr_edge is not None and mr_edge <= 0:
            out.append(SKIP_MEM_ROLE_AGAINST)
        elif SKIP_MODEL_AGAINST in rules and mr_edge is None and pd.notna(edge) and edge <= 0:
            out.append(SKIP_MODEL_AGAINST)
        elif SKIP_HIGH_VOLUME in rules and (lam := v2.get(full, v2.get("~" + short))) is not None and lam >= HIGH_VOLUME_SOG:
            out.append(SKIP_HIGH_VOLUME)
        elif SKIP_HIGH_SHOOTER_WEAK_D in rules and price < HIGH_SHOOTER_PRICE and sa is not None and sa >= median:
            out.append(SKIP_HIGH_SHOOTER_WEAK_D)
        elif (SKIP_BOOKS_LEAN_OVER in rules and (bp := books_p.get(full, books_p.get("~" + short))) is not None
              and bp < price + MARGIN - BOOKS_LEAN):
            out.append(SKIP_BOOKS_LEAN_OVER)
        else:
            out.append("")
    return out


def due_events(events: list[dict], now_ms: int, sent_events: set, *, send_at: float = SEND_AT_HOURS,
               min_lead: float = MIN_LEAD_HOURS) -> set:
    """Games whose order should go out now: starting within ``send_at`` hours but not within ``min_lead``, and not yet sent."""
    return {e["eventId"] for e in events if e["eventId"] not in sent_events
            and min_lead * 3600_000 <= int(e["startsTs"]) - now_ms <= send_at * 3600_000}


def _views(o: pd.DataFrame) -> pd.DataFrame:
    """The two model views beside the price: Under chance and edge (chance minus price), upload model and MEM_ROLE."""
    f = lambda c: pd.to_numeric(o.get(c, pd.Series(index=o.index, dtype=float)), errors="coerce")  # noqa: E731
    return pd.DataFrame({
        "team": o.get("team", pd.Series("", index=o.index)).fillna("").astype(str),
        "player": o.description.astype(str).str.replace(r" [\d.]+ SHOTS_ON_GOAL$", "", regex=True),
        "price": f("maker_price").round(3), "american": o.get("american", ""), "upload_p": f("model_p").round(3),
        "upload_edge": f("model_edge").round(3), "mem_role_p": f("mem_role_p").round(3), "mem_role_edge": f("mem_role_edge").round(3),
        "mem_role_sog": f("mem_role_expected_sog").round(2), "v2_sog": f("v2_expected_sog").round(2)}, index=o.index)


def team_codes(slate_date: str) -> dict[str, str]:
    """Player name key -> team code from the slate's names file; empty when none."""
    f = NAMES / f"names_{slate_date}.csv"
    if not f.is_file():
        return {}
    out = {}
    for name, team in pd.read_csv(f, usecols=["full_name", "team_code"]).drop_duplicates("full_name").itertuples(index=False):
        full, short = paper._model_keys(str(name))
        out.setdefault(full, str(team))
        out.setdefault("~" + short, str(team))
    return out


def _game_labels(orders: pd.DataFrame) -> dict:
    """event_id -> 'AAA vs BBB' from the teams of its priced players (operator 2026-12-10: lists by game, with teams)."""
    t = orders.get("team", pd.Series("", index=orders.index)).fillna("").astype(str)
    out = {}
    for ev, x in t.groupby(orders.event_id):
        teams = sorted({v for v in x if v})
        out[ev] = " vs ".join(teams) if teams else f"game {str(ev)[:8]}"
    return out


def review_order(pick: pd.DataFrame, orders: pd.DataFrame) -> pd.DataFrame:
    """The orders to send in review order (start, game, team, player); the review numbers follow this order."""
    if not len(pick):
        return pick
    labels = _game_labels(orders if len(orders) else pick)
    key = pick.assign(_game=pick.event_id.map(labels), _team=pick.get("team", pd.Series("", index=pick.index)).fillna(""))
    return pick.loc[key.sort_values(["starts_ts", "_game", "_team", "description"]).index]


def show_review(orders: pd.DataFrame, pick: pd.DataFrame, sent: pd.DataFrame | None = None) -> None:
    """The review list by game: each game's numbered orders to send, then its skipped orders and why, then any left out by
    the $25 game cap, all with the two model views. ``pick`` must be in ``review_order``."""
    lo = line_orders(orders) if len(orders) else orders
    labels = _game_labels(lo if len(lo) else pick)
    sent_ids = set(sent[sent.order_id.astype(str).ne("")].market_id) if sent is not None and len(sent) else set()
    num = pd.Series(range(1, len(pick) + 1), index=pick.index)
    events = list(dict.fromkeys(list(pick.event_id) + list(lo.event_id if len(lo) else [])))
    starts = {**dict(zip(lo.event_id, lo.starts_ts)), **dict(zip(pick.event_id, pick.starts_ts))} if len(lo) else dict(zip(pick.event_id, pick.starts_ts))
    for ev in sorted(events, key=lambda e: (starts.get(e, 0), labels.get(e, ""))):
        p = pick[pick.event_id.eq(ev)]
        g = lo[lo.event_id.eq(ev)] if len(lo) else lo
        reason = g.skip_reason.fillna("") if len(g) and "skip_reason" in g else pd.Series(dtype=str)
        k = g[reason.ne("")] if len(g) else g
        cut = g[reason.eq("") & ~g.market_id.isin(set(p.market_id)) & ~g.market_id.isin(sent_ids)] if len(g) else g
        start = pd.to_datetime(starts.get(ev, 0), unit="ms", utc=True).tz_convert(books.ET).strftime("%H:%M ET")
        print(f"\n== {labels.get(ev, ev)}  {start}  | to send {len(p)} (${p.stake_usd.sum() if len(p) else 0:.2f} of "
              f"${PER_GAME_USD:.0f}), skipped {len(k)}, over the game cap {len(cut)}")
        if len(p):
            v = _views(p)
            v["stake"] = p.stake_usd.round(2)
            v["models"] = ["both against" if a <= 0 and b <= 0 else ("disagree" if (a > 0) != (b > 0) else "")
                           for a, b in zip(v.upload_edge.fillna(1), v.mem_role_edge.fillna(1))]
            v.index = num[p.index]
            print(v.to_string())
        if len(k):
            print("   skipped:")
            print(_views(k).assign(reason=k.skip_reason.to_numpy()).sort_values(["team", "player"]).to_string(index=False))
        if len(cut):
            print("   over the game cap (not sent, not numbered):")
            print(_views(cut).sort_values(["team", "player"]).to_string(index=False))


def ask_review(pick: pd.DataFrame, answer: str) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Apply the operator's answer to the numbered list: 'yes' sends all, 'drop 2,3' all but those, anything else none.
    Returns (to send, declined)."""
    a = answer.strip().lower()
    if a == "yes":
        return pick, pick.iloc[0:0]
    m = re.fullmatch(r"drop\s+([\d,\s]+)", a)
    if m:
        nums = {int(x) for x in re.split(r"[,\s]+", m.group(1)) if x}
        keep = [i + 1 not in nums for i in range(len(pick))]
        return pick[keep], pick[[not k for k in keep]]
    return pick.iloc[0:0], pick


def refill_drops(orders: pd.DataFrame, go: pd.DataFrame, declined: pd.DataFrame, sent: pd.DataFrame, events: list[dict],
                 now: datetime) -> tuple[pd.DataFrame, pd.DataFrame]:
    """After a drop, offer the next orders the $25 game cap had cut, in the same order ``select`` would take them, and wait
    for yes / no / drop again (operator 2026-12-12, "Yes, refill drops"). Repeats while drops free room and orders remain.
    An answer later than ``REVIEW_STALE_SECONDS`` after pricing sends no refill (the kept orders still go).
    Returns (to send, declined)."""
    while True:
        held = pd.concat([x for x in (sent, go.assign(order_id="pending")) if len(x)], ignore_index=True)
        pool = orders[~orders.market_id.isin(set(declined.market_id) | set(go.market_id))
                      & orders.event_id.isin(set(declined.event_id))]
        extra = review_order(select(pool, held, cap=day_cap(events), per_game=game_share(events)), orders) if len(pool) else pool
        if not len(extra):
            return go, declined
        print(f"\nRefill: {len(extra)} order(s) the game cap had cut, now inside the room the drop freed.")
        show_review(orders, extra, held)
        answer = input(f"Send these {len(extra)} refill orders? yes / no / drop 2,3: ")
        if time.time() - now.timestamp() > REVIEW_STALE_SECONDS:
            print("Refill answer came after the price went stale; refill not sent.")
            return go, declined
        more, no = ask_review(extra, answer)
        go, declined = pd.concat([go, more]), pd.concat([declined, no])
        if not len(no) or not len(more):
            return go, declined


def log_declined(declined: pd.DataFrame, slate_date: str, env: str, now: datetime) -> None:
    if len(declined):
        log_skipped(declined.assign(skip_reason=SKIP_DECLINED), slate_date, env, now)


def review_and_pick(slate_date: str, events: list[dict], due: set, sent: pd.DataFrame, env: str
                    ) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, datetime]:
    """Price the due games, show the list and wait for the answer; re-price when the answer comes too late.
    Returns (orders as priced, to send, declined, priced time)."""
    while True:
        now = datetime.fromtimestamp(time.time(), timezone.utc)
        orders = current_orders(slate_date, events, now, only_events=due)
        pick = select(orders, sent, cap=day_cap(events), per_game=game_share(events)) if len(orders) else orders
        pick = review_order(pick, orders)
        print(f"{now.astimezone():%H:%M} {len(due)} game(s) due: {len(pick)} orders, "
              f"${pick.stake_usd.sum() if len(pick) else 0:.2f}{skipped_note(orders)}")
        if not len(pick):
            if len(orders):
                show_review(orders, pick, sent)
            return orders, pick, pick, now
        show_review(orders, pick, sent)
        answer = input(f"Send these {len(pick)} {env} orders? yes / no / drop 2,3: ")
        if time.time() - now.timestamp() > REVIEW_STALE_SECONDS:
            print(f"Answer came {int((time.time() - now.timestamp()) // 60)} min after pricing; re-pricing.")
            continue
        go, declined = ask_review(pick, answer)
        if len(go) and len(declined):
            go, declined = refill_drops(orders, go, declined, sent, events, now)
        late =pd.to_numeric(go.starts_ts) - time.time() * 1000 < MIN_LEAD_HOURS * 3600_000 if len(go) else []
        if len(go) and late.any():
            print(f"{int(late.sum())} order(s) now inside {MIN_LEAD_HOURS:.0f} hour of the start; not sent.")
            go = go[~late]
        return orders, go, declined, now


def send_orders(pick: pd.DataFrame, host: str, key: tuple, slate_date: str, env: str) -> bool:
    """Send each order and append it to the ledger. Returns False when the run must stop (connection lost after sending)."""
    path = ledger_path(slate_date)
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.is_file() and list(pd.read_csv(path, nrows=0).columns) != LEDGER_FIELDS:   # older file: add the new columns
        pd.read_csv(path, keep_default_na=False).reindex(columns=LEDGER_FIELDS).to_csv(path, index=False)
    for row in pick.itertuples(index=False):
        now_ms = int(time.time() * 1000)
        if int(row.starts_ts) - EXPIRE_BEFORE_START_MS - now_ms < 60_000:
            continue
        body = order_body(row, now_ms)
        status, order_id, error = send(host, key, body)
        rec = {**{k: getattr(row, k, "") for k in LEDGER_FIELDS}, "slate_date": slate_date, "environment": env,
               "sent_at_utc": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"), "ttl_ms": body["ttl"],
               "client_id": body["clientId"], "order_id": order_id, "http_status": status or "", "error": error}
        pd.DataFrame([rec]).to_csv(path, mode="a", header=not path.is_file(), index=False, columns=LEDGER_FIELDS)
        print(f"{row.description:40s} {row.maker_price:.3f} -> {order_id or error}")
        if error.startswith("TRANSPORT_UNKNOWN"):
            print("Connection lost after sending; stopping. Check open orders in the Novig app before running again.")
            return False
    return True


def approve_day(slate_date: str, env: str, host: str, dry_run: bool = False) -> int:
    """Morning approval: list the day's games, take one ``yes`` and the key, then send each game's orders when it is due."""
    events = slate_events(slate_date)
    now_ms = int(time.time() * 1000)
    later = sorted((e for e in events if int(e["startsTs"]) - now_ms > MIN_LEAD_HOURS * 3600_000), key=lambda e: e["startsTs"])
    sent = sent_today(slate_date, env)
    print(f"{env}, {slate_date}: {len(later)} games still to come. Line {LINE['market_type']} {LINE['strike']} {LINE['side']}, "
          f"margin {MARGIN * 100:.0f} point, ${PAYOUT_USD:.0f} payout per order, cap ${day_cap(events):.0f} for the day, "
          f"${game_share(events):.2f} per game ({len(events)} games) "
          f"(already sent ${pd.to_numeric(sent.stake_usd).sum() if len(sent) else 0:.2f}).")
    for e in later:
        start = datetime.fromtimestamp(int(e["startsTs"]) / 1000, timezone.utc)
        send_at = datetime.fromtimestamp(max(int(e["startsTs"]) / 1000 - SEND_AT_HOURS * 3600, now_ms / 1000), timezone.utc)
        print(f"  {start.astimezone():%H:%M} your time ({start.astimezone(books.ET):%H:%M ET})  {e.get('description', e['eventId'])}"
              f"   orders go out about {send_at.astimezone():%H:%M}")
    if not later or dry_run:
        return 0
    print("Prices are set from Novig's book when each game's orders go out; skip flags and the cap apply then. "
          "Each game's list waits here for your yes / no / drop at that time. "
          "Keep this window open; the Mac stays awake until the last game's orders are sent.")
    if input(f"Approve today's {env} orders on these terms? Type yes: ").strip() != "yes":
        print("Nothing approved.")
        return 0
    key = pasted_key()
    check_key(host, key)
    first = min(int(e["startsTs"]) - SEND_AT_HOURS * 3600_000 for e in later)
    print(f"Approved. Waiting; the first orders go out about "
          f"{datetime.fromtimestamp(max(first, time.time() * 1000) / 1000, timezone.utc).astimezone():%H:%M}. Leave this window open.")
    awake = subprocess.Popen(["caffeinate", "-i", "-w", str(os.getpid())])
    tried: set = set()   # games already priced once (sent, skip-flagged or over the cap): like the paper maker, one try each
    try:
        while True:
            now_ms = int(time.time() * 1000)
            now = datetime.fromtimestamp(now_ms / 1000, timezone.utc)
            sent = sent_today(slate_date, env)
            ok = sent[sent.order_id.astype(str).ne("")]
            # A game is done once tried in this run or its $25 is used (a restart tops up games sent under a smaller share).
            used = pd.to_numeric(ok.stake_usd).groupby(ok.event_id).sum() if len(ok) else pd.Series(dtype=float)
            done = tried | set(used[used >= game_share(events) - PAYOUT_USD * 0.05].index)
            room = day_cap(events) - float(pd.to_numeric(ok.stake_usd).sum() if len(ok) else 0)
            remaining = [e for e in later if int(e["startsTs"]) - now_ms >= MIN_LEAD_HOURS * 3600_000 and e["eventId"] not in done]
            if not remaining or room < PAYOUT_USD * 0.05:
                print(f"{now.astimezone():%H:%M} done for the day{' (cap reached)' if remaining else ''}; "
                      f"ledger {ledger_path(slate_date)}")
                return 0
            due = due_events(remaining, now_ms, done)
            if due:
                orders, pick, declined, priced = review_and_pick(slate_date, events, due, sent, env)
                log_skipped(orders, slate_date, env, priced)
                log_declined(declined, slate_date, env, priced)
                if len(pick):
                    if not send_orders(pick, host, key, slate_date, env):
                        return 1
                # a game with no priced market yet (no two-sided book) is tried again next poll while still due
                tried |= set(orders.event_id) if len(orders) else set()
            time.sleep(POLL_SECONDS)
    finally:
        del key
        awake.terminate()


def check_key(host: str, key: tuple) -> None:
    """Confirm the trading key with Novig before anything is sent: a signed read of the subaccount's orders (places nothing)."""
    r = requests.get(host + "/v3/orders", headers=novig_api.signed_headers(key[0], key[1], "GET", "/v3/orders"), timeout=30)
    if r.status_code != 200:
        try:
            code = r.json().get("code", "")
        except ValueError:
            code = ""
        raise SystemExit(f"Novig did not accept the trading key (HTTP {r.status_code} {code}). Nothing sent.")
    print(f"Trading key accepted by Novig (subaccount key ...{key[0][-4:]}).")


def maker_read_key() -> tuple[str, tuple]:
    """The maker subaccount's ID and its ``trading::read`` key from setup (backend/.env). Never the trading key."""
    from dotenv import dotenv_values
    from cryptography.hazmat.primitives.serialization import load_pem_private_key
    import base64
    v = dotenv_values(novig_api.ENV_FILE)
    sub, key_id, pem = (v.get(k) for k in ("NOVIG_MAKER_SUBACCOUNT_ID", "NOVIG_MAKER_READ_KEY_ID", "NOVIG_MAKER_READ_PRIVATE_KEY_B64"))
    if not (sub and key_id and pem):
        raise SystemExit("No maker read key in backend/.env (setup_novig_maker_account.py writes it).")
    return sub, (key_id, load_pem_private_key(base64.b64decode(pem), None))


FILLS_LIMIT = 500
RESULT_FIELDS = ["filled_contracts", "fill_count", "first_fill_utc", "cost_usd", "status", "settled_value", "return_usd",
                 "profit_usd"]
HIGH_SHOOTER_PRICE = 0.5   # Under priced below this = a high shooter (P2.115 watch, operator 2026-12-07)


def fetch_fills(key: tuple) -> pd.DataFrame:
    """The maker subaccount's fills (``GET /v3/portfolio/fills``, its read key; newest first). qty is contracts, cost dollars."""
    items = novig_api.get("/v3/portfolio/fills", {"limit": FILLS_LIMIT}, key=key).get("items", [])
    if len(items) >= FILLS_LIMIT:
        print(f"Warning: {len(items)} fills returned, the page limit; older fills may be missing.")
    f = pd.DataFrame(items, columns=["fillId", "orderId", "qty", "cost", "ts"] if not items else None)
    f["qty"] = pd.to_numeric(f.qty)
    f["cost"] = pd.to_numeric(f.cost)
    return f


def outcome_status(market_ids, lookup=None) -> dict:
    """Settled status per outcome: WIN, LOSS or a void's settled value; None while unsettled. Saved market history first, then
    a read-only ``/v3/history/markets/{id}`` lookup (general read key) for markets not in it; nothing is written there."""
    status: dict = {}
    hist = books.OUT / "market_history" / "markets.csv"
    have = set()
    if hist.is_file():
        h = pd.read_csv(hist)
        h = h[h.market_id.isin(set(market_ids))]
        have = set(h.market_id)
        for row in h.itertuples():
            for o in json.loads(row.outcomes):
                status[o["outcome_id"]] = o["status"]
    lookup = lookup or (lambda market_id: novig_api.get(f"/v3/history/markets/{market_id}"))
    for market_id in sorted(set(market_ids) - have):
        m = lookup(market_id)
        for o in m.get("outcomes") or []:
            status[o.get("outcomeId")] = o.get("status") if m.get("status") == "SETTLED" else None
    return status


def grade(orders: pd.DataFrame, fills: pd.DataFrame, status: dict) -> pd.DataFrame:
    """One row per accepted order: what filled (Novig's fills), what it cost, how it settled, and the profit (settled only)."""
    o = orders[orders.order_id.astype(str).ne("")].copy()
    for c in ("maker_price", "stake_usd", "contracts", "payout_usd"):
        o[c] = pd.to_numeric(o[c])
    g = fills.assign(fill_utc=pd.to_datetime(fills.ts, unit="ms", utc=True)).groupby("orderId").agg(
        filled_contracts=("qty", "sum"), fill_count=("qty", "size"), first_fill_utc=("fill_utc", "min"), cost_usd=("cost", "sum"))
    o = o.join(g, on="order_id")
    o["filled_contracts"] = o.filled_contracts.fillna(0)
    o["fill_count"] = o.fill_count.fillna(0).astype(int)
    o["cost_usd"] = o.cost_usd.fillna(0.0).round(4)
    o["first_fill_utc"] = o.first_fill_utc.map(lambda t: t.isoformat().replace("+00:00", "Z") if pd.notna(t) else "")
    o["status"] = o.outcome_id.map(status)
    o["settled_value"] = o.status.map(paper.settled_value)
    o["return_usd"] = (o.filled_contracts / 100 * o.settled_value).round(4)
    o["profit_usd"] = (o.return_usd - o.cost_usd).where(o.settled_value.notna()).round(4)
    o.loc[o.filled_contracts.eq(0), ["return_usd", "profit_usd"]] = 0.0
    return o[[c for c in LEDGER_FIELDS if c in o] + RESULT_FIELDS]


def summarize(graded: pd.DataFrame) -> pd.DataFrame:
    """Per slate and running: orders, fills, stake, profit and ROI on settled fills, high shooters (Under < .50) apart."""
    rows = []
    for slate, x in graded.groupby("slate_date"):
        f = x[x.filled_contracts > 0]
        done = f[f.profit_usd.notna()]
        hs = done[done.maker_price < HIGH_SHOOTER_PRICE]
        rows.append({"slate_date": slate, "orders": len(x), "filled": len(f), "fill_rate": round(len(f) / len(x), 3) if len(x) else 0,
                     "unsettled_fills": len(f) - len(done), "staked_usd": round(done.cost_usd.sum(), 2),
                     "profit_usd": round(done.profit_usd.sum(), 2), "won": int(done.status.eq("WIN").sum()),
                     "lost": int(done.status.eq("LOSS").sum()), "void": int((~done.status.isin(["WIN", "LOSS"])).sum()),
                     "high_shooter_fills": len(hs), "high_shooter_won": int(hs.status.eq("WIN").sum()),
                     "high_shooter_profit_usd": round(hs.profit_usd.sum(), 2)})
    s = pd.DataFrame(rows)
    if len(s):
        s["roi"] = (s.profit_usd / s.staked_usd.where(s.staked_usd > 0)).round(4)
        s["running_staked_usd"] = s.staked_usd.cumsum().round(2)
        s["running_profit_usd"] = s.profit_usd.cumsum().round(2)
        s["running_roi"] = (s.running_profit_usd / s.running_staked_usd.where(s.running_staked_usd > 0)).round(4)
    return s


def rule_rows(graded: pd.DataFrame, skipped: pd.DataFrame) -> pd.DataFrame:
    """Each step's contribution per slate: the sent orders (actual fills) and each skip's orders, all on outcome vs price and
    on 'had every order filled' profit at the $10 payout, so a skip is judged by what it removed."""
    def one(x, group, slate):
        x = x[x.status.isin(["WIN", "LOSS"])]
        won = x.status.eq("WIN")
        price = pd.to_numeric(x.maker_price)
        row = {"slate_date": slate, "group": group, "orders": len(x), "won": int(won.sum()),
               "avg_price": round(price.mean(), 3) if len(x) else None,
               "won_minus_price": round((won.astype(float) - price).mean(), 3) if len(x) else None,
               "all_filled_profit_usd": round(float((PAYOUT_USD * won - price * PAYOUT_USD).sum()), 2)}
        if "filled_contracts" in x:
            f = x[pd.to_numeric(x.filled_contracts) > 0]
            row.update(fills=len(f), fills_won=int(f.status.eq("WIN").sum()), fill_profit_usd=round(pd.to_numeric(f.profit_usd).sum(), 2))
        return row
    rows = []
    for slate in sorted(set(graded.get("slate_date", pd.Series(dtype=str)).astype(str)) | set(skipped.get("slate_date", pd.Series(dtype=str)).astype(str))):
        g = graded[graded.slate_date.astype(str).eq(slate)] if len(graded) else graded
        if len(g):
            rows.append(one(g, "sent", slate))
        k = skipped[skipped.slate_date.astype(str).eq(slate)] if len(skipped) else skipped
        for reason, x in (k.groupby("skip_reason") if len(k) else []):
            rows.append(one(x, f"skipped: {reason}", slate))
    return pd.DataFrame(rows)


def reconcile(slates: list[str] | None = None, *, env: str = "live", fills: pd.DataFrame | None = None, lookup=None) -> pd.DataFrame:
    """Grade each slate's live ledger against Novig's fills and settlements (read keys only; sends nothing). Writes
    ``graded.csv`` beside each slate's ``orders.csv`` and ``summary.csv`` per season (rebuilt from every graded slate)."""
    have = sorted(p.parent.name.split("=", 1)[1] for p in OUT.glob("season=*/slate_date=*/orders.csv"))
    slates = [d for d in have if slates is None or d in slates]
    if not slates:
        return pd.DataFrame()
    if fills is None:
        fills = fetch_fills(maker_read_key()[1])
    for slate in slates:
        orders = sent_today(slate, env)
        if not len(orders):
            continue
        accepted = orders[orders.order_id.astype(str).ne("")]
        graded = grade(orders, fills, outcome_status(accepted.market_id.unique(), lookup))
        graded.to_csv(ledger_path(slate).with_name("graded.csv"), index=False)
        sk_path = ledger_path(slate).with_name("skipped.csv")
        if sk_path.is_file():
            sk = pd.read_csv(sk_path, keep_default_na=False, na_values=[""])
            sk = sk[sk.environment.eq(env)].drop_duplicates("outcome_id", keep="first")   # first pricing is the one that counted
            sk["status"] = sk.outcome_id.map(outcome_status(sk.market_id.unique(), lookup))
            sk.to_csv(sk_path.with_name("skipped_graded.csv"), index=False)
    out = []
    for season_dir in sorted(OUT.glob("season=*")):
        parts = [pd.read_csv(p, keep_default_na=False, na_values=[""]) for p in sorted(season_dir.glob("slate_date=*/graded.csv"))]
        if parts:
            g_all = pd.concat(parts, ignore_index=True)
            s = summarize(g_all)
            s.to_csv(season_dir / "summary.csv", index=False)
            out.append(s)
            sk = [pd.read_csv(p, keep_default_na=False, na_values=[""]) for p in sorted(season_dir.glob("slate_date=*/skipped_graded.csv"))]
            rule_rows(g_all, pd.concat(sk, ignore_index=True) if sk else pd.DataFrame()).to_csv(season_dir / "rules.csv", index=False)
    return pd.concat(out, ignore_index=True) if out else pd.DataFrame()


def balance(host: str = LIVE_HOST) -> dict:
    """The maker subaccount's cash and open positions, read with its trading::read key from setup (moves nothing).
    Novig documents one ``balance`` figure per subaccount, not split into free and held by resting orders."""
    sub, key = maker_read_key()
    out = {}
    for name, path in (("balance", f"/v3/account/subaccounts/{sub}/balance"), ("positions", "/v3/account/positions")):
        r = requests.get(host + path, headers=novig_api.signed_headers(key[0], key[1], "GET", path), timeout=30)
        r.raise_for_status()
        out[name] = r.json()
    return {"balance_usd": float(out["balance"]["balance"]), "open_positions": len(out["positions"].get("positions", []))}


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--slate-date", default=None, help="ET slate date (default today)")
    ap.add_argument("--dry-run", action="store_true", help="list the orders only; no key, nothing sent")
    ap.add_argument("--paper", action="store_true", help="Novig's paper exchange instead of live")
    ap.add_argument("--approve-day", action="store_true", help="approve the day now; each game's orders go out ~4.5h before it")
    ap.add_argument("--check-key", action="store_true", help="only confirm the trading key with Novig; sends nothing")
    ap.add_argument("--balance", action="store_true", help="subaccount cash and open positions (read key; sends nothing)")
    ap.add_argument("--reconcile", action="store_true", help="grade sent orders on Novig's fills and settlements, running totals "
                    "(read keys; sends nothing); every slate, or --slate-date if given")
    a = ap.parse_args()
    if a.reconcile:
        s = reconcile([a.slate_date] if a.slate_date else None, env="paper" if a.paper else "live")
        if not len(s):
            print("No ledger to reconcile.")
            return 0
        cols = ["slate_date", "orders", "filled", "unsettled_fills", "won", "lost", "void", "staked_usd", "profit_usd", "roi",
                "high_shooter_fills", "high_shooter_won", "high_shooter_profit_usd", "running_profit_usd", "running_roi"]
        print(s[cols].to_string(index=False))
        for rules in sorted(OUT.glob("season=*/rules.csv")):
            r = pd.read_csv(rules)
            if len(r):
                print("\nEach step (sent = actual fills; skips graded on outcome vs price, as if every order filled):")
                tot = r.groupby("group")[["orders", "won", "all_filled_profit_usd"]].sum()
                tot["won_pct"] = (tot.won / tot.orders.where(tot.orders > 0)).round(3)
                print(tot.to_string())
        print(f"Ledger {OUT}/season=*/summary.csv, rules.csv, and graded.csv / skipped_graded.csv per slate.")
        return 0
    a.slate_date = a.slate_date or datetime.now(books.ET).strftime("%Y-%m-%d")
    if a.balance:
        b = balance()
        print(f"Maker subaccount: ${b['balance_usd']:.2f} cash, {b['open_positions']} open positions (Novig, live).")
        return 0
    env = "paper" if a.paper else "live"
    host = PAPER_HOST if a.paper else LIVE_HOST
    if a.check_key:
        check_key(host, pasted_key())
        return 0
    if a.approve_day:
        return approve_day(a.slate_date, env, host, dry_run=a.dry_run)
    now = datetime.now(timezone.utc)
    events = slate_events(a.slate_date)
    orders = current_orders(a.slate_date, events, now)
    sent = sent_today(a.slate_date, env)
    pick = select(orders, sent, cap=day_cap(events), per_game=game_share(events)) if len(orders) else orders
    run = orders.watch_run.iloc[0] if len(orders) else ""
    print(f"{env}: {len(pick)} orders, staked ${pick.stake_usd.sum() if len(pick) else 0:.2f} "
          f"(already sent today ${pd.to_numeric(sent.stake_usd).sum() if len(sent) else 0:.2f}, cap ${day_cap(events):.0f}, "
          f"${game_share(events):.2f} per game); input watch {run or 'none'}{skipped_note(orders)}")
    if not len(pick):
        return 0
    pick = review_order(pick, orders)
    show_review(orders, pick, sent)
    if a.dry_run:
        return 0
    go, declined = ask_review(pick, input(f"Send these {len(pick)} {env} orders? yes / no / drop 2,3: "))
    if not len(go):
        print("Nothing sent.")
        return 0
    key = pasted_key()
    check_key(host, key)
    log_skipped(orders, a.slate_date, env, now)
    log_declined(declined, a.slate_date, env, now)
    send_orders(go, host, key, a.slate_date, env)
    del key
    print(f"Ledger {ledger_path(a.slate_date)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
