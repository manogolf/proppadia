#!/usr/bin/env python3
"""Operator-run live maker on Novig, one line (NHL Backlog P2.116; real money, run by the operator only).

Operator 2026-12-03: "Instead of paper trading, let's set up a live trading." Answers: a script the operator runs with their
own trading key pasted at run time, and one line at $10 orders with a $100-a-day cap. The line is SOG 2.5 Under, the one
positive in the replay (+4.0%, SE 3.2), the paper ledger (+5.1%) and real makers' last three weeks (+8.3%, SE 4.8).

Orders follow the paper maker exactly (``novig_paper_maker.build_orders``: fair = midpoint of the best bids, dust levels
ignored, spread at most 6 points, games starting 1-6 hours out, margin 1 point, rounded down to Novig's grid) and its skip
flags (input watch: unexplained gap). Each order is post-only (``tif`` PO) and expires at puck drop (``ttl``), so it can
only rest and never takes. Nothing is sent until the operator types ``yes`` after seeing the list.

The trading key is given at run time (a path to your .pem, or pasted with echo off), held in memory only, and never
written to disk, ``backend/.env``, logs or the ledger. Its ID comes from ``setup_novig_maker_account.py`` (backend/.env). The pipeline never runs this script.

    ./bin/python backend/nhl/scripts/novig_live_maker.py --dry-run      # list today's orders; no key, nothing sent
    ./bin/python backend/nhl/scripts/novig_live_maker.py --paper        # Novig's paper exchange (paper key)
    ./bin/python backend/nhl/scripts/novig_live_maker.py                # live

Ledger: ``artifacts/operational/nhl/novig/live_maker/season=<s>/slate_date=<d>/orders.csv`` (one row per order sent, with
Novig's order ID or the refusal). Fills and results need a read key on the trading subaccount (not built yet).
"""
from __future__ import annotations

import argparse
import json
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
from backend.nhl.scripts import collect_nhl_novig_books as books  # noqa: E402

LIVE_HOST, PAPER_HOST = "https://api.novig.com", "https://api.paper.novig.com"
LINE = {"market_type": "SHOTS_ON_GOAL", "strike": 2.5, "side": "Under"}
MARGIN = 0.01
PAYOUT_USD = 10.0          # $10 payout per order = 1,000 contracts
DAILY_CAP_USD = 100.0      # most staked (price x payout) per slate, counting orders already sent
OUT = books.OUT / "live_maker"
LEDGER_FIELDS = ["slate_date", "environment", "sent_at_utc", "event_id", "starts_ts", "market_id", "description", "outcome_id",
                 "side", "best_bid_over", "best_bid_under", "fair_over", "margin", "maker_price", "american", "contracts",
                 "payout_usd", "stake_usd", "ttl_ms", "watch_run", "client_id", "order_id", "http_status", "error"]


def ledger_path(slate_date: str) -> Path:
    return OUT / f"season={books.season_of(slate_date)}" / f"slate_date={slate_date}" / "orders.csv"


def sent_today(slate_date: str, environment: str) -> pd.DataFrame:
    p = ledger_path(slate_date)
    if not p.is_file():
        return pd.DataFrame(columns=LEDGER_FIELDS)
    d = pd.read_csv(p, keep_default_na=False)
    return d[d.environment.eq(environment)]


def select(orders: pd.DataFrame, sent: pd.DataFrame, *, payout: float = PAYOUT_USD, cap: float = DAILY_CAP_USD) -> pd.DataFrame:
    """The line's orders not yet sent, skip-flagged ones dropped, earliest games first, within the day's cap."""
    o = orders[orders.market_type.eq(LINE["market_type"]) & (pd.to_numeric(orders.strike) == LINE["strike"])
               & orders.side.eq(LINE["side"]) & (pd.to_numeric(orders.margin).round(3) == MARGIN)]
    if "skip_reason" in o:
        o = o[o.skip_reason.fillna("").eq("")]
    sent_ok = sent[sent.order_id.astype(str).ne("")]
    o = o[~o.market_id.isin(set(sent_ok.market_id))].sort_values(["starts_ts", "market_id"]).copy()
    o["contracts"] = int(round(payout * 100))
    o["payout_usd"] = payout
    o["stake_usd"] = (o.maker_price * payout).round(2)
    room = cap - float(pd.to_numeric(sent_ok.get("stake_usd", pd.Series(dtype=float))).sum())
    return o[o.stake_usd.cumsum() <= room + 1e-9]


def order_body(row, now_ms: int) -> dict:
    """Post-only buy of our side at our price, expiring at puck drop."""
    return {"clientId": str(uuid.uuid4()), "outcomeId": row.outcome_id, "price": f"{row.maker_price:.3f}",
            "qty": int(row.contracts), "tif": "PO", "ttl": int(row.starts_ts) - now_ms}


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
    where = input("Path to the trading .pem file, or press Enter to paste the key: ").strip().strip("'\"")
    pem = Path(where).expanduser().read_bytes() if where else rk.pasted_key_pem()
    return key_id, load_pem_private_key(pem, None)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--slate-date", default=datetime.now(books.ET).strftime("%Y-%m-%d"))
    ap.add_argument("--dry-run", action="store_true", help="list the orders only; no key, nothing sent")
    ap.add_argument("--paper", action="store_true", help="Novig's paper exchange instead of live")
    a = ap.parse_args()
    env = "paper" if a.paper else "live"
    now = datetime.now(timezone.utc)
    events = books.paged("/v3/public/catalog/events", {"league": "NHL", "limit": 500})
    markets = books.paged("/v3/public/catalog/markets", {"league": "NHL", "limit": 5000})
    lo, hi = books.slate_window(a.slate_date)
    slate = {e["eventId"] for e in events if lo <= int(e.get("startsTs") or 0) < hi}
    rows = []
    for m in markets:
        if m.get("eventId") in slate and m.get("marketType") == LINE["market_type"] and float(m.get("strike") or 0) == LINE["strike"]:
            book = books.get(f"{books.API}/v3/public/catalog/markets/{m['marketId']}/book", {"depth": books.BOOK_DEPTH}).json()
            rows += books.book_rows(m, book, now.isoformat().replace("+00:00", "Z"))
            time.sleep(books.PAUSE_SECONDS)
    orders = paper.build_orders(pd.DataFrame(rows), events, slate_date=a.slate_date, posted_at=now, observation="live", already=set())
    run = ""
    if len(orders):
        run, role, unexplained = paper.watch_flags(books.OUT.parent / "input_watch", a.slate_date, now)
        orders["watch_run"], orders["skip_reason"] = run, paper.skip_reasons(orders, role, unexplained)
    sent = sent_today(a.slate_date, env)
    pick = select(orders, sent) if len(orders) else orders
    print(f"{env}: {len(pick)} orders, staked ${pick.stake_usd.sum() if len(pick) else 0:.2f} "
          f"(already sent today ${pd.to_numeric(sent.stake_usd).sum() if len(sent) else 0:.2f}, cap ${DAILY_CAP_USD:.0f}); input watch {run or 'none'}")
    if not len(pick):
        return 0
    show = pick.assign(start=pd.to_datetime(pick.starts_ts, unit="ms", utc=True).dt.tz_convert(books.ET).dt.strftime("%H:%M ET"))
    print(show[["start", "description", "side", "fair_over", "maker_price", "american", "stake_usd"]].to_string(index=False))
    if a.dry_run:
        return 0
    if input(f"Send these {len(pick)} {env} orders? Type yes: ").strip() != "yes":
        print("Nothing sent.")
        return 0
    key = pasted_key()
    host = PAPER_HOST if a.paper else LIVE_HOST
    path = ledger_path(a.slate_date)
    path.parent.mkdir(parents=True, exist_ok=True)
    out = []
    for row in pick.itertuples(index=False):
        now_ms = int(time.time() * 1000)
        if int(row.starts_ts) - now_ms < 60_000:
            continue
        body = order_body(row, now_ms)
        status, order_id, error = send(host, key, body)
        rec = {**{k: getattr(row, k, "") for k in LEDGER_FIELDS}, "slate_date": a.slate_date, "environment": env,
               "sent_at_utc": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"), "ttl_ms": body["ttl"],
               "client_id": body["clientId"], "order_id": order_id, "http_status": status or "", "error": error}
        out.append(rec)
        pd.concat([sent_today(a.slate_date, env).iloc[0:0], pd.DataFrame([rec])]).to_csv(
            path, mode="a", header=not path.is_file(), index=False, columns=LEDGER_FIELDS)
        print(f"{row.description:40s} {row.maker_price:.3f} -> {order_id or error}")
        if error.startswith("TRANSPORT_UNKNOWN"):
            print("Connection lost after sending; stopping. Check open orders in the Novig app before running again.")
            break
    del key
    print(f"Sent {sum(1 for r in out if r['order_id'])} of {len(out)}; ledger {path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
