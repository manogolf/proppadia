"""Trial collection of Novig NHL market lists, order books and daily trades (NHL Backlog P2.65).

Operator 2026-11-22 ("Yes, start capturing"): test whether the side Novig money leans to
-- the larger resting stack, or the side takers buy -- wins more often than its price says.
Public data only, no API key:

- Market list: ``GET https://api.novig.com/v3/public/catalog/markets?league=NHL`` (every open
  NHL market: player and line in ``description``, ``marketType``, ``strike``, event, outcomes
  with best bid and size, last price, volume, open interest). Saved raw each run; it is also the
  only map from a ``marketId`` to its player and line for the trade files below.
- Events: ``/v3/public/catalog/events?league=NHL`` (teams and start times).
- Order books: ``/v3/public/catalog/markets/{id}/book?depth=20`` for the slate's markets of the
  types in ``BOOK_TYPES`` (the lanes we model; anytime goals, PLAYER_GOALS 0.5 only, from 2026-11-27). Each resting order: price (probability) and qty
  in contracts; a winning contract pays 1 cent, so qty 35000 is a $350 payout.
- Daily trades: ``https://data.novig.com/reporting/trade-data/<date>/trades.csv`` (every executed
  trade, one TAKER row and one MAKER row per side, published about 5 a.m. Eastern the next day;
  about 200 MB a day for all sports). Streamed and filtered to NHL single-outcome trades; the
  raw file is not kept. Days from ``TRADES_FIRST_DATE`` that are published and not yet saved are
  fetched, at most ``TRADES_MAX_DAYS`` per run. Days before the first market-list capture cannot
  be mapped to players without an API key (history endpoint), so they are not fetched.
- Market history (operator 2026-11-26): with trades on, each run looks up, with the read-only key,
  every ``HISTORY_TYPES`` market (``BOOK_TYPES`` and, from 2026-12-01, ASSISTS) traded on the last ``HISTORY_DAYS`` trade days (to yesterday) that is
  not yet saved and not in the current open-market list (``backfill_nhl_novig_history.update_history``:
  player, line, event and settled result into ``market_history/``; only SETTLED markets are saved,
  others are retried). About 700 lookups after a full slate, a few minutes.

Requests: ordinary retry (3 attempts with backoff; a 429 waits for its Retry-After), books
``PAUSE_SECONDS`` apart. Read-only: no database access, no model input, nothing reads it during
the trial. Runs as a non-blocking step of each scheduled daily run and of the late lineup watch
until ``TRIAL_END``:

    ./bin/python backend/nhl/scripts/collect_nhl_novig_books.py [--slate-date YYYY-MM-DD] [--no-trades]

Output under ``artifacts/operational/nhl/novig/``:
``season=<s>/slate_date=<d>/observation=<utc>/`` with ``markets.json.gz``, ``events.json``,
``books.csv.gz`` (one row per resting order) and ``observation_summary.json``; and
``trades/date=<d>/nhl_trades.csv.gz`` with ``trades_summary.json``.
"""
from __future__ import annotations

import argparse
import csv
import gzip
import json
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import pandas as pd
import requests

ROOT = Path(__file__).resolve().parents[3]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
from backend.nhl import novig_paper_maker as paper  # noqa: E402
API = "https://api.novig.com"
DATA = "https://data.novig.com/reporting/trade-data"
OUT = ROOT / "artifacts/operational/nhl/novig"
SCHEMA = "NHL_NOVIG_BOOKS_TRIAL_V1"
TRIAL_END = "2026-12-31"
TRADES_FIRST_DATE = "2026-11-22"   # first market-list capture; earlier trades cannot be mapped without a key
TRADES_MAX_DAYS = 3
HISTORY_DAYS = 7      # market history lookups cover trade days from 7 days back to yesterday (P2.65)
ATTEMPTS = 3
PAUSE_SECONDS = 0.25
BOOK_DEPTH = 20
BOOK_TYPES = {"SHOTS_ON_GOAL", "POINTS", "SAVES", "MONEY", "TOTAL", "SPREAD", "PLAYER_GOALS"}
HISTORY_TYPES = BOOK_TYPES | {"ASSISTS"}   # results looked up daily; assists has no books or paper lane (2026-12-01)
BOOK_STRIKES = {"PLAYER_GOALS": {0.5}}   # anytime goal only (operator 2026-11-26: paper maker lane)
HEADERS = {"User-Agent": "proppadia-research/1.0"}
ET = ZoneInfo("America/New_York")


def season_of(day: str) -> int:
    return int(day[:4]) if int(day[5:7]) >= 9 else int(day[:4]) - 1


def get(url: str, params: dict | None = None, stream: bool = False) -> requests.Response:
    error = None
    for attempt in range(ATTEMPTS):
        try:
            response = requests.get(url, params=params, headers=HEADERS, timeout=60, stream=stream)
            if response.status_code == 429:
                time.sleep(min(float(response.headers.get("Retry-After", 5 * (attempt + 1))), 60))
                error = requests.HTTPError("429")
                continue
            response.raise_for_status()
            return response
        except requests.RequestException as exc:  # ordinary retry with backoff
            error = exc
            time.sleep(5 * (attempt + 1))
    raise RuntimeError(f"NOVIG_FETCH_FAILED:{type(error).__name__}")


def paged(path: str, params: dict) -> list[dict]:
    items, after = [], None
    while True:
        page = get(API + path, {**params, **({"after": after} if after else {})}).json()
        items += page.get("items") or []
        after = page.get("next")
        if not after or not page.get("items"):
            return items


def slate_window(day: str) -> tuple[int, int]:
    """Event starts from 06:00 Eastern on the slate date to 06:00 the next day, in milliseconds."""
    start = datetime.fromisoformat(day).replace(hour=6, tzinfo=ET)
    return int(start.timestamp() * 1000), int((start + timedelta(days=1)).timestamp() * 1000)


def book_rows(market: dict, book: dict, fetched_at: str) -> list[dict]:
    names = {o["outcomeId"]: o.get("name") for o in market.get("outcomes") or []}
    rows = []
    for outcome_id, orders in (book.get("orders") or {}).items():
        for level, order in enumerate(orders, start=1):
            rows.append({"fetched_at_utc": fetched_at, "market_id": market["marketId"], "event_id": market.get("eventId"),
                         "description": market.get("description"), "market_type": market.get("marketType"),
                         "strike": market.get("strike"), "outcome_id": outcome_id, "outcome": names.get(outcome_id),
                         "level": level, "price": order.get("price"), "qty": order.get("qty"),
                         "order_id": order.get("orderId"), "seq": book.get("seq")})
    return rows


def save_trades(day: str, root: Path) -> dict:
    """Stream one day's trade file and keep NHL single-outcome rows."""
    folder = root / "trades" / f"date={day}"
    response = get(f"{DATA}/{day}/trades.csv", stream=True)
    # iter_lines decodes any transfer compression; reading response.raw directly failed (closed file, 2026-11-22).
    reader = csv.DictReader(response.iter_lines(decode_unicode=True))
    folder.mkdir(parents=True, exist_ok=True)
    kept = total = 0
    tmp = folder / "nhl_trades.csv.gz.partial"
    with gzip.open(tmp, "wt", newline="") as handle:
        writer = None
        for row in reader:
            total += 1
            if row.get("league") != "NHL" or row.get("tradeType") != "STRAIGHT":
                continue
            if writer is None:
                writer = csv.DictWriter(handle, fieldnames=list(row.keys()))
                writer.writeheader()
            writer.writerow(row)
            kept += 1
        if writer is None and reader.fieldnames:   # no NHL rows that day: keep the header so readers see an empty table
            csv.DictWriter(handle, fieldnames=reader.fieldnames).writeheader()
    tmp.rename(folder / "nhl_trades.csv.gz")
    summary = {"date": day, "source": f"{DATA}/{day}/trades.csv", "rows_read": total, "nhl_straight_rows": kept,
               "saved_at_utc": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")}
    (folder / "trades_summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    return summary


def pending_trade_days(root: Path, today: str) -> list[str]:
    published = get(f"{DATA}/index.json").json().get("dates") or []
    have = {p.name.split("=", 1)[1] for p in (root / "trades").glob("date=*") if (p / "nhl_trades.csv.gz").is_file()}
    return [d for d in sorted(published) if TRADES_FIRST_DATE <= d < today and d not in have][:TRADES_MAX_DAYS]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--slate-date", default=datetime.now(ET).strftime("%Y-%m-%d"))
    parser.add_argument("--output-root", type=Path, default=OUT)
    parser.add_argument("--no-trades", action="store_true", help="skip the daily trade files")
    args = parser.parse_args()
    day = args.slate_date
    if day > TRIAL_END:
        print(f"NHL_NOVIG_BOOKS=SKIPPED_TRIAL_ENDED end={TRIAL_END}")
        return 0
    fetched = datetime.now(timezone.utc)
    stamp = fetched.isoformat().replace("+00:00", "Z")
    markets = paged("/v3/public/catalog/markets", {"league": "NHL", "limit": 5000})
    events = paged("/v3/public/catalog/events", {"league": "NHL", "limit": 500})
    lo, hi = slate_window(day)
    slate_events = {e["eventId"] for e in events if lo <= int(e.get("startsTs") or 0) < hi}
    targets = [m for m in markets if m.get("eventId") in slate_events and m.get("marketType") in BOOK_TYPES
               and (m.get("marketType") not in BOOK_STRIKES or float(m.get("strike") or 0) in BOOK_STRIKES[m["marketType"]])]
    rows, failed = [], {}
    for i, market in enumerate(targets):
        if i:
            time.sleep(PAUSE_SECONDS)
        try:
            book = get(f"{API}/v3/public/catalog/markets/{market['marketId']}/book", {"depth": BOOK_DEPTH}).json()
        except (RuntimeError, ValueError) as exc:
            failed[market["marketId"]] = str(exc)[:120]
            continue
        rows += book_rows(market, book, datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"))
    out = args.output_root / f"season={season_of(day)}" / f"slate_date={day}" / f"observation={fetched.strftime('%Y%m%dT%H%M%SZ')}"
    out.mkdir(parents=True, exist_ok=False)
    with gzip.open(out / "markets.json.gz", "wt") as handle:
        json.dump(markets, handle)
    (out / "events.json").write_text(json.dumps(events, indent=1) + "\n")
    books = pd.DataFrame(rows)
    books.to_csv(out / "books.csv.gz", index=False)
    summary = {
        "schema_version": SCHEMA, "slate_date": day, "fetched_at_utc": stamp, "source": API + "/v3/public/catalog",
        "nhl_markets_listed": len(markets), "nhl_events_listed": len(events), "slate_events": len(slate_events),
        "book_markets_requested": len(targets), "book_markets_fetched": len(targets) - len(failed),
        "book_orders": int(len(books)), "book_markets_by_type": pd.Series([m["marketType"] for m in targets]).value_counts().to_dict() if targets else {},
        "failed": dict(list(failed.items())[:20]), "failed_count": len(failed),
        "database_writes": 0, "trial_end": TRIAL_END,
    }
    summary["status"] = ("NO_SLATE_EVENTS" if not slate_events else "COMPLETE" if not failed else "PARTIAL")
    trades = []
    if not args.no_trades:
        try:
            for trade_day in pending_trade_days(args.output_root, datetime.now(ET).strftime("%Y-%m-%d")):
                trades.append(save_trades(trade_day, args.output_root))
        except (RuntimeError, OSError, csv.Error) as exc:
            summary["trades_error"] = str(exc)[:200]
    summary["trades_saved"] = [{k: t[k] for k in ("date", "nhl_straight_rows")} for t in trades]
    try:   # paper maker ledger (P2.65): post for games 1-6h out; grade slates whose trade file is saved
        summary["paper_maker"] = paper.post(args.output_root, books, events, slate_date=day, season=season_of(day),
                                            posted_at=fetched, observation=out.name)
        if not args.no_trades:
            from backend.nhl import novig_api
            key = novig_api.read_key()
            summary["paper_maker"]["graded"] = paper.grade_pending(
                args.output_root, lambda market_id: novig_api.get(f"/v3/history/markets/{market_id}", key=key))
    except Exception as exc:  # noqa: BLE001  research ledger never blocks the capture
        summary["paper_maker_error"] = f"{type(exc).__name__}: {str(exc)[:160]}"
    if not args.no_trades:
        try:   # market history (P2.65, operator 2026-11-26): settled modelled markets of the last 7 trade days
            from backend.nhl.scripts import backfill_nhl_novig_history as history
            today = datetime.now(ET).date()
            summary["market_history"] = history.update_history(
                args.output_root, HISTORY_TYPES, (today - timedelta(days=HISTORY_DAYS)).isoformat(),
                (today - timedelta(days=1)).isoformat(), skip={str(m.get("marketId")) for m in markets})
        except Exception as exc:  # noqa: BLE001  research history never blocks the capture
            summary["market_history_error"] = f"{type(exc).__name__}: {str(exc)[:160]}"
    (out / "observation_summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    print("NHL_NOVIG_BOOKS=" + json.dumps({k: summary[k] for k in (
        "status", "nhl_markets_listed", "slate_events", "book_markets_fetched", "book_orders", "trades_saved")} | {"path": str(out)}))
    return 0 if summary["status"] != "PARTIAL" or len(failed) < len(targets) else 1


if __name__ == "__main__":
    raise SystemExit(main())
