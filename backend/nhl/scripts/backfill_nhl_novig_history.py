"""Backfill Novig NHL trades and market history for the season (NHL Backlog P2.65).

Operator 2026-11-22 ("Yes, run it"): about 11.6 GB of daily trade files streamed (NHL rows kept,
roughly 150 MB) and about 40,000 market lookups (about 3 hours at the history limit of 4 per
second). Resumable: a saved trade day or market is skipped.

1. Trade files: every published day in ``--first-date``..``--last-date`` not yet saved, streamed
   and filtered to NHL single-outcome trades (the P2.65 collector's ``save_trades``) into
   ``artifacts/operational/nhl/novig/trades/date=<d>/``.
2. Market history: each NHL market of a modelled type (``BOOK_TYPES``; ``--market-types`` for others,
   e.g. PLAYER_GOALS,ASSISTS for the P2.64 goals-vs-assists study) seen in the saved trades of
   ``--first-date``..``--last-date``,
   looked up once with the read-only key (``GET /v3/history/markets/{id}``: player and line in
   ``description``, ``strike``, event, and each outcome's settled status WIN, LOSS, PUSH or VOID),
   appended to ``market_history/markets.csv``. Each event is looked up once
   (``GET /v3/history/events/{id}``: teams and start) into ``market_history/events.csv``.

    ./bin/python backend/nhl/scripts/backfill_nhl_novig_history.py [--first-date 2026-09-25] [--last-date YYYY-MM-DD]
"""
from __future__ import annotations

import argparse
import csv
import json
import sys
import time
from datetime import datetime
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
from backend.nhl import novig_api  # noqa: E402
from backend.nhl.scripts import collect_nhl_novig_books as books  # noqa: E402

HISTORY = books.OUT / "market_history"
MARKET_FIELDS = ["market_id", "event_id", "description", "market_type", "strike", "status", "outcomes", "looked_up_at_utc"]
EVENT_FIELDS = ["event_id", "description", "league", "status", "starts_ts", "raw", "looked_up_at_utc"]
PAUSE_SECONDS = 0.25   # history throttle refills 4 tokens per second; one market lookup costs 1


def now() -> str:
    return datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%SZ")


def known(path: Path, column: str) -> set[str]:
    return set(pd.read_csv(path, usecols=[column])[column].astype(str)) if path.is_file() else set()


def append(path: Path, fields: list[str], row: dict) -> None:
    new = not path.is_file()
    with path.open("a", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields)
        if new:
            writer.writeheader()
        writer.writerow(row)


def market_row(m: dict) -> dict:
    outcomes = [{"outcome_id": o.get("outcomeId"), "name": o.get("name"), "status": o.get("status")} for o in m.get("outcomes") or []]
    return {"market_id": m.get("marketId"), "event_id": m.get("eventId"), "description": m.get("description"),
            "market_type": m.get("marketType"), "strike": m.get("strike"), "status": m.get("status"),
            "outcomes": json.dumps(outcomes), "looked_up_at_utc": now()}


def event_row(e: dict) -> dict:
    return {"event_id": e.get("eventId"), "description": e.get("description"), "league": e.get("league"),
            "status": e.get("status"), "starts_ts": e.get("startsTs"), "raw": json.dumps(e), "looked_up_at_utc": now()}


def traded_markets(root: Path, types=books.BOOK_TYPES, first: str = "", last: str = "9999") -> pd.DataFrame:
    parts = []
    for f in sorted((root / "trades").glob("date=*/nhl_trades.csv.gz")):
        if not first <= f.parent.name.split("=", 1)[1] <= last:
            continue
        try:
            t = pd.read_csv(f, usecols=["marketId", "marketType"])
        except pd.errors.EmptyDataError:   # a day with no NHL trades (2026-09-25)
            continue
        parts.append(t[t.marketType.isin(types)].drop_duplicates("marketId"))
    return pd.concat(parts, ignore_index=True).drop_duplicates("marketId") if parts else pd.DataFrame(columns=["marketId", "marketType"])


def prune_unsettled(history: Path) -> int:
    """Drop saved markets that were not SETTLED when looked up, so the next run looks them up again."""
    path = history / "markets.csv"
    if not path.is_file():
        return 0
    m = pd.read_csv(path, dtype=str, keep_default_na=False)
    keep = m.status.eq("SETTLED")
    if not keep.all():
        m[keep].to_csv(path, index=False, columns=MARKET_FIELDS)
    return int((~keep).sum())


def update_history(root: Path, types, first: str, last: str, *, skip=frozenset(), log=lambda s: None) -> dict:
    """Look up each traded market of ``types`` on trade days ``first``..``last`` not yet saved as SETTLED.

    A market not yet settled is not saved (it is looked up again on a later run); ``skip`` holds market
    IDs known to be open (the collector passes its current market list). Also used by the daily
    collector (P2.65, 2026-11-26) for the modelled types.
    """
    history = root / "market_history"
    history.mkdir(parents=True, exist_ok=True)
    pruned = prune_unsettled(history)
    markets = traded_markets(root, list(types), first, last)
    have = known(history / "markets.csv", "market_id")
    todo = [m for m in markets.marketId.astype(str) if m not in have and m not in skip]
    log(f"NOVIG_BACKFILL markets: {len(markets)} NHL markets traded ({','.join(types)}), {len(todo)} to look up, {pruned} unsettled dropped")
    key = novig_api.read_key()
    events_seen = known(history / "events.csv", "event_id")
    saved = failed = unsettled = 0
    for i, market_id in enumerate(todo, start=1):
        try:
            m = novig_api.get(f"/v3/history/markets/{market_id}", key=key)
        except RuntimeError as exc:
            failed += 1
            append(history / "lookup_failures.csv", ["id", "kind", "error", "at"], {"id": market_id, "kind": "market", "error": str(exc)[:200], "at": now()})
            continue
        if m.get("status") != "SETTLED":
            unsettled += 1
        else:
            append(history / "markets.csv", MARKET_FIELDS, market_row(m))
            saved += 1
        event_id = m.get("eventId")
        if event_id and event_id not in events_seen:
            try:
                append(history / "events.csv", EVENT_FIELDS, event_row(novig_api.get(f"/v3/history/events/{event_id}", key=key)))
                events_seen.add(event_id)
            except RuntimeError as exc:
                append(history / "lookup_failures.csv", ["id", "kind", "error", "at"], {"id": event_id, "kind": "event", "error": str(exc)[:200], "at": now()})
            time.sleep(PAUSE_SECONDS)
        if i % 500 == 0:
            log(f"NOVIG_BACKFILL looked up {i}/{len(todo)} (failed {failed})")
        time.sleep(PAUSE_SECONDS)
    return {"traded": int(len(markets)), "looked_up": len(todo), "saved": saved, "unsettled": unsettled,
            "failed": failed, "pruned_unsettled": pruned}


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--first-date", default="2026-09-25")
    ap.add_argument("--last-date", default=None, help="default: the newest published day")
    ap.add_argument("--root", type=Path, default=books.OUT)
    ap.add_argument("--skip-trades", action="store_true")
    ap.add_argument("--market-types", default=",".join(books.BOOK_TYPES),
                    help="comma list of Novig market types to look up (default: the modelled types)")
    a = ap.parse_args()
    root = a.root
    if not a.skip_trades:
        published = books.get(f"{books.DATA}/index.json").json().get("dates") or []
        have = {p.name.split("=", 1)[1] for p in (root / "trades").glob("date=*") if (p / "nhl_trades.csv.gz").is_file()}
        days = [d for d in sorted(published) if a.first_date <= d <= (a.last_date or "9999") and d not in have]
        print(f"NOVIG_BACKFILL trade days to fetch: {len(days)}", flush=True)
        for d in days:
            s = books.save_trades(d, root)
            print(f"NOVIG_BACKFILL trades {d}: {s['nhl_straight_rows']} NHL rows of {s['rows_read']}", flush=True)
    r = update_history(root, a.market_types.split(","), a.first_date, a.last_date or "9999", log=lambda s: print(s, flush=True))
    print(f"NOVIG_BACKFILL=DONE markets_looked_up={r['saved']} unsettled={r['unsettled']} failed={r['failed']}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
