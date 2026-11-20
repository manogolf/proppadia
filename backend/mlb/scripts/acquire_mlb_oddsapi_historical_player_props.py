#!/usr/bin/env python3
"""Resumable Odds API historical MLB player-prop backfill (MLB backlog, 2027 off-season, 2026-11-20).

Operator 2026-11-20: backfill the 2026 prop-line gaps before any build, month by month within the
monthly credit reset (November: pitcher strikeouts, outs, hits allowed). For each date the
historical events list is read at ``--events-at`` (local ET clock time); then for each event the
historical event odds at the snapshot time:

  --snapshot close     first pitch minus ``--minutes-before`` (default 60)
  --snapshot HH:MM     that ET clock time on the game date (only if before first pitch)

Cost per event call: 10 credits x markets x regions (bookmakers count as regions of 10). The run
stops before any call that would take the remaining balance below ``--credit-floor`` (ordinary NHL
collection keeps priority), and resumes where it left off (existing raw files are skipped).
Raw responses and a request ledger go under OUT/<season>/<date>/. The API key is read from
backend/.env (ODDS_API_KEY) and never written to any file or log.

    ./bin/python backend/mlb/scripts/acquire_mlb_oddsapi_historical_player_props.py \
        --start 2026-04-01 --end 2026-05-31 --markets pitcher_strikeouts,pitcher_outs,pitcher_hits_allowed
"""
from __future__ import annotations

import argparse
import csv
import json
import os
import re
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import requests
from dotenv import dotenv_values

ROOT = Path(__file__).resolve().parents[3]
OUT = ROOT / "backend/mlb/data/external/oddsapi_historical/player_props"
BASE = "https://api.the-odds-api.com/v4/historical/sports/baseball_mlb"
ET = ZoneInfo("America/New_York")
BOOKS = ("betonlineag,draftkings,fanduel,betmgm,betrivers,fanatics,bovada,mybookieag,williamhill_us,espnbet")
QUOTA = ("x-requests-last", "x-requests-used", "x-requests-remaining")
KEY_RE = re.compile(r"(?i)(apiKey=)[^&\s]+")


def scrub(text: str) -> str:
    return KEY_RE.sub(r"\1***", str(text))


def api_key() -> str:
    env = {**{k: v for k, v in dotenv_values(ROOT / "backend/.env").items() if v}, **os.environ}
    key = (env.get("ODDS_API_KEY") or "").strip()
    if not key:
        raise SystemExit("ODDS_API_KEY missing")
    return key


def get(url: str, params: dict, retries: int = 4) -> tuple[int, dict, dict]:
    for attempt in range(retries + 1):
        try:
            r = requests.get(url, params=params, timeout=60)
            quota = {h: r.headers.get(h) for h in QUOTA}
            if r.status_code == 429 or r.status_code >= 500:
                raise requests.HTTPError(f"HTTP {r.status_code}")
            return r.status_code, (r.json() if r.content else {}), quota
        except (requests.RequestException, ValueError) as error:
            if attempt == retries:
                raise RuntimeError(scrub(f"{type(error).__name__}: {error}")) from None
            time.sleep(min(60, 2 ** attempt * 2))
    raise AssertionError


def iso(t: datetime) -> str:
    return t.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def snapshot_time(day: str, commence: datetime, how: str, minutes_before: int) -> datetime | None:
    if how == "close":
        return commence - timedelta(minutes=minutes_before)
    hh, mm = map(int, how.split(":"))
    t = datetime.fromisoformat(day).replace(hour=hh, minute=mm, tzinfo=ET)
    return t if t < commence else None


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--start", required=True)
    ap.add_argument("--end", required=True)
    ap.add_argument("--markets", required=True)
    ap.add_argument("--snapshot", default="close", help="'close' or an ET clock time HH:MM")
    ap.add_argument("--minutes-before", type=int, default=60)
    ap.add_argument("--events-at", default="09:00", help="ET clock time for the historical events list")
    ap.add_argument("--credit-floor", type=int, default=20000)
    ap.add_argument("--max-events", type=int, default=0, help="stop after this many event calls (0 = no cap)")
    ap.add_argument("--sleep", type=float, default=0.4)
    ap.add_argument("--out-root", type=Path, default=OUT)
    a = ap.parse_args()
    key, markets = api_key(), a.markets.strip()
    n_markets = len(markets.split(","))
    cost_per_call = 10 * n_markets * ((len(BOOKS.split(",")) + 9) // 10)
    tag = "close" if a.snapshot == "close" else "et" + a.snapshot.replace(":", "")
    remaining, calls, stopped = None, 0, None
    for day in (d.strftime("%Y-%m-%d") for d in
                (datetime.fromisoformat(a.start) + timedelta(days=i)
                 for i in range((datetime.fromisoformat(a.end) - datetime.fromisoformat(a.start)).days + 1))):
        folder = a.out_root / day[:4] / day
        folder.mkdir(parents=True, exist_ok=True)
        ledger_path = folder / f"ledger_{tag}.csv"
        events_path = folder / "events.json"
        if not events_path.exists():
            at = datetime.fromisoformat(day).replace(hour=int(a.events_at[:2]), minute=int(a.events_at[3:]), tzinfo=ET)
            status, body, quota = get(f"{BASE}/events", {"apiKey": key, "date": iso(at)})
            if status != 200:
                print(json.dumps({"date": day, "events_status": status, "body": scrub(json.dumps(body))[:300]}))
                continue
            events_path.write_text(json.dumps({"requested_at": iso(at), "quota": quota, **body}) + "\n")
            remaining = int(quota["x-requests-remaining"] or remaining or 0)
        events = json.loads(events_path.read_text()).get("data") or []
        rows = []
        for e in events:
            commence = datetime.fromisoformat(e["commence_time"].replace("Z", "+00:00"))
            if commence.astimezone(ET).strftime("%Y-%m-%d") != day:
                continue
            snap = snapshot_time(day, commence, a.snapshot, a.minutes_before)
            raw = folder / f"{e['id']}__{tag}.json"
            if snap is None or raw.exists():
                continue
            if remaining is not None and remaining - cost_per_call < a.credit_floor:
                stopped = f"CREDIT_FLOOR remaining={remaining} floor={a.credit_floor}"
                break
            if a.max_events and calls >= a.max_events:
                stopped = f"MAX_EVENTS {a.max_events}"
                break
            params = {"apiKey": key, "date": iso(snap), "regions": "us", "markets": markets,
                      "bookmakers": BOOKS, "oddsFormat": "american", "dateFormat": "iso"}
            status, body, quota = get(f"{BASE}/events/{e['id']}/odds", params)
            calls += 1
            remaining = int(quota["x-requests-remaining"]) if quota.get("x-requests-remaining") else remaining
            if status == 200:
                raw.write_text(json.dumps({"requested_snapshot": iso(snap), "quota": quota, **body}) + "\n")
            rows.append({"event_id": e["id"], "commence_time": e["commence_time"], "home": e.get("home_team"),
                         "away": e.get("away_team"), "requested_snapshot": iso(snap), "http_status": status,
                         "returned_timestamp": body.get("timestamp") if isinstance(body, dict) else None,
                         "bookmakers": len((body.get("data") or {}).get("bookmakers", [])) if status == 200 else 0,
                         "x_requests_last": quota.get("x-requests-last"), "x_requests_remaining": quota.get("x-requests-remaining")})
            time.sleep(a.sleep)
        if rows:
            new = not ledger_path.exists()
            with ledger_path.open("a", newline="") as f:
                w = csv.DictWriter(f, fieldnames=list(rows[0]))
                if new:
                    w.writeheader()
                w.writerows(rows)
        print(json.dumps({"date": day, "events": len(events), "calls_today": len(rows), "remaining": remaining}), flush=True)
        if stopped:
            break
    print("MLB_ODDSAPI_HISTORICAL_PROPS=" + json.dumps({"calls": calls, "remaining": remaining, "stopped": stopped,
                                                        "markets": markets, "snapshot": a.snapshot}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
