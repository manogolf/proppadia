#!/usr/bin/env python3
"""Resumable MLB StatsAPI transactions backfill, one raw file per month (2027 off-season, 2026-11-20).

Operator 2026-11-20 ("Pull, fix, rebuild"): injured-list placements and activations, call-ups and
options give the pitcher models "first start back" and "new to the rotation" before the game.
Free public endpoint; existing month files are kept (resumable). Read-only on the database.

    ./bin/python backend/mlb/scripts/acquire_mlb_statsapi_transactions.py --start 2021-01 --end 2026-10
"""
from __future__ import annotations

import argparse
import hashlib
import json
import time
from datetime import date, datetime, timezone
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[3]
OUT = ROOT / "backend/mlb/data/external/statsapi/transactions"
BASE = "https://statsapi.mlb.com/api/v1/transactions"


def months(start: str, end: str):
    y, m = map(int, start.split("-"))
    ey, em = map(int, end.split("-"))
    while (y, m) <= (ey, em):
        yield y, m
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--start", required=True, help="YYYY-MM")
    ap.add_argument("--end", required=True, help="YYYY-MM")
    ap.add_argument("--sleep", type=float, default=1.0)
    a = ap.parse_args()
    counts = {}
    for y, m in months(a.start, a.end):
        dest = OUT / str(y) / f"{y}-{m:02d}.json"
        if dest.exists():
            counts[f"{y}-{m:02d}"] = "REUSED"
            continue
        last = (date(y + (m == 12), 1 if m == 12 else m + 1, 1).toordinal() - 1)
        params = {"sportId": 1, "startDate": f"{y}-{m:02d}-01", "endDate": date.fromordinal(last).isoformat()}
        url = BASE + "?" + urlencode(params)
        for attempt in range(5):
            try:
                with urlopen(Request(url, headers={"User-Agent": "proppadia-research/1.0"}), timeout=120) as r:
                    body = r.read()
                n = len(json.loads(body).get("transactions", []))
                break
            except Exception:
                if attempt == 4:
                    raise
                time.sleep(2 ** attempt * 3)
        dest.parent.mkdir(parents=True, exist_ok=True)
        tmp = dest.with_suffix(".json.partial")
        tmp.write_bytes(body)
        tmp.replace(dest)
        (dest.with_suffix(".meta.json")).write_text(json.dumps({
            "url": url, "fetched_utc": datetime.now(timezone.utc).isoformat(), "rows": n,
            "sha256": hashlib.sha256(body).hexdigest()}) + "\n")
        counts[f"{y}-{m:02d}"] = n
        time.sleep(a.sleep)
    print("MLB_STATSAPI_TRANSACTIONS=" + json.dumps(counts))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
