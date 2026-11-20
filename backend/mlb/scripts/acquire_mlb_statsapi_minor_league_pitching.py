#!/usr/bin/env python3
"""Resumable MLB StatsAPI minor-league pitching backfill (MLB 2027 off-season, 2026-11-20).

Operator 2026-11-20 ("Pull minor-league data"): the market knows new and young pitchers' minor-league
records; the strikeout model sees only MLB history. Free public endpoints; existing files are kept.

  --mode season   season totals for every pitcher at AAA, AA, A+ and A (sportId 11-14), one file
                  per season and level: OUT/season/<season>_<sportId>.json
  --mode gamelog  game logs for the same-season call-ups: pitchers with an MLB start in a season who
                  also pitched in the minors that season (from the season files and --starts), one
                  file per pitcher, season and level: OUT/gamelog/<season>/<pitcher>_<sportId>.json.
                  Game logs let a call-up's minor-league work count only before each MLB start.

    ./bin/python backend/mlb/scripts/acquire_mlb_statsapi_minor_league_pitching.py --mode season --start 2018 --end 2026
    ./bin/python backend/mlb/scripts/acquire_mlb_statsapi_minor_league_pitching.py --mode gamelog --start 2021 --end 2026 \
        --starts artifacts/analysis/model_development/mlb_pitcher_strikeouts_count_model/2026-11-20/starts.csv.gz
"""
from __future__ import annotations

import argparse
import csv
import json
import time
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[3]
OUT = ROOT / "backend/mlb/data/external/statsapi/minor_league_pitching"
BASE = "https://statsapi.mlb.com/api/v1"
SPORTS = (11, 12, 13, 14)


def get(url: str) -> bytes:
    for attempt in range(5):
        try:
            with urlopen(Request(url, headers={"User-Agent": "proppadia-research/1.0"}), timeout=120) as r:
                return r.read()
        except Exception:
            if attempt == 4:
                raise
            time.sleep(2 ** attempt * 3)
    raise AssertionError


def write(dest: Path, body: bytes) -> None:
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_suffix(".partial")
    tmp.write_bytes(body)
    tmp.replace(dest)


def seasons(a) -> list[int]:
    return [y for y in range(a.start, a.end + 1) if y != 2020]   # no minor-league season in 2020


def season_totals(a) -> dict:
    counts = {}
    for y in seasons(a):
        for sport in SPORTS:
            dest = OUT / "season" / f"{y}_{sport}.json"
            if dest.exists():
                counts[f"{y}_{sport}"] = "REUSED"
                continue
            splits, offset = [], 0
            while True:
                q = {"stats": "season", "group": "pitching", "gameType": "R", "season": y, "sportId": sport,
                     "playerPool": "ALL", "limit": 1000, "offset": offset}
                body = json.loads(get(f"{BASE}/stats?{urlencode(q)}"))
                st = (body.get("stats") or [{}])[0]
                splits += st.get("splits", [])
                offset += 1000
                if offset >= int(st.get("totalSplits") or 0):
                    break
                time.sleep(a.sleep)
            write(dest, json.dumps({"season": y, "sportId": sport, "splits": splits}).encode())
            counts[f"{y}_{sport}"] = len(splits)
            time.sleep(a.sleep)
    return counts


def gamelogs(a) -> dict:
    starters: dict[int, set[int]] = {}
    with open(a.starts, newline="") if not str(a.starts).endswith(".gz") else __import__("gzip").open(a.starts, "rt") as f:
        for r in csv.DictReader(f):
            starters.setdefault(int(r["season"]), set()).add(int(float(r["pitcher"])))
    done = fetched = 0
    for y in seasons(a):
        for sport in SPORTS:
            src = OUT / "season" / f"{y}_{sport}.json"
            if not src.exists():
                continue
            ids = {s["player"]["id"] for s in json.loads(src.read_text())["splits"] if s.get("player")}
            for pid in sorted(ids & starters.get(y, set())):
                dest = OUT / "gamelog" / str(y) / f"{pid}_{sport}.json"
                if dest.exists():
                    done += 1
                    continue
                q = {"stats": "gameLog", "group": "pitching", "season": y, "sportId": sport}
                write(dest, get(f"{BASE}/people/{pid}/stats?{urlencode(q)}"))
                fetched += 1
                time.sleep(a.sleep)
    return {"fetched": fetched, "reused": done}


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--mode", choices=("season", "gamelog"), required=True)
    ap.add_argument("--start", type=int, required=True)
    ap.add_argument("--end", type=int, required=True)
    ap.add_argument("--starts", type=Path)
    ap.add_argument("--sleep", type=float, default=0.3)
    a = ap.parse_args()
    out = season_totals(a) if a.mode == "season" else gamelogs(a)
    print("MLB_STATSAPI_MINOR_LEAGUE_PITCHING=" + json.dumps({"mode": a.mode, **out}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
