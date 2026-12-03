#!/usr/bin/env python3
"""Fetch official raw game data for regular seasons 2015-16..2022-23 (and 2023-24 for the parity gate) (NHL Backlog P2.105, 2015-16 added by P2.108; research files only).

Per game: boxscore and play-by-play (api-web.nhle.com) and shift charts (api.nhle.com stats), saved gzipped under
``artifacts/analysis/nhl/points_pre2023_backfill_2026-12-02/raw/season=YYYY/game=ID/{boxscore,pbp,shifts}.json.gz``.
Resumable: files already saved are skipped. Game ids walk 1..the season's schedule size; a game is kept only when the
boxscore shows it final (2019-20 stopped early). Ordinary retries with backoff. No database access.

    ./bin/python backend/nhl/scripts/backfill_nhl_points_pre2023_raw.py [--seasons 2016 2017 ...]
    ./bin/python backend/nhl/scripts/backfill_nhl_points_pre2023_raw.py --timeonice   # PP TOI source of record, per date
"""
from __future__ import annotations

import argparse
import gzip
import json
import sys
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
OUT = ROOT / "artifacts/analysis/nhl/points_pre2023_backfill_2026-12-02"
RAW = OUT / "raw"
SCHEDULED = {2015: 1230, 2016: 1230, 2017: 1271, 2018: 1271, 2019: 1271, 2020: 868, 2021: 1312, 2022: 1312, 2023: 1312}   # 2023-24: parity gate only
URLS = {"boxscore": "https://api-web.nhle.com/v1/gamecenter/{gid}/boxscore",
        "pbp": "https://api-web.nhle.com/v1/gamecenter/{gid}/play-by-play",
        "shifts": "https://api.nhle.com/stats/rest/en/shiftcharts?cayenneExp=gameId={gid}"}
FINAL = {"OFF", "FINAL"}
# PP TOI source of record (P2.45): stats API skater/timeonice per date (the boxscore has no per-player PP time)
TOI_URL = ("https://api.nhle.com/stats/rest/en/skater/timeonice?isAggregate=false&isGame=true&limit=100&start={start}"
           "&sort=%5B%7B%22property%22:%22gameId%22,%22direction%22:%22ASC%22%7D,%7B%22property%22:%22playerId%22,%22direction%22:%22ASC%22%7D%5D"
           "&cayenneExp=gameDate%3C=%22{d}%22%20and%20gameDate%3E=%22{d}%22%20and%20gameTypeId=2")


def get(url: str) -> dict | None:
    err = None
    for attempt in range(6):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "research-client"})
            with urllib.request.urlopen(req, timeout=40) as r:
                return json.load(r)
        except urllib.error.HTTPError as exc:
            if exc.code == 404:
                return None
            err = exc
        except Exception as exc:  # ordinary transport retry
            err = exc
        time.sleep(min(2 ** attempt, 30))
    raise RuntimeError(f"{url}: {type(err).__name__}: {err}")


def save(path: Path, data: dict) -> None:
    tmp = path.with_suffix(".tmp")
    with gzip.open(tmp, "wt") as f:
        json.dump(data, f)
    tmp.rename(path)


def one(season: int, n: int) -> str:
    gid = int(f"{season}02{n:04d}")
    d = RAW / f"season={season}" / f"game={gid}"
    if (d / "shifts.json.gz").is_file() and (d / "pbp.json.gz").is_file() and (d / "boxscore.json.gz").is_file():
        return "have"
    if (RAW / f"season={season}" / f"skip_{gid}").is_file():
        return "skip"
    box = get(URLS["boxscore"].format(gid=gid))
    if not box or box.get("gameState") not in FINAL:
        (RAW / f"season={season}").mkdir(parents=True, exist_ok=True)
        (RAW / f"season={season}" / f"skip_{gid}").write_text(str(box.get("gameState") if box else "404"))
        return "skip"
    d.mkdir(parents=True, exist_ok=True)
    save(d / "boxscore.json.gz", box)
    for kind in ("pbp", "shifts"):
        if not (d / f"{kind}.json.gz").is_file():
            data = get(URLS[kind].format(gid=gid))
            if data is None:
                return f"missing {kind}"
            save(d / f"{kind}.json.gz", data)
    return "saved"


def fetch_timeonice(season: int) -> dict:
    """Per-date stats API time on ice (ev / pp / sh per player-game) for every saved game date of the season."""
    dates = set()
    for g in (RAW / f"season={season}").glob("game=*/boxscore.json.gz"):
        with gzip.open(g, "rt") as f:
            dates.add(json.load(f)["gameDate"])
    out = RAW / "stats_timeonice"
    out.mkdir(parents=True, exist_ok=True)

    def one_date(d: str) -> str:
        path = out / f"date={d}.json.gz"
        if path.is_file():
            with gzip.open(path, "rt") as f:
                have = json.load(f)
            if len({(r["gameId"], r["playerId"]) for r in have["data"]}) >= have.get("total", 0):
                return "have"
        rows, total = [], None
        while total is None or len(rows) < total:   # the API returns at most 100 rows per request
            page = get(TOI_URL.format(d=d, start=len(rows))) or {"data": [], "total": 0}
            total = page.get("total", 0)
            if not page["data"]:
                break
            rows += page["data"]
        save(path, {"data": rows, "total": total})
        return "saved" if len({(r["gameId"], r["playerId"]) for r in rows}) >= total else "short"
    with ThreadPoolExecutor(4) as ex:
        res = list(ex.map(one_date, sorted(dates)))
    return {"dates": len(dates), **{k: res.count(k) for k in set(res)}}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--seasons", type=int, nargs="*", default=list(SCHEDULED))
    ap.add_argument("--timeonice", action="store_true", help="per-date stats API time on ice only")
    args = ap.parse_args()
    if args.timeonice:
        for season in args.seasons:
            print(f"season {season} time on ice:", fetch_timeonice(season), flush=True)
        return 0
    for season in args.seasons:
        t0 = time.time()
        with ThreadPoolExecutor(4) as ex:
            res = list(ex.map(lambda n: one(season, n), range(1, SCHEDULED[season] + 1)))
        counts = {k: res.count(k) for k in sorted(set(res))}
        games = len(list((RAW / f"season={season}").glob("game=*/shifts.json.gz")))
        print(f"season {season}: {counts} | complete games on disk {games} | {time.time() - t0:.0f}s", flush=True)
        (OUT / "manifest").mkdir(parents=True, exist_ok=True)
        (OUT / "manifest" / f"season={season}.json").write_text(json.dumps({"season": season, "results": counts,
                                                                            "complete_games": games}, indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(main())
