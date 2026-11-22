#!/usr/bin/env python3
"""Late NHL lineup capture and input watch, closer to betting time (NHL Backlog P2.47 trial).

Operator 2026-11-21 (lineup-watch additions: "Later capture"). The NHL.com lineup article keeps
changing until game time (a funeral absence on 2026-11-17 was posted after the 11:30 PT capture).
This runs the lineup collection again and re-renders the input watch from the day's latest
scheduled run -- the same predictions, Points capture and odds already captured -- so the watch
shows the newest lines, status report and tags. No odds or provider requests besides the NHL.com
page, the Daily Faceoff team pages (P2.64 trial) and Novig's public books (P2.65 trial); no model, prediction or database change. Its watch is filed as
``run_id=<scheduled run>__late_lineup_<utc>`` and is excluded from removal and hot-streak grading
(games may have started by then).

    ./bin/python backend/nhl/scripts/run_nhl_late_lineup_watch.py [--slate-date YYYY-MM-DD]

Scheduled by ``com.proppadia.nhl.late-lineup-watch`` (installed by ``bin/nhl_install_schedule.sh``).
"""
from __future__ import annotations

import argparse
import json
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))

from backend.nhl.input_watch import LATE_LINEUP_SUFFIX, OUTPUT_ROOT, run_input_watch  # noqa: E402

OPERATIONAL = ROOT / "artifacts/operational/nhl"
PYTHON = ROOT / "bin/python"


def latest_scheduled_run(slate: str) -> tuple[str, Path] | None:
    """The newest scheduled run with an input watch for the slate, and its prediction folder."""
    runs = sorted((p.parent.name.split("=", 1)[1] for p in (OUTPUT_ROOT / f"slate_date={slate}").glob(
        "run_id=*/input_watch.json") if LATE_LINEUP_SUFFIX not in p.parent.name), reverse=True)
    for run_id in runs:
        receipt = OPERATIONAL / "daily_runs" / f"run_id={run_id}" / "parent_receipt.json"
        if not receipt.is_file():
            continue
        inputs = ((json.loads(receipt.read_text()).get("lanes") or {}).get("input_watch") or {}).get("inputs") or []
        folder = next((i.get("prediction_run_dir") for i in inputs if i.get("prediction_run_dir")), None)
        if folder and Path(folder).is_dir():
            return run_id, Path(folder)
    return None


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--slate-date", default=datetime.now(ZoneInfo("America/New_York")).strftime("%Y-%m-%d"))
    a = ap.parse_args()
    slate = a.slate_date
    collect = subprocess.run([str(PYTHON), str(ROOT / "backend/nhl/scripts/collect_nhl_projected_lineups.py"),
                              "--slate-date", slate], capture_output=True, text=True)
    print(collect.stdout.strip() or collect.stderr.strip()[-400:])
    # Trial (P2.64): Daily Faceoff line combinations with power-play units; collection only, non-blocking.
    dfo = subprocess.run([str(PYTHON), str(ROOT / "backend/nhl/scripts/collect_nhl_dailyfaceoff_lineups.py"),
                          "--slate-date", slate], capture_output=True, text=True)
    print(dfo.stdout.strip() or dfo.stderr.strip()[-400:])
    # Trial (P2.65): Novig books closer to puck drop (no trade-file download here); non-blocking.
    novig = subprocess.run([str(PYTHON), str(ROOT / "backend/nhl/scripts/collect_nhl_novig_books.py"),
                            "--slate-date", slate, "--no-trades"], capture_output=True, text=True)
    print(novig.stdout.strip() or novig.stderr.strip()[-400:])
    found = latest_scheduled_run(slate)
    if found is None:
        print(f"NHL_LATE_LINEUP_WATCH=SKIPPED_NO_SCHEDULED_RUN slate={slate}")
        return 0
    run_id, prediction_run_dir = found
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    captures = sorted((OPERATIONAL / "points_hgb_shadow").glob(f"season=*/slate_date={slate}/run_id={run_id}/phase=*/captured_at=*"))
    prior = (datetime.fromisoformat(slate) - timedelta(days=1)).date().isoformat()
    watch = run_input_watch(slate_date=slate, run_id=f"{run_id}{LATE_LINEUP_SUFFIX}{stamp}",
                            prediction_run_dir=prediction_run_dir, points_capture_dir=captures[-1] if captures else None,
                            operational_root=OPERATIONAL, prior_date=prior)
    news = watch.get("news") or {}
    print("NHL_LATE_LINEUP_WATCH=" + json.dumps({
        "slate": slate, "from_run": run_id, "lineup_collect_exit": collect.returncode, "dailyfaceoff_collect_exit": dfo.returncode, "novig_collect_exit": novig.returncode,
        "news": news.get("status"), "line_changes": len(news.get("line_changes") or []),
        "games_with_status_report": news.get("games_with_status_report"), "path": f"{watch['path']}/input_watch.md"}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
