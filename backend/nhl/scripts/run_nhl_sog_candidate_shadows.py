#!/usr/bin/env python3
"""Score the SOG candidate shadow arms for every daily run of a slate (NHL Backlog P2.60).

Each daily run with V2 features and a Points capture is scored once per arm; runs already scored
are skipped. Runs as a non-blocking step of each scheduled daily run. V2 is production from the
2026-11-15 11:30 PT run; runs before it carry V1 features and are skipped by date (first slate
2026-11-16; 2026-11-15 is the freeze's parity day). Rescoring a past date is retrospective (that
run's own files and that day's morning odds observation).

``--retrospective`` (operator 2026-12-02, "Yes, backfill") scores every arm not retired on every run with V2
features (from 2026-10-25) into ``sog_candidate_shadows_retrospective/``, V2 rescored on each run's features
as the production column; the live record is untouched. The arms were chosen after seeing these slates.

Each run also gets the derived arm MATCHUP_SOG (``sog_matchup_shadow``; V2 x the opponent's shots-allowed factor to this
season's bend; operator 2026-12-09), from 2026-11-16; not in the retrospective record.

    ./bin/python backend/nhl/scripts/run_nhl_sog_candidate_shadows.py --slate-date 2026-11-21
    ./bin/python backend/nhl/scripts/run_nhl_sog_candidate_shadows.py --start 2026-11-16 --end 2026-11-19
"""
from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import pandas as pd

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
from backend.nhl import sog_candidate_shadows as shadow  # noqa: E402
from backend.nhl import sog_matchup_shadow as matchup  # noqa: E402

FIRST_SLATE = "2026-11-16"
RETRO_FIRST_SLATE = "2026-10-25"   # first daily run with V2 feature columns


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--slate-date")
    parser.add_argument("--start")
    parser.add_argument("--end")
    parser.add_argument("--retrospective", action="store_true")
    args = parser.parse_args()
    if args.start and args.end:
        days = pd.date_range(args.start, args.end).strftime("%Y-%m-%d").tolist()
    else:
        days = [args.slate_date or datetime.now(ZoneInfo("America/New_York")).strftime("%Y-%m-%d")]
    days = [d for d in days if d >= (RETRO_FIRST_SLATE if args.retrospective else FIRST_SLATE)]
    results = []
    for day in days:
        for cap in shadow.runs_for(day):
            try:
                results.append({"slate_date": day, **shadow.score_run(cap, day, retrospective=args.retrospective)})
                if not args.retrospective and day >= matchup.FIRST_SLATE:   # derived arm from V2 (2026-12-09)
                    for arm in matchup.ARMS:   # MATCHUP_SOG and MATCHUP_SOG_E50 (2026-12-11)
                        results.append({"slate_date": day, **matchup.score_run(cap, day, arm=arm)})
            except Exception as error:  # one bad run never stops the others
                results.append({"slate_date": day, "status": "ERROR", "run_id": shadow.run_id_of(cap),
                                "error": f"{type(error).__name__}:{error}"})
    counts = pd.Series([r["status"] for r in results]).value_counts().to_dict() if results else {}
    print("NHL_SOG_CANDIDATE_SHADOWS=" + json.dumps({"days": len(days), "runs": len(results), **counts}))
    for r in results:
        if r["status"] == "ERROR":
            print(json.dumps(r))
    return 1 if any(r["status"] == "ERROR" for r in results) else 0


if __name__ == "__main__":
    raise SystemExit(main())
