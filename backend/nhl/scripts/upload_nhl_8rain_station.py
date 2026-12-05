#!/usr/bin/env python3
"""Upload today's newest 8rain file to the station's P3 NHL model (Model Upload API).

Run by the scheduled daily (step 04) right after the export; it can also be run by hand.
Each upload replaces the model's whole prediction set, so only the complete export file
(Moneyline, Puck Line, SOG, Points, Saves) is ever sent, and only the newest one for the slate:

1. a dry run first; any rejected row stops here and the station keeps what it has;
2. then the real upload (strict: never ``allowPartial``).

Retries follow the API guide: only 429 (wait Retry-After), 5xx and network errors, with waits
of 30 s, 2 min and 5 min, and only while the file is still the newest one for the slate.
4xx answers are never retried. The token is read from ``backend/.env``
(``8rain_Station_API_TOKEN``) and sent only in the Authorization header; it is never printed
or written. Every answer is appended to ``station_uploads.jsonl`` beside the files.
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[3]
ENV_FILE = ROOT / "backend/.env"
UPLOADS = ROOT / "artifacts/operational/nhl/8rain_uploads"
BASE_URL = "https://app.8rainstation.com"
MODEL_ID = 588  # "P3 NHL" (listed by GET /api/model-uploads/models, 2026-12-04)
TOKEN_NAME = "8rain_Station_API_TOKEN"
RETRY_WAITS = (30, 120, 300)
RETRY_STATUS = {429, 500, 502, 503, 504}
LOG_NAME = "station_uploads.jsonl"


def slate_today() -> str:
    return datetime.now(ZoneInfo("America/New_York")).date().isoformat()


def newest_csv(slate: str) -> Path | None:
    # Export names carry the run time (..._<slate>_<YYYYMMDDTHHMMSS...>EST_<hash>.csv), so name order is time order.
    files = sorted((UPLOADS / slate).glob("nhl_8rain_raw_manual_upload_*.csv"))
    return files[-1] if files else None


def token() -> str:
    from dotenv import dotenv_values
    value = (dotenv_values(ENV_FILE).get(TOKEN_NAME) or "").strip()
    if not value:
        raise SystemExit(f"STATION_UPLOAD=NO_TOKEN ({TOKEN_NAME} missing from backend/.env)")
    return value


def post(path: Path, key: str, *, dry_run: bool, notes: str | None = None, timeout: int = 120):
    """One request. Returns (status, body, request_id); status is None on a network error."""
    import requests
    data = {"dryRun": "true" if dry_run else "false", "allowPartial": "false"}
    if notes:
        data["notes"] = notes
    try:
        with path.open("rb") as handle:
            response = requests.post(f"{BASE_URL}/api/model-uploads/{MODEL_ID}",
                                     headers={"Authorization": f"Bearer {key}"},
                                     files={"file": (path.name, handle)}, data=data, timeout=timeout)
    except requests.RequestException as exc:
        return None, {"error": type(exc).__name__}, None
    try:
        body = response.json()
    except ValueError:
        body = {"error": response.text[:500]}
    if response.status_code == 429:
        body["retry_after"] = response.headers.get("Retry-After")
    return response.status_code, body, response.headers.get("X-Request-Id")


def log(slate: str, entry: dict) -> None:
    entry = {"logged_utc": datetime.now(timezone.utc).isoformat(), **entry}
    with (UPLOADS / slate / LOG_NAME).open("a") as handle:
        handle.write(json.dumps(entry) + "\n")


def send(path: Path, slate: str, key: str, *, dry_run: bool, notes: str | None, sleep=time.sleep):
    """Send with the guide's retries; stop retrying if a newer file appears."""
    for attempt in range(len(RETRY_WAITS) + 1):
        status, body, request_id = post(path, key, dry_run=dry_run, notes=notes)
        errors = body.pop("errors", None) if isinstance(body, dict) else None
        log(slate, {"file": path.name, "dry_run": dry_run, "attempt": attempt + 1, "http_status": status,
                    "request_id": request_id, **body, "errors_first": (errors or [])[:20]})
        if status not in RETRY_STATUS and status is not None:
            return status, body, errors, request_id
        if attempt == len(RETRY_WAITS):
            break
        wait = RETRY_WAITS[attempt]
        if status == 429 and str(body.get("retry_after", "")).isdigit():
            wait = max(wait, int(body["retry_after"]))
        sleep(wait)
        if newest_csv(slate) != path:
            return status, {**body, "stopped": "NEWER_FILE"}, errors, request_id
    return status, body, errors, request_id


def upload(slate: str, csv: Path | None = None, *, check_only: bool = False, sleep=time.sleep) -> int:
    path = csv or newest_csv(slate)
    if path is None:
        print(f"STATION_UPLOAD=NO_FILE slate={slate}")
        return 1
    if newest_csv(slate) != path:
        print(f"STATION_UPLOAD=NOT_NEWEST {path.name}; refusing to replace a newer file")
        return 1
    key = token()
    status, body, errors, request_id = send(path, slate, key, dry_run=True, notes=None, sleep=sleep)
    if status != 200 or body.get("outcome") != "validated" or body.get("rejected"):
        print(f"STATION_UPLOAD=DRY_RUN_FAILED http={status} request={request_id} {body.get('message') or body.get('error')}")
        for e in (errors or [])[:10]:
            print(f"  row {e.get('row')}: {e.get('message')}")
        return 1
    print(f"Dry run OK: {body.get('accepted')} of {body.get('submitted')} rows accepted ({path.name})")
    if check_only:
        print("STATION_UPLOAD=CHECKED (nothing published)")
        return 0
    # No notes: the station answers any request carrying the documented `notes` field with
    # 400 "Malformed upload: Too many parts" (2026-12-05, dry run with and without notes).
    status, body, errors, request_id = send(path, slate, key, dry_run=False, notes=None, sleep=sleep)
    if status == 200 and body.get("outcome") == "published" and not body.get("partial"):
        print(f"STATION_UPLOAD=PUBLISHED rows={body.get('accepted')} cache={body.get('cacheRefresh')} "
              f"games={body.get('matchedGames')} request={request_id}")
        return 0
    print(f"STATION_UPLOAD=NOT_PUBLISHED http={status} stored={body.get('storedPredictions')} "
          f"request={request_id} {body.get('message') or body.get('error')}")
    return 1


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--slate-date", default=None, help="ET slate date (default: today)")
    parser.add_argument("--check", action="store_true", help="Dry run only; publish nothing")
    args = parser.parse_args(argv)
    return upload(args.slate_date or slate_today(), check_only=args.check)


if __name__ == "__main__":
    sys.exit(main())
