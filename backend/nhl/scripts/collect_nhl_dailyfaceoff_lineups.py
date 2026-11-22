"""Trial collection of Daily Faceoff line combinations, with power-play units (NHL Backlog P2.64).

Research (2026-11-22, `tmp/points_lines_hist/`): on 2025 the night's actual power-play
deployment and linemates close most of the Points 0.5 gap to the market, and the previous
game's deployment about half. The NHL.com projected-lineups article (P2.47) lists lines,
pairs, goalies, scratches and injuries but no power-play units. Daily Faceoff's team pages
list forward lines, defense pairs, goalies, 1st/2nd power-play and penalty-kill units and
injuries, with a "last updated" time and a source (a team or NHL.com article, a beat
reporter, or "Last Game" when the page only repeats the previous game's deployment).

Each team page embeds its data as JSON (``__NEXT_DATA__``); this reads it, keeps the raw
combinations JSON, writes one row per listed player and matches names to our player IDs
through the slate's names file (team-scoped, the P2.47 matcher). Only slate teams are fetched
(all 32 without a names file), one second apart, with ordinary retries. Read-only: no
database access, no model input, not read by the input watch. Runs as a non-blocking step of
each scheduled daily run and of the late lineup watch until ``TRIAL_END``:

    ./bin/python backend/nhl/scripts/collect_nhl_dailyfaceoff_lineups.py [--slate-date YYYY-MM-DD]

Output: ``artifacts/operational/nhl/projected_lineups/dailyfaceoff/season=<s>/slate_date=<d>/
observation=<utc>/`` with ``combinations.json`` (raw, per team), ``lineups.csv`` and
``observation_summary.json``. ``source_kind`` is LAST_GAME when the page's source is the
previous game, otherwise REPORT.
"""
from __future__ import annotations

import argparse
import json
import re
import time
from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import pandas as pd
import requests

from backend.nhl.scripts import collect_nhl_projected_lineups as nhlcom

ROOT = Path(__file__).resolve().parents[3]
BASE = "https://www.dailyfaceoff.com/teams/{slug}/line-combinations"
OUT = ROOT / "artifacts/operational/nhl/projected_lineups/dailyfaceoff"
SCHEMA = "NHL_DAILYFACEOFF_LINEUPS_TRIAL_V1"
TRIAL_END = "2026-12-31"  # operator 2026-11-22: "add daily faceoff trial"
ATTEMPTS = 3
PAUSE_SECONDS = 1.0
SLUGS = {
    "ANA": "anaheim-ducks", "BOS": "boston-bruins", "BUF": "buffalo-sabres", "CGY": "calgary-flames",
    "CAR": "carolina-hurricanes", "CHI": "chicago-blackhawks", "COL": "colorado-avalanche",
    "CBJ": "columbus-blue-jackets", "DAL": "dallas-stars", "DET": "detroit-red-wings", "EDM": "edmonton-oilers",
    "FLA": "florida-panthers", "LAK": "los-angeles-kings", "MIN": "minnesota-wild", "MTL": "montreal-canadiens",
    "NSH": "nashville-predators", "NJD": "new-jersey-devils", "NYI": "new-york-islanders",
    "NYR": "new-york-rangers", "OTT": "ottawa-senators", "PHI": "philadelphia-flyers",
    "PIT": "pittsburgh-penguins", "SJS": "san-jose-sharks", "SEA": "seattle-kraken", "STL": "st-louis-blues",
    "TBL": "tampa-bay-lightning", "TOR": "toronto-maple-leafs", "UTA": "utah-mammoth",
    "VAN": "vancouver-canucks", "VGK": "vegas-golden-knights", "WSH": "washington-capitals", "WPG": "winnipeg-jets",
}
NEXT_DATA = re.compile(r'<script id="__NEXT_DATA__" type="application/json">(.*?)</script>', re.S)
# Daily Faceoff group -> our unit labels (P2.47 style; G1 = listed first).
UNITS = {"f1": "F1", "f2": "F2", "f3": "F3", "f4": "F4", "d1": "D1", "d2": "D2", "d3": "D3",
         "pp1": "PP1", "pp2": "PP2", "pk1": "PK1", "pk2": "PK2", "ir": "INJURED"}


def fetch(url: str) -> str:
    error = None
    for attempt in range(ATTEMPTS):
        try:
            response = requests.get(url, headers=nhlcom.HEADERS, timeout=30)
            response.raise_for_status()
            return response.content.decode("utf-8")
        except requests.RequestException as exc:  # ordinary retry with backoff
            error = exc
            time.sleep(5 * (attempt + 1))
    raise RuntimeError(f"DAILYFACEOFF_FETCH_FAILED:{type(error).__name__}")


def combinations(html: str) -> dict:
    match = NEXT_DATA.search(html)
    if not match:
        raise ValueError("DAILYFACEOFF_NO_NEXT_DATA")
    return json.loads(match.group(1))["props"]["pageProps"]["combinations"]


def source_kind(source_name: str | None) -> str:
    return "LAST_GAME" if (source_name or "").strip().lower().startswith("last game") else "REPORT"


def rows_for(team_code: str, combo: dict) -> list[dict]:
    """One row per listed player and group. Goalies are G1, G2, ... in listed order."""
    rows, goalie = [], 0
    for p in combo.get("players") or []:
        group = (p.get("groupIdentifier") or "").lower()
        if group == "g":
            goalie += 1
            unit = f"G{goalie}"
        else:
            unit = UNITS.get(group, group.upper() or "OTHER")
        rows.append({"team_code": team_code, "unit": unit, "name": p.get("name"),
                     "position": p.get("positionIdentifier"), "injury_status": p.get("injuryStatus"),
                     "game_time_decision": bool(p.get("gameTimeDecision")), "dfo_player_id": p.get("playerId"),
                     "source_name": combo.get("sourceName"), "source_url": combo.get("source"),
                     "source_kind": source_kind(combo.get("sourceName")), "updated_at": combo.get("updatedAt")})
    return rows


def resolve(frame: pd.DataFrame, slate: pd.DataFrame, positions: dict[int, str]) -> pd.DataFrame:
    """Match names (P2.47 matcher, position breaks same-name ties), with two Daily Faceoff steps.

    Power-play, penalty-kill and injured rows carry a slot code ("sk3", "ir2") instead of a
    position, so each Daily Faceoff player's position is carried from his line or pair row.
    A same-name row still ambiguous then takes the one teammate of that name not already matched
    to a different Daily Faceoff player (``NAME_BY_ELIMINATION``; VAN 2026-11-22: the injured
    center once the defenseman "Elias Nils Pettersson" is matched)."""
    known = frame[frame.position.str.lower().isin(["c", "lw", "rw", "ld", "rd", "g"])]
    carried = dict(zip(known.dfo_player_id, known.position))
    frame = frame.assign(position=[carried.get(i, p) for i, p in zip(frame.dfo_player_id, frame.position)])
    frame = nhlcom.match_names(frame, slate, positions)
    by_dfo = frame.dropna(subset=["player_id"]).groupby("dfo_player_id").player_id.first()
    frame["player_id"] = [by_dfo.get(d, p) for d, p in zip(frame.dfo_player_id, frame.player_id)]
    frame["match"] = [m if m != "AMBIGUOUS_NAME" or d not in by_dfo else "SAME_DFO_PLAYER"
                      for d, m in zip(frame.dfo_player_id, frame.match)]
    names = slate.assign(key=slate.full_name.map(nhlcom.norm))
    for i in frame.index[frame.match.eq("AMBIGUOUS_NAME")]:
        r = frame.loc[i]
        first, last = nhlcom.norm(r["name"]).split(" ")[0], nhlcom.norm(r["name"]).split(" ")[-1]
        same = set(names[names.team_code.eq(r.team_code) & names.key.str.startswith(first + " ")
                         & names.key.str.endswith(" " + last)].player_id.astype("int64"))
        others = frame[frame.team_code.eq(r.team_code) & frame.dfo_player_id.ne(r.dfo_player_id)].player_id.dropna()
        left = same - set(others.astype("int64"))
        if len(left) == 1:
            frame.loc[frame.dfo_player_id.eq(r.dfo_player_id), ["player_id", "match"]] = [left.pop(), "NAME_BY_ELIMINATION"]
    return frame


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--slate-date", default=datetime.now(ZoneInfo("America/New_York")).strftime("%Y-%m-%d"))
    parser.add_argument("--output-root", type=Path, default=OUT)
    args = parser.parse_args()
    day = args.slate_date
    if day > TRIAL_END:
        print(f"NHL_DAILYFACEOFF_LINEUPS=SKIPPED_TRIAL_ENDED end={TRIAL_END}")
        return 0
    names_path = nhlcom.NAMES / f"names_{day}.csv"
    slate = pd.read_csv(names_path) if names_path.is_file() else pd.DataFrame(
        columns=["player_id", "full_name", "last_name", "team_code", "game_id"])
    teams = sorted(set(slate.team_code) & set(SLUGS)) if len(slate) else sorted(SLUGS)
    fetched = datetime.now(timezone.utc)
    raw, rows, failed = {}, [], {}
    for i, team in enumerate(teams):
        if i:
            time.sleep(PAUSE_SECONDS)
        try:
            combo = combinations(fetch(BASE.format(slug=SLUGS[team])))
        except (RuntimeError, ValueError, KeyError, json.JSONDecodeError) as exc:
            failed[team] = str(exc)[:120]
            continue
        raw[team] = combo
        rows += rows_for(team, combo)
    frame = pd.DataFrame(rows)
    if len(frame):
        frame = resolve(frame, slate, nhlcom.slate_positions(day)) if len(slate) else frame.assign(player_id=pd.NA, match="NO_NAMES_FILE")
    skaters = frame[frame.unit.str.match(r"^(F\d|D\d|G\d|PP\d)$")] if len(frame) else frame
    summary = {
        "schema_version": SCHEMA, "slate_date": day, "source": "dailyfaceoff.com team line-combinations pages",
        "fetched_at_utc": fetched.isoformat().replace("+00:00", "Z"), "teams_requested": len(teams),
        "teams_fetched": len(raw), "failed": failed,
        "teams_with_pp_units": int(frame[frame.unit.eq("PP1")].team_code.nunique()) if len(frame) else 0,
        "source_kind_by_team": {t: source_kind(c.get("sourceName")) for t, c in raw.items()},
        "updated_at_by_team": {t: c.get("updatedAt") for t, c in raw.items()},
        "listed_players": int(len(skaters)),
        "matched": int((~skaters.match.isin(["UNMATCHED", "AMBIGUOUS_NAME"])).sum()) if len(skaters) and "match" in skaters else 0,
        "unmatched": sorted(f"{t}:{n}" for t, n, m in zip(skaters.team_code, skaters.name, skaters.match)
                            if m in ("UNMATCHED", "AMBIGUOUS_NAME")) if len(skaters) and "match" in skaters else [],
        "names_file": str(names_path.relative_to(ROOT)) if names_path.is_file() else None,
        "database_writes": 0, "trial_end": TRIAL_END,
    }
    summary["status"] = ("COMPLETE" if teams and len(raw) == len(teams) else "PARTIAL" if raw else "FAILED")
    stamp = fetched.strftime("%Y%m%dT%H%M%SZ")
    out = args.output_root / f"season={nhlcom.season_of(day)}" / f"slate_date={day}" / f"observation={stamp}"
    out.mkdir(parents=True, exist_ok=False)
    (out / "combinations.json").write_text(json.dumps(raw, indent=1) + "\n")
    frame.to_csv(out / "lineups.csv", index=False)
    (out / "observation_summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    print("NHL_DAILYFACEOFF_LINEUPS=" + json.dumps({k: summary[k] for k in (
        "status", "teams_requested", "teams_fetched", "teams_with_pp_units", "listed_players", "matched")} | {"path": str(out)}))
    return 0 if raw or not teams else 1


if __name__ == "__main__":
    raise SystemExit(main())
