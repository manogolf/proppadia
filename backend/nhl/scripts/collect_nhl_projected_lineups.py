"""Trial collection of NHL.com projected lineups (NHL Backlog P2.47).

NHL.com writers publish each day's projected forward lines, defense pairs,
goalies (probable starter first), scratches and injuries as one news article.
There is no API: the lineups are article text. This reads the article, saves
the page, parses each team's lineup by its fixed layout and matches names to
our player IDs through the slate's names file (team-scoped). Read-only: no
database access, no model input; only the input watch reads it (goalies and
regulars out, watch-only). Runs as a non-blocking step of each scheduled daily run until
``TRIAL_END``:

    ./bin/python backend/nhl/scripts/collect_nhl_projected_lineups.py [--slate-date YYYY-MM-DD]

Output: ``artifacts/operational/nhl/projected_lineups/season=<s>/slate_date=<d>/
observation=<utc>/`` with ``page.html``, ``lineups.csv``, ``status_reports.csv`` (from
2026-11-21) and ``observation_summary.json``.

Status reports (operator 2026-11-21, lineup-watch additions): each game's "Status report"
paragraph is kept and split into sentences; :func:`tag_status` labels each sentence by fixed
phrase rules (no interpretation) -- OUT, RETURNS, ROSTER_MOVE, STARTS_IN_GOAL,
GAME_TIME_DECISION, LINES -- and injury length (DAY_TO_DAY, WEEK_TO_WEEK, INJURED_RESERVE,
TIMELINE, NONCONTACT), and matches the game's players by name. Watch-only.
"""
from __future__ import annotations

import argparse
import json
import re
import time
import unicodedata
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import pandas as pd
import requests
from bs4 import BeautifulSoup

ROOT = Path(__file__).resolve().parents[3]
URL = "https://www.nhl.com/news/nhl-lineup-projections-2026-27-season"
OUT = ROOT / "artifacts/operational/nhl/projected_lineups"
NAMES = ROOT / "backend/nhl/exports/daily/names"
SCHEMA = "NHL_PROJECTED_LINEUPS_TRIAL_V1"
TRIAL_END = "2026-12-31"  # extended from 2026-11-30 (operator, 2026-12-01)
ATTEMPTS = 3
HEADERS = {"User-Agent": "Mozilla/5.0 (compatible; proppadia-lineup-trial)"}
# NHL.com headers use upper-case nicknames ("BLUE JACKETS (7-7-0) at SABRES (7-5-3)").
NICKNAMES = {
    "DUCKS": "ANA", "BRUINS": "BOS", "SABRES": "BUF", "FLAMES": "CGY", "HURRICANES": "CAR",
    "BLACKHAWKS": "CHI", "AVALANCHE": "COL", "BLUE JACKETS": "CBJ", "STARS": "DAL", "RED WINGS": "DET",
    "OILERS": "EDM", "PANTHERS": "FLA", "KINGS": "LAK", "WILD": "MIN", "CANADIENS": "MTL",
    "PREDATORS": "NSH", "DEVILS": "NJD", "ISLANDERS": "NYI", "RANGERS": "NYR", "SENATORS": "OTT",
    "FLYERS": "PHI", "PENGUINS": "PIT", "SHARKS": "SJS", "KRAKEN": "SEA", "BLUES": "STL",
    "LIGHTNING": "TBL", "MAPLE LEAFS": "TOR", "MAMMOTH": "UTA", "CANUCKS": "VAN",
    "GOLDEN KNIGHTS": "VGK", "CAPITALS": "WSH", "JETS": "WPG",
}
LABELS = ("scratched:", "injured:", "suspended:")
WEEKDAYS = {"MONDAY", "TUESDAY", "WEDNESDAY", "THURSDAY", "FRIDAY", "SATURDAY", "SUNDAY"}
# Neutral-site games read "vs." ("HURRICANES (14-3-2) vs. KRAKEN (9-6-1)") and the joiner's case
# varies ("JETS (8-8-3) AT STARS (10-5-2)"), both 2026-11-12.
# A header can lose its "at" ("BLUE JACKETS (9-14-1) PENGUINS (9-15-2)", 2026-11-30); both names must be teams.
GAME = re.compile(r"^(?P<away>[A-Z .'\-]+?) \((?:[\d-]+)\) (?:(?i:at|vs\.?) )?(?P<home>[A-Z .'\-]+?) \((?:[\d-]+)\)$")
# Names on a line or pair are joined by " -- ", but spacing slips ("Jeremy Lauzon--  Rasmus
# Andersson") and an en or em dash sometimes stands in ("Berkly Catton – Mackie Samoskevich"),
# both 2026-11-13. A single hyphen inside a name ("Ukko-Pekka") is not a separator.
SEPARATOR = re.compile(r"\s*--\s*|\s+[–—]\s+")
TEAM = re.compile(r"^(?P<team>.+?) projected lineup$", re.IGNORECASE)


def season_of(day: str) -> int:
    return int(day[:4]) if int(day[5:7]) >= 9 else int(day[:4]) - 1


def norm(name: str) -> str:
    text = unicodedata.normalize("NFKD", name).encode("ascii", "ignore").decode()
    return re.sub(r"[^a-z ]", "", text.lower().replace("-", " ")).strip()


def fetch(url: str = URL) -> str:
    error = None
    for attempt in range(ATTEMPTS):
        try:
            response = requests.get(url, headers=HEADERS, timeout=30)
            response.raise_for_status()
            return response.content.decode("utf-8")  # the page is UTF-8; requests may guess Latin-1
        except requests.RequestException as exc:  # ordinary retry with backoff
            error = exc
            time.sleep(5 * (attempt + 1))
    raise RuntimeError(f"PROJECTED_LINEUPS_FETCH_FAILED:{type(error).__name__}")


def article_times(html: str) -> dict:
    soup = BeautifulSoup(html, "lxml")
    for script in soup.select('script[type="application/ld+json"]'):
        try:
            data = json.loads(script.string or "")
        except json.JSONDecodeError:
            continue
        if data.get("@type") == "NewsArticle":
            return {"date_published": data.get("datePublished"), "date_modified": data.get("dateModified")}
    return {"date_published": None, "date_modified": None}


def parse(html: str) -> list[dict]:
    """One row per listed player: game, team, unit (F1-F4, D1-D3, G1-G2, EXTRA, SCRATCHED,
    INJURED, SUSPENDED).

    Single names after the defense pairs are the goalies, starter first. The article sometimes
    lists an extra skater alone there too (a seventh defenseman: Luke Schenn ahead of
    Vancouver's goalies, 2026-11-13), so of those single names the last two are G1 and G2 and
    any before them are EXTRA. A "Label:" line (Scratched, Injured, Suspended, ...) ends the
    goalies, so a suspended player listed after them is not read as one."""
    main = BeautifulSoup(html, "lxml").find("main")
    if main is None:
        return []
    lines = [t.replace("\xa0", " ").strip() for t in main.get_text("\n").split("\n")]
    lines = [t for t in lines if t]
    rows, game, team, day, forwards, pairs, closed = [], None, None, "TODAY", 0, 0, False
    # A bold "Scratched:" label renders as its own text node; join it to the next line.
    joined: list[str] = []
    for text in lines:
        last = joined[-1].lower() if joined else ""
        # An empty label is followed by the status report, never its body (2026-11-13: an empty
        # "Injured:" swallowed "Status report" and the next game's text stayed under the team).
        if text.lower().startswith("status report"):
            joined.append(text)
        elif last in LABELS or (last.startswith(LABELS) and last.endswith(",")):
            joined[-1] = f"{joined[-1]} {text}"
        else:
            joined.append(text)
    for text in joined:
        if text.upper() in WEEKDAYS:
            day, game, team = text.upper(), None, None
            continue
        found = GAME.match(text)
        if found and found["away"] in NICKNAMES and found["home"] in NICKNAMES:
            game = {"away": NICKNAMES[found["away"]], "home": NICKNAMES[found["home"]], "day": day}
            team = None
            continue
        found = TEAM.match(text)
        if found and game and found["team"].upper() in NICKNAMES:
            team, forwards, pairs, closed = NICKNAMES[found["team"].upper()], 0, 0, False
            continue
        if text.lower().startswith("status report"):
            # The status report closes the game, so an unread next header cannot inherit it.
            game = team = None
            continue
        if team is None:
            continue
        base = {"day": game["day"], "away": game["away"], "home": game["home"], "team_code": team}
        if SEPARATOR.search(text):
            names = [n.strip() for n in SEPARATOR.split(text)]
            if len(names) == 3:
                forwards += 1
                rows += [{**base, "unit": f"F{forwards}", "slot": i + 1, "name": n} for i, n in enumerate(names)]
            elif len(names) == 2:
                pairs += 1
                rows += [{**base, "unit": f"D{pairs}", "slot": i + 1, "name": n} for i, n in enumerate(names)]
            continue
        if re.match(r"^[A-Za-z][A-Za-z ]{2,30}:", text):
            closed = True  # any label ends the goalies
        for label in ("Scratched", "Injured", "Suspended"):
            if text.lower().startswith(label.lower() + ":"):
                body = text.split(":", 1)[1].strip()
                if body.lower().rstrip(".") != "none":
                    for item in re.split(r",(?![^(]*\))", body):
                        name, _, note = item.strip().partition(" (")
                        if name:
                            rows.append({**base, "unit": label.upper(), "slot": None, "name": name.strip(),
                                         "note": note.rstrip(")") or None})
                break
        else:
            # Single names after the defense pairs: goalies, or an extra skater (see above).
            if pairs and not closed and re.fullmatch(r"[A-Za-zÀ-ÿ.'\- ]{3,40}", text) and " " in text:
                rows.append({**base, "unit": "SINGLE", "slot": 1, "name": text})
    # An 11-forward lineup lists its last forward line with two names ("Jeffrey Viel --
    # Zemgus Girgensons", Tampa Bay 2026-11-08), read above as a fourth defense pair: with
    # three forward lines and four pairs, the first pair is forward line F4.
    units: dict[tuple, list[dict]] = {}
    for row in rows:
        units.setdefault((row["day"], row["away"], row["home"], row["team_code"]), []).append(row)
    for group in units.values():
        lines = {r["unit"] for r in group if r["unit"][0] in "FD" and r["unit"][1:].isdigit()}
        if lines >= {"F3", "D4"} and "F4" not in lines:
            for r in group:
                if r["unit"][0] == "D" and r["unit"][1:].isdigit():
                    r["unit"] = "F4" if r["unit"] == "D1" else f"D{int(r['unit'][1:]) - 1}"
    singles: dict[tuple, list[dict]] = {}
    for row in rows:
        if row["unit"] == "SINGLE":
            singles.setdefault((row["day"], row["away"], row["home"], row["team_code"]), []).append(row)
    for group in singles.values():
        for i, row in enumerate(group):
            back = len(group) - i  # 2 = second to last, 1 = last
            row["unit"] = "EXTRA" if back > 2 else f"G{len(group) - back + 1 - max(len(group) - 2, 0)}"
    return rows


# --- Status reports (2026-11-21) -------------------------------------------------------------
END_TEXT = ("fantasy hockey", "nhl.com fantasy", "projected lineups")
# Sentences are joined by "..." or "…" on the page; a period followed by a capital also ends one.
SENTENCE = re.compile(r"\s*(?:\.\.\.|…)\s*|(?<=[.!?])\s+(?=[A-Z\u2018\u201c\"])")
TAG_RULES = {
    "OUT": ("will miss", "won't play", "will not play", "not expected to play", "is out", "ruled out", "out for",
            "placed on injured reserve", "will be a healthy scratch", "will come out", "not traveling",
            "will sit", "suspended", "won't dress", "will not dress", "missed", "has missed",
            "not expected to return", "will not return", "won't return", "not ready to return",
            "not expected to dress", "unlikely to play", "unlikely to return"),
    "RETURNS": ("will return", "will play", "expected to return", "will enter the lineup", "will rejoin",
                "back in the lineup", "will replace", "will be back", "activated", "will dress", "could return",
                "will be available", "could enter the lineup"),
    "ROSTER_MOVE": ("recalled", "called up", "assigned to", "loaned", "reassigned", "debut", "claimed",
                    "signed", "sent down", "acquired"),
    "STARTS_IN_GOAL": ("will start", "will be in goal", "start in goal", "gets the start", "expected to start",
                       "straight start", "make the start", "get the start"),
    "GAME_TIME_DECISION": ("game-time decision", "game time decision"),
    "LINES": ("line", "pair", "move up", "moved up", "skate at", "juggled", "tweaked", "will center"),
}
# Cut from a sentence before the RETURNS phrases are matched (2026-12-12): "not expected to return", and
# what follows "not sure", "not confirm" or "not (yet) known" ("not sure whether Hughes will play").
NOT_RETURNING = re.compile(r"\bnot expected to return\b|\bnot (?:yet )?(?:sure|confirm|known)\b[^;]*")
LENGTH_RULES = {
    "DAY_TO_DAY": ("day to day", "day-to-day"),
    "WEEK_TO_WEEK": ("week to week", "week-to-week"),
    "INJURED_RESERVE": ("injured reserve",),
    "NONCONTACT": ("noncontact", "non-contact"),
}
TIMELINE = re.compile(r"\b(?:\d+|one|two|three|four|five|six|seven|eight|nine|ten|several|a couple of|couple of)"
                      r"\s+(?:more\s+|straight\s+|consecutive\s+)?(?:games?|weeks?|months?|days?)\b|rest of the season|"
                      r"\bre-?evaluated\b|\bweeks\b|\bmonths\b")


def status_reports(html: str) -> list[dict]:
    """One row per game: the article day, teams and the game's "Status report" paragraph."""
    main = BeautifulSoup(html, "lxml").find("main")
    if main is None:
        return []
    lines = [t.replace("\xa0", " ").strip() for t in main.get_text("\n").split("\n")]
    lines = [t for t in lines if t]
    out, game, day, collecting, text = [], None, "TODAY", False, []

    def close():
        if game and text:
            out.append({**game, "text": " ".join(text).strip()})

    for line in lines:
        found = GAME.match(line)
        header = (line.upper() in WEEKDAYS or (found and found["away"] in NICKNAMES and found["home"] in NICKNAMES)
                  or TEAM.match(line) or line.lower().startswith(END_TEXT))
        if collecting and header:
            close()
            collecting, text = False, []
        if line.upper() in WEEKDAYS:
            day, game = line.upper(), None
            continue
        if found and found["away"] in NICKNAMES and found["home"] in NICKNAMES:
            game = {"day": day, "away": NICKNAMES[found["away"]], "home": NICKNAMES[found["home"]]}
            continue
        if line.lower().startswith("status report"):
            collecting, text = True, []
            rest = line[len("status report"):].strip(" :")
            if rest:
                text.append(rest)
            continue
        if collecting:
            text.append(line)
    if collecting:
        close()
    return out


def tag_status(text: str, players: pd.DataFrame) -> list[dict]:
    """Split a status paragraph into sentences; tag each by phrase rules and match player names.

    players: the game's roster rows (player_id, full_name, last_name, team_code). A player matches
    on his full name, or his last name as a whole word (same last name on both teams: both kept)."""
    rows = []
    roster = [] if players is None else [
        (int(r.player_id), str(r.full_name), str(r.last_name), str(r.team_code)) for r in players.itertuples(index=False)]
    for sentence in (s.strip(" .").replace("\u2019", "'") for s in SENTENCE.split(text or "")):
        if len(sentence) < 8:
            continue
        low = sentence.lower()
        returning = NOT_RETURNING.sub(" ", low)
        tags = [t for t, keys in TAG_RULES.items() if any(k in (returning if t == "RETURNS" else low) for k in keys)]
        length = [t for t, keys in LENGTH_RULES.items() if any(k in low for k in keys)]
        if TIMELINE.search(low) and ("OUT" in tags or length or "injur" in low or "miss" in low):
            length.append("TIMELINE")
        found = []
        for pid, full, last, team in roster:
            if full in sentence or (len(last) > 2 and re.search(rf"\b{re.escape(last)}\b", sentence)):
                found.append({"player_id": pid, "name": full, "team_code": team})
        rows.append({"sentence": sentence, "tags": tags, "length": length, "players": found})
    return rows


def _edits(a: str, b: str) -> int:
    """Levenshtein distance (insert, delete, substitute)."""
    row = list(range(len(b) + 1))
    for i, ca in enumerate(a, 1):
        prev, row[0] = row[0], i
        for j, cb in enumerate(b, 1):
            prev, row[j] = row[j], min(row[j] + 1, row[j - 1] + 1, prev + (ca != cb))
    return row[-1]


def _near_spelling(key: str, team_names: pd.DataFrame) -> list:
    """Team players with the same first name whose last name is 1-2 letters off a 5+ letter
    listed last name (NHL.com typos such as "David Pastrnl", "Michael Eyssiont")."""
    first, _, listed_last = key.partition(" ")
    if len(listed_last) < 5:
        return []
    return [p for k, last, p in zip(team_names.key, team_names["last"], team_names.player_id)
            if k.split(" ")[0] == first and _edits(listed_last, last) <= 2]


# Row position from the listed unit (F1-F4, D1-D3, G1-G2) or a source position code (Daily
# Faceoff: c, lw, rw, ld, rd, g).
_POSITION_CODES = {"c": "F", "lw": "F", "rw": "F", "f": "F", "w": "F", "ld": "D", "rd": "D", "d": "D", "g": "G"}


def row_position(unit: Any = None, code: Any = None) -> str | None:
    if isinstance(code, str) and code.lower() in _POSITION_CODES:
        return _POSITION_CODES[code.lower()]
    if isinstance(unit, str) and re.match(r"^[FDG]\d$", unit):
        return unit[0]
    return None


def slate_positions(day: str) -> dict[int, str]:
    """F or D per skater this season before ``day`` (the input watch's graded-SOG source)."""
    from backend.nhl.input_watch import season_positions
    try:
        return season_positions(ROOT / "artifacts/operational/nhl", day)
    except (OSError, ValueError, KeyError):  # positions only break name ties; none means AMBIGUOUS_NAME
        return {}


def match_names(rows: pd.DataFrame, names: pd.DataFrame, positions: dict[int, str] | None = None) -> pd.DataFrame:
    """Team-scoped match: full name, then a unique last name on that team, then a unique
    last name starting with the listed one (4+ letters; catches typos such as "Troub"), then a
    unique same-first-name player whose last name is 1-2 letters off (typos such as "Pastrnl").

    Two players on one team with the same name (VAN's Elias Pettersson, center 8480012 and
    defenseman 8483678; Daily Faceoff lists the defenseman as "Elias Nils Pettersson") are told
    apart only by position: the row's unit or position code against ``positions`` (player ID ->
    F, D or G). Otherwise the row is ``AMBIGUOUS_NAME`` with no ID, never guessed (before
    2026-11-22 the last listed player silently won, so both were matched to the defenseman)."""
    names = names.assign(key=names.full_name.map(norm), last=names.last_name.map(norm),
                         first=names.full_name.map(lambda n: norm(n).split(" ")[0]))
    positions = positions or {}
    full_counts = names.groupby(["team_code", "key"]).player_id.nunique()
    full = {(t, k): p for t, k, p in zip(names.team_code, names.key, names.player_id)
            if full_counts.get((t, k), 0) == 1}
    last_counts = names.groupby(["team_code", "last"]).player_id.nunique()
    last = {(t, k): p for t, k, p in zip(names.team_code, names["last"], names.player_id)
            if last_counts.get((t, k), 0) == 1}
    units = rows["unit"] if "unit" in rows else pd.Series([None] * len(rows), index=rows.index)
    codes = rows["position"] if "position" in rows else pd.Series([None] * len(rows), index=rows.index)
    ids, how = [], []
    for team, name, unit, code in zip(rows.team_code, rows.name, units, codes):
        key = norm(name)
        same = names[names.team_code.eq(team) & names["last"].eq(key.split(" ")[-1])
                     & names["first"].eq(key.split(" ")[0])] if key else names.iloc[0:0]
        if (team, key) in full:
            ids.append(full[(team, key)]); how.append("FULL_NAME")
        elif same.player_id.nunique() > 1:
            pos = row_position(unit, code)
            hits = [int(p) for p in same.player_id.unique() if pos and positions.get(int(p)) == pos]
            if len(hits) == 1:
                ids.append(hits[0]); how.append("NAME_AND_POSITION")
            else:
                ids.append(None); how.append("AMBIGUOUS_NAME")
        elif (team, key.split(" ")[-1]) in last:
            ids.append(last[(team, key.split(" ")[-1])]); how.append("LAST_NAME")
        elif len(stem := key.split(" ")[-1]) >= 4 and len(hits := names[names.team_code.eq(team)
                                                                       & names["last"].str.startswith(stem)]) == 1:
            ids.append(hits.player_id.iloc[0]); how.append("LAST_NAME_PREFIX")
        elif len(near := _near_spelling(key, names[names.team_code.eq(team)])) == 1:
            ids.append(near[0]); how.append("NEAR_SPELLING")
        else:
            ids.append(None); how.append("UNMATCHED")
    return rows.assign(player_id=pd.array(ids, dtype="Int64"), match=how)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--slate-date", default=datetime.now(ZoneInfo("America/New_York")).strftime("%Y-%m-%d"))
    parser.add_argument("--html", type=Path, help="parse a saved page instead of fetching")
    parser.add_argument("--output-root", type=Path, default=OUT)
    args = parser.parse_args()
    day = args.slate_date
    if day > TRIAL_END and not args.html:
        print(f"NHL_PROJECTED_LINEUPS=SKIPPED_TRIAL_ENDED end={TRIAL_END}")
        return 0
    fetched = datetime.now(timezone.utc)
    html = args.html.read_text() if args.html else fetch()
    rows = pd.DataFrame(parse(html))
    names_path = NAMES / f"names_{day}.csv"
    slate = pd.read_csv(names_path) if names_path.is_file() else pd.DataFrame(
        columns=["player_id", "full_name", "last_name", "team_code", "game_id"])
    slate_teams = set(slate.team_code)
    if not rows.empty:
        rows["on_slate"] = rows.day.eq("TODAY") & rows.team_code.isin(slate_teams)
        rows = match_names(rows, slate, slate_positions(day)) if len(slate) else rows.assign(player_id=pd.NA, match="NO_NAMES_FILE")
    tonight = rows[rows.on_slate] if not rows.empty else rows
    listed = tonight[tonight.unit.str.match(r"^[FDG]\d$")] if not tonight.empty else tonight
    slate_games = int(slate.game_id.nunique()) if len(slate) else 0
    covered = int(tonight.drop_duplicates(["away", "home"]).shape[0]) if not tonight.empty else 0
    summary = {
        "schema_version": SCHEMA, "slate_date": day, "source_url": URL,
        "fetched_at_utc": fetched.isoformat().replace("+00:00", "Z"), **article_times(html),
        "slate_games": slate_games, "slate_games_with_lineups": covered,
        "teams_with_lineups": int(tonight.team_code.nunique()) if not tonight.empty else 0,
        "lineup_players": int(len(listed)),
        "matched": int(listed.match.isin(["FULL_NAME", "LAST_NAME", "LAST_NAME_PREFIX", "NAME_AND_POSITION"]).sum()) if len(listed) else 0,
        "matched_by": listed.match.value_counts().to_dict() if len(listed) else {},
        "unmatched": sorted(f"{t}:{n}" for t, n, m in zip(listed.team_code, listed.name, listed.match)
                            if m == "UNMATCHED") if len(listed) else [],
        "other_day_rows": int((~rows.on_slate).sum()) if not rows.empty else 0,
        "names_file": str(names_path.relative_to(ROOT)) if names_path.is_file() else None,
        "database_writes": 0, "trial_end": TRIAL_END,
    }
    summary["status"] = ("NO_SLATE" if not slate_games else "COMPLETE" if covered == slate_games
                         else "PARTIAL" if covered else "NO_LINEUPS_PARSED")
    stamp = fetched.strftime("%Y%m%dT%H%M%SZ")
    out = args.output_root / f"season={season_of(day)}" / f"slate_date={day}" / f"observation={stamp}"
    out.mkdir(parents=True, exist_ok=False)
    (out / "page.html").write_text(html)
    rows.to_csv(out / "lineups.csv", index=False)
    pd.DataFrame(status_reports(html), columns=["day", "away", "home", "text"]).to_csv(out / "status_reports.csv", index=False)
    (out / "observation_summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    print("NHL_PROJECTED_LINEUPS=" + json.dumps({k: summary[k] for k in (
        "status", "slate_games", "slate_games_with_lineups", "lineup_players", "matched")} | {"path": str(out)}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
