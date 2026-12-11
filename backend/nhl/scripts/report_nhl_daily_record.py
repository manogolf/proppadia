#!/usr/bin/env python3
"""Daily NHL record: yesterday's W/L and ROI for every graded prediction, with the season beside it.

Operator 2026-12-10: "so no daily w/l or financial reconciliation? yes that should be a daily record."

Reuses the weekly evaluation's governed rows and caches (`build_nhl_weekly_model_evaluation`):
production SOG and Points rows from the slate's reconciliation, both sides of each prediction, the best
price before the prediction at all books and at the operator's four books, and how many books priced both
sides of the line (market lines = 2+). Saves the same way; Moneyline and Puck Line W/L from the summary
(no price). The operator's placed station wagers come from the saved station dailies.

Each lane is reported per production model identity: a model's season column covers only the slates it
scored (operator: never mix a retired model's record into the present one).

Writes the git-ignored `artifacts/analysis/nhl/model_evaluation/daily/slate_date=<D>/` (`record.md`,
`rows.csv`, `summary.json`); the station wagers are the operator's own record, so nothing goes to docs/.
"""
from __future__ import annotations

import argparse
import json
import tempfile
from datetime import date, timedelta
from pathlib import Path

import numpy as np
import pandas as pd

from backend.nhl import two_sided_lines
from backend.nhl.scripts import build_nhl_weekly_model_evaluation as weekly
from backend.nhl.scripts import report_nhl_sog_points_price_view as price_view

ROOT = weekly.ROOT
OUT_ROOT = weekly.OUT_ROOT / "daily"
SEASON_START = "2026-09-29"   # first regular-season slate
# Traded lines first (operator: SOG 1.5, Points 0.5, then the rest of each lane).
LINE_ORDER = [("sog", 1.5), ("points", 0.5), ("sog", 2.5), ("sog", 3.5), ("points", 1.5), ("points", 2.5),
              ("saves", weekly.SAVES_ALL_LINES)]
SCOPES = (("All books", "decimal_price_all"), ("Four books", "decimal_price"))


def model_label(lane: str, summary: dict) -> str:
    if lane == "sog":
        return f"SOG {price_view.sog_identity(summary) or 'unknown'}"
    if lane == "points":
        return f"Points {(price_view.points_identity(summary) or 'unknown')[:8]}"
    return "Saves production"


def day_rows(day: str, summary: dict, load_candidates) -> pd.DataFrame:
    """Both sides of the day's graded SOG, Points and Saves predictions with prices and market books."""
    parts = []
    prices = None
    for lane in ("sog", "points"):
        rows = weekly._cached_rows(lane, day, summary["summary_identity"])
        if rows.empty:
            continue
        rows = rows.assign(lane=lane, slate_date=day)
        rows["win"] = rows.grading_state.eq("WIN").astype(int)
        rows["market_books"] = weekly.market_books(rows, weekly._cached_market_books(day, load_candidates).get(lane))
        if prices is None:
            prices = price_view._cached_prices(day, load_candidates)
        both = weekly.both_sides(rows)
        both["decimal_price"] = weekly.attach_prices(both, prices).to_numpy()
        both["decimal_price_all"] = weekly.attach_prices(both, prices, "all_books").to_numpy()
        parts.append(both.assign(model=model_label(lane, summary)))
    if day >= weekly.SAVES_START:
        saves = weekly.saves_ev_rows(day, load_candidates)
        if len(saves):
            saves = saves.assign(line=weekly.SAVES_ALL_LINES, model=model_label("saves", summary))
            saves["model_pick"] = saves.p_side.ge(0.5)
            parts.append(saves)
    keep = ["lane", "model", "slate_date", "game_id", "player_id", "line", "selected_side", "model_pick", "p_side",
            "win", "decimal_price", "decimal_price_all", "market_books"]
    return pd.concat(parts, ignore_index=True).reindex(columns=keep) if parts else pd.DataFrame(columns=keep)


def _roi(frame: pd.DataFrame, col: str) -> tuple[int, float | None]:
    priced = frame[frame[col].gt(1)]
    if priced.empty:
        return 0, None
    profit = np.where(priced.win.eq(1), priced[col] - 1, -1.0)
    return len(priced), float(profit.mean())


def _wl(frame: pd.DataFrame) -> str:
    return f"{int(frame.win.sum())}-{int(len(frame) - frame.win.sum())}"


def _fmt(n: int, roi: float | None) -> str:
    return "–" if roi is None else f"{roi * 100:+.1f}% ({n})"


def _ordered(frame: pd.DataFrame):
    for lane, line in LINE_ORDER:
        part = frame[frame.lane.eq(lane) & frame.line.eq(line)]
        if len(part):
            yield lane, line, part


def _line_name(lane: str, line: float) -> str:
    return "Saves (all lines)" if lane == "saves" else f"{'SOG' if lane == 'sog' else 'Points'} {line:g}"


def pick_table(day_part: pd.DataFrame, season_part: pd.DataFrame) -> list[str]:
    """The model's own side: W-L and ROI at the best price, day and season, per line and side."""
    lines = ["| Line | Side | Day W-L | Day ROI all | Day ROI four | Season W-L | Season ROI all | Season ROI four |",
             "|---|---|---:|---:|---:|---:|---:|---:|"]
    for lane, line, _ in _ordered(pd.concat([day_part, season_part])):
        for side in ("OVER", "UNDER", "BOTH"):
            d = day_part[day_part.lane.eq(lane) & day_part.line.eq(line)]
            s = season_part[season_part.lane.eq(lane) & season_part.line.eq(line)]
            if side != "BOTH":
                d, s = d[d.selected_side.eq(side)], s[s.selected_side.eq(side)]
            if not len(d) and not len(s):
                continue
            label = "**both**" if side == "BOTH" else side.title()
            lines.append(f"| {_line_name(lane, line)} | {label} | {_wl(d)} | {_fmt(*_roi(d, 'decimal_price_all'))} | "
                         f"{_fmt(*_roi(d, 'decimal_price'))} | {_wl(s)} | {_fmt(*_roi(s, 'decimal_price_all'))} | "
                         f"{_fmt(*_roi(s, 'decimal_price'))} |")
    return lines


def band_table(day_part: pd.DataFrame, season_part: pd.DataFrame, col: str) -> list[str]:
    """Every EV band at the scope's best price, both sides of every prediction (not only the model's pick)."""
    def banded(frame):
        r = frame[frame[col].gt(1)].copy()
        r["ev"] = (r.p_side * r[col] - 1).round(6)
        r["ev_band"] = pd.cut(r.ev, weekly.EV_EDGES, labels=weekly.EV_LABELS, right=False)
        return r
    d, s = banded(day_part), banded(season_part)
    lines = ["| Line | Side | EV band | Day W-L | Day ROI | Season W-L | Season ROI |", "|---|---|---|---:|---:|---:|---:|"]
    for lane, line, _ in _ordered(pd.concat([d, s])):
        for side in ("OVER", "UNDER"):
            for band in weekly.EV_LABELS:
                dd = d[d.lane.eq(lane) & d.line.eq(line) & d.selected_side.eq(side) & d.ev_band.eq(band)]
                ss = s[s.lane.eq(lane) & s.line.eq(line) & s.selected_side.eq(side) & s.ev_band.eq(band)]
                if not len(dd) and not len(ss):
                    continue
                lines.append(f"| {_line_name(lane, line)} | {side.title()} | {band} | {_wl(dd) if len(dd) else '–'} | "
                             f"{_fmt(*_roi(dd, col)) if len(dd) else '–'} | {_wl(ss)} | {_fmt(*_roi(ss, col))} |")
    return lines


def wager_lines(day: str, season_days: list[str]) -> list[str]:
    day_w = weekly.placed_wagers([day])
    season_w = pd.concat([weekly.placed_wagers([d]) for d in season_days], ignore_index=True)
    first = season_w.slate_date.min() if len(season_w) else None
    if season_w.empty:
        return ["No saved station dailies with graded NHL SOG/Points wagers."]
    def row(name, frame):
        if frame.empty:
            return f"| {name} | – | – | – | – |"
        staked, net = frame.amount.sum(), frame.net.sum()
        return f"| {name} | {_wl(frame)} | ${staked:,.2f} | ${net:+,.2f} | {net / staked * 100:+.1f}% |"
    out = ["| Wagers | W-L | Staked | Net P/L | ROI |", "|---|---:|---:|---:|---:|", row("Day, all", day_w)]
    for lane, line, _ in _ordered(season_w):
        part = day_w[day_w.lane.eq(lane) & day_w.line.eq(line)] if len(day_w) else day_w
        if len(part):
            out.append(row(f"Day, {_line_name(lane, line)}", part))
    out.append(row(f"Season to date ({first}..{day}, saved station files; SOG and Points)", season_w))
    for lane, line, part in _ordered(season_w):
        out.append(row(f"Season, {_line_name(lane, line)}", part))
    return out


def wagers_fingerprint(root: Path = weekly.DAILY_WAGERS) -> str | None:
    """Newest saved station daily, so a daily saved after the record rebuilds it."""
    files = sorted(root.glob("8rainstation_*.csv")) if root.is_dir() else []
    return f"{files[-1].name}:{files[-1].stat().st_mtime_ns}" if files else None


def build(day: str, out_root: Path = OUT_ROOT, *, if_changed: bool = False) -> dict:
    summary = weekly._summary(day)
    if summary is None:
        return {"status": "NOT_GRADED", "slate_date": day}
    existing = Path(out_root) / f"slate_date={day}" / "summary.json"
    if if_changed and existing.is_file():
        old = json.loads(existing.read_text())
        if (old.get("summary_identity") == summary["summary_identity"]
                and old.get("wagers_fingerprint") == wagers_fingerprint()):
            return {**old, "status": "CURRENT"}
    summaries = {d: s for d in weekly._days(SEASON_START, day) if (s := weekly._summary(d))}
    loaded: list = []

    def load_candidates() -> list:
        if not loaded:
            loaded.append(two_sided_lines.candidate_export.load_candidates(weekly.OPERATIONAL)[0])
        return loaded[0]

    frames = []
    for d in sorted(summaries):
        if d < weekly.TWO_SIDED_START:
            continue
        r = day_rows(d, summaries[d], load_candidates)
        if len(r):
            frames.append(r)
    rows = pd.concat(frames, ignore_index=True)
    today = rows[rows.slate_date.eq(day)]
    models_today = set(today.model)
    season = rows[rows.model.isin(models_today)]            # each model's own slates only
    starts = season.groupby("model").slate_date.min().to_dict()
    records = weekly.model_records({day: summaries[day]})
    out = Path(out_root) / f"slate_date={day}"
    out.mkdir(parents=True, exist_ok=True)
    today.to_csv(out / "rows.csv", index=False)
    md = [f"# NHL daily record — {day}", "",
          "Every graded prediction of the production models, at the best price before the prediction (all books, "
          "then BetOnline/Novig/Kalshi/Pinnacle). No vig removed from the price; ROI is per $1 play. "
          "Season = each model's own slates: " + ", ".join(f"{m} from {s}" for m, s in sorted(starts.items())) + ".", ""]
    for level, test in (("All lines", lambda f: f), ("Market lines (2+ books priced both sides)",
                                                       lambda f: f[f.market_books.fillna(0).ge(2)])):
        md += [f"## Model picks — {level}", ""]
        md += pick_table(test(today[today.model_pick.astype(bool)]), test(season[season.model_pick.astype(bool)]))
        md.append("")
    md += ["## Moneyline and Puck Line (W-L, no price)", "", "| Lane | Model | W-L |", "|---|---|---:|"]
    md += [f"| {r.lane} | {r.model} | {r.wins}-{r.losses} |" for r in records.itertuples()
           if r.lane in ("moneyline", "puck_line")]
    md += ["", "## Station wagers (placed, from the saved station dailies)", ""]
    md += wager_lines(day, sorted(d for d in summaries if d >= SEASON_START))
    market = lambda f: f[f.market_books.fillna(0).ge(2)]
    for scope, col in SCOPES:
        md += ["", f"## Every EV band, both sides, market lines — {scope}", ""]
        md += band_table(market(today), market(season), col)
    (out / "record.md").write_text("\n".join(md) + "\n")
    picks = today[today.model_pick.astype(bool)]
    result = {"status": "BUILT", "slate_date": day, "path": str((out / "record.md").relative_to(ROOT)),
              "summary_identity": summaries[day]["summary_identity"], "wagers_fingerprint": wagers_fingerprint(),
              "picks": {_line_name(lane, line): {"wl": _wl(p), "roi_all": _roi(p, "decimal_price_all")[1],
                                             "roi_four": _roi(p, "decimal_price")[1]}
                        for lane, line, p in _ordered(picks)}}
    (out / "summary.json").write_text(json.dumps(result, indent=2) + "\n")
    return result


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--slate", help="slate date YYYY-MM-DD (default: yesterday)")
    ap.add_argument("--if-changed", action="store_true",
                    help="skip when the slate's grades and the saved station dailies are unchanged")
    args = ap.parse_args()
    tempfile.tempdir = str(ROOT / "tmp")
    Path(tempfile.tempdir).mkdir(exist_ok=True)
    day = args.slate or (date.today() - timedelta(days=1)).isoformat()
    result = build(day, if_changed=args.if_changed)
    print("NHL_DAILY_RECORD=" + json.dumps(result))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
