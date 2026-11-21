#!/usr/bin/env python3
"""Score one MLB slate with the adopted strikeout blend (MLB 2027 off-season, 2026-11-21) -- REPLAY stage.

Research only, read-only (no database writes; writes one folder under
artifacts/analysis/mlb/strikeout_blend_slates/<date>/). Operator 2026-11-21: build the live scoring path
for the adopted strikeout candidate (wager filters first: none adopted beyond the regular-start rule).

This stage replays a completed date end to end from the same files the live path will use:
  market    the day's Odds API snapshots in backend/mlb/exports/odds_history/<date>/odds_*.json (the
            five daily captures); per event the latest snapshot before first pitch; per pitcher the
            main strikeout line (most books quoting both sides; hold <= 1.15; 2+ books), median
            no-vig P(Over); REGULAR START = a main pitcher-outs line from 2+ books;
  model     the saved candidate (`candidate_2022_2026_milb.joblib`) or, for the parity check, the
            walk-forward fit for that season (2022 to the season before);
  blend     logit p = logit market + w x (logit model - logit market); w from the blend spec
            (0.4752) or, with --model walkforward, that season's walk-forward weight;
  inputs    REPLAY ONLY: the research inputs for that date's starts (`starts.csv.gz` + minor-league
            inputs), built from completed games strictly before the date.
--check compares market, model and blend with the research rows for the same starts.

Live stage (2026-11-21, operator: "Build live stage now"):
  --inputs asof   inputs for the date's probable starters built from games strictly before the date
                  (StatsAPI schedule with probablePitcher and lineups; posted batting order, else the
                  team's previous starting nine, flagged; a placeholder start row per probable starter so
                  the research input functions compute exactly as in training). Parity: 2025-08-15 as-of
                  reproduces the research rows on all 22 regular starts.
  --ledger        append the slate to the paper-tracking prediction ledger (append-only; one row per
                  start per run; DH-forward helpers) -- only with --inputs asof and --model candidate;
  --grade DATE    final strikeouts from the StatsAPI boxscore for that date's ledger starts into the
                  outcome ledger (final games only);
  --report        latest pregame prediction per start joined to outcomes: blend and market log loss,
                  W/L of the blend's side by lean.
Ledgers: backend/mlb/data/research/strikeout_blend_shadow/v1/ (git-ignored; --ledger-dir overrides).
Before use each morning the normalized platform must hold Statcast through yesterday (acquire the new
chunk, rebuild normalized v2) and the current month's transactions must be re-fetched.

    ./bin/python backend/mlb/scripts/score_mlb_strikeout_blend_slate.py --date 2025-08-15 --model walkforward --check
    ./bin/python backend/mlb/scripts/score_mlb_strikeout_blend_slate.py --date 2027-04-01 --inputs asof --ledger
    ./bin/python backend/mlb/scripts/score_mlb_strikeout_blend_slate.py --grade 2027-04-01
    ./bin/python backend/mlb/scripts/score_mlb_strikeout_blend_slate.py --report
"""
from __future__ import annotations

import argparse
import glob
import importlib.util
import json
import sys
from pathlib import Path

import joblib
import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))


def _load(name, rel):
    spec = importlib.util.spec_from_file_location(name, ROOT / "backend/mlb/scripts" / rel)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


wf = _load("wf", "research_mlb_strikeout_walk_forward.py")
milb = _load("milb", "research_mlb_strikeout_minor_league_priors.py")
k = wf.k
HIST = ROOT / "backend/mlb/exports/odds_history"
OUT = ROOT / "artifacts/analysis/mlb/strikeout_blend_slates"
CAND = k.OUT / "walk_forward"
WALK_FORWARD_W = {2025: 0.441, 2026: 0.4345}       # research_mlb_strikeout_blend_test.py fits (2024; 2024-25)


def slate_quotes(day: str, markets: set[str]) -> pd.DataFrame:
    """Per book, side and point: each event's latest snapshot before first pitch THAT CARRIES the markets.

    The folder also holds other captures under `odds_*.json` (full-game totals from 2026-08-06, Pinnacle
    main markets); taken without the market check, their later snapshots shadowed the player-prop
    snapshots and pitcher lines dropped from about 25 to 3-10 pitchers a day (found 2026-11-21)."""
    best = {}
    for f in glob.glob(str(HIST / day / "odds_*.json")):
        try:
            j = json.load(open(f))
        except Exception:
            continue
        events = j.get("events") if isinstance(j, dict) else j
        cap = j.get("captured_at_utc") if isinstance(j, dict) else None
        if not events:
            continue
        cap = pd.Timestamp(cap) if cap else pd.Timestamp("1970-01-01", tz="UTC")
        for e in events:
            if not isinstance(e, dict) or "commence_time" not in e or cap >= pd.Timestamp(e["commence_time"]):
                continue
            if not any(m.get("key") in markets for b in e.get("bookmakers", []) for m in b.get("markets", [])):
                continue
            if e.get("id") not in best or best[e["id"]][0] < cap:
                best[e["id"]] = (cap, e)
    rows = []
    for cap, e in best.values():
        for b in e.get("bookmakers", []):
            for m in b.get("markets", []):
                if m.get("key") not in markets:
                    continue
                if m.get("last_update") and pd.Timestamp(m["last_update"]) >= pd.Timestamp(e["commence_time"]):
                    continue
                for o in m.get("outcomes", []):
                    rows.append((e["commence_time"], b["key"], m["key"], o.get("description"), o.get("name"), o.get("point"), o.get("price")))
    return pd.DataFrame(rows, columns=["commence", "book", "market", "pitcher", "side", "point", "price"])


def main_lines(q: pd.DataFrame, market: str) -> pd.DataFrame:
    """Median no-vig P(Over) per pitcher and point (2+ books, hold <= 1.15); the main line = most books."""
    q = q[q.market.eq(market)].copy()
    if q.empty:
        return pd.DataFrame(columns=["game_date", "who", "point", "market_p_over", "books"])
    q["commence"] = pd.to_datetime(q.commence, utc=True)
    q["game_date"] = q.commence.dt.tz_convert("America/New_York").dt.normalize().dt.tz_localize(None)
    q["who"] = q.pitcher.map(k.norm)
    q["dec"] = np.where(q.price > 0, 1 + q.price / 100, 1 + 100 / -q.price)
    two = q.pivot_table(index=["game_date", "who", "point", "book"], columns="side", values="dec", aggfunc="last")
    two = two.dropna(subset=["Over", "Under"]).reset_index()
    io, iu = 1 / two.Over, 1 / two.Under
    two = two.assign(p_over=io / (io + iu))[(io + iu) <= k.HOLD_CAP]
    mk = two.groupby(["game_date", "who", "point"]).agg(market_p_over=("p_over", "median"), books=("book", "nunique")).reset_index()
    mk = mk[mk.books >= 2]
    mk = mk[mk.books.eq(mk.groupby(["game_date", "who"]).books.transform("max"))].drop_duplicates(["game_date", "who"])
    return mk

STATSAPI = "https://statsapi.mlb.com/api/v1"
PG_COUNTS = ["bf", "k", "pitches", "swings", "whiffs", "csws", "out_zone", "chases"]


def fetch_schedule(day: str, out: Path) -> list[dict]:
    """Probable starters and posted lineups for the date (StatsAPI, free); raw response kept with the slate."""
    from urllib.request import Request, urlopen
    url = f"{STATSAPI}/schedule?sportId=1&gameType=R&date={day}&hydrate=probablePitcher,lineups,team"
    body = urlopen(Request(url, headers={"User-Agent": "proppadia-research/1.0"}), timeout=60).read()
    (out / "statsapi_schedule.json").write_bytes(body)
    games = []
    for d in json.loads(body).get("dates", []):
        for g in d.get("games", []):
            lu = g.get("lineups") or {}
            for side in ("home", "away"):
                t = g["teams"][side]
                pp = t.get("probablePitcher") or {}
                games.append({"game_pk": int(g["gamePk"]), "side": side, "team": t["team"].get("abbreviation"),
                              "opp_team": g["teams"]["away" if side == "home" else "home"]["team"].get("abbreviation"),
                              "home_team": g["teams"]["home"]["team"].get("abbreviation"), "pitcher": pp.get("id"),
                              "pitcher_name": pp.get("fullName"),
                              "opp_lineup": [p["id"] for p in lu.get("awayPlayers" if side == "home" else "homePlayers", [])]})
    return games


def batter_k_rates_asof(pa: pd.DataFrame, day: pd.Timestamp) -> pd.DataFrame:
    """Each batter's strikeout rate vs each hand as of the morning of `day`: the recipe of batter_k_rates
    (season to date + half the previous season, shrunk over SHRINK_PA at LEAGUE_K), from games before `day`."""
    x = pa[pa.game_date < day]
    cur = x[x.season.eq(day.year)].groupby(["batter", "p_throws"]).k.agg(k_cur="sum", n_cur="size")
    prev = x[x.season.eq(day.year - 1)].groupby(["batter", "p_throws"]).k.agg(k_s="sum", n_s="size")
    r = cur.join(prev, how="outer").fillna(0).reset_index()
    r["rate"] = (r.k_cur + 0.5 * r.k_s + k.LEAGUE_K * k.SHRINK_PA) / (r.n_cur + 0.5 * r.n_s + k.SHRINK_PA)
    return r[["batter", "p_throws", "rate"]]


def asof_inputs(day: str, out: Path) -> tuple[pd.DataFrame, dict]:
    """Model inputs for the date's probable starters from games strictly before the date, built by the
    research functions with a placeholder start row per probable starter (zero counts, so every
    season-to-date and rolling input uses earlier games only)."""
    D = pd.Timestamp(day)
    games = fetch_schedule(day, out)
    pg, pa = k.pitcher_games()
    pg, pa = pg[pg.game_date < D].copy(), pa[pa.game_date < D].copy()
    pg["pitcher"] = pg.pitcher.astype("int64")
    hand = pa.sort_values("game_date").groupby("pitcher").p_throws.last()
    ph = pd.DataFrame([g for g in games if g["pitcher"]])
    ph["pitcher"] = ph.pitcher.astype("int64")
    ph = ph.assign(game_date=D, season=D.year, is_start=True, fielding_home=ph.side.eq("home"),
                   throws=ph.pitcher.map(hand), first_ab=np.nan, fb_v=np.nan, **{c: 0.0 for c in PG_COUNTS})
    info = {"probables": int(len(ph)), "games": len({g["game_pk"] for g in games}),
            "missing_probable": int(sum(1 for g in games if not g["pitcher"])),
            "unknown_hand": int(ph.throws.isna().sum()), "lineups_posted": int(sum(1 for g in games if g["opp_lineup"]))}
    ph["throws"] = ph.throws.fillna("R")
    pg_plus = pd.concat([pg, ph[pg.columns.intersection(ph.columns)]], ignore_index=True)
    st = k.pitcher_inputs(pg_plus)
    st = st[st.game_date.eq(D)].merge(ph[["game_pk", "pitcher", "opp_lineup", "opp_team", "team"]], on=["game_pk", "pitcher"])
    # opposing lineup: posted batting order, else that team's most recent starting nine (flagged)
    rates = batter_k_rates_asof(pa, D)
    first = pa.sort_values("at_bat_number").drop_duplicates(["game_pk", "fielding_home", "batter"])
    first = first.assign(bat_team=np.where(first.fielding_home, first.away_team, first.home_team))
    recent = first.sort_values(["game_date", "at_bat_number"]).groupby(["bat_team", "game_pk"]).batter.apply(lambda b: list(b)[:9])
    last_nine = recent.groupby(level=0).last().to_dict()
    opp_rows = []
    for r in st.itertuples():
        lineup, src = (r.opp_lineup, "posted") if len(r.opp_lineup) == 9 else (last_nine.get(r.opp_team, []), "previous game")
        rr = pd.DataFrame({"batter": lineup, "order": range(len(lineup))}).merge(
            rates[rates.p_throws.eq(r.throws)], on="batter", how="left")
        rr["rate"] = rr.rate.fillna(k.LEAGUE_K)
        wts = k.ORDER_W[rr.order.clip(0, 8).to_numpy()]
        opp_rows.append({"game_pk": r.game_pk, "pitcher": r.pitcher, "lineup_source": src,
                         "opp_k_mean": rr.rate.mean() if len(rr) else np.nan,
                         "opp_k_weighted": np.average(rr.rate, weights=wts) if len(rr) else np.nan})
    st = st.merge(pd.DataFrame(opp_rows), on=["game_pk", "pitcher"], how="left")
    st = st.merge(k.transaction_inputs(st), on=["game_pk", "pitcher"], how="left")
    st = st.merge(k.stuff_inputs(st, pg, placeholders=ph), on=["game_pk", "pitcher"], how="left")
    st, _ = milb.add_minor_league_inputs(st, pg)
    info["lineup_previous_game"] = int(st.lineup_source.eq("previous game").sum())
    return st, info


LEDGER_DIR = ROOT / "backend/mlb/data/research/strikeout_blend_shadow/v1"
PRED_FIELDS = ["identity", "slate_date", "run_utc", "game_pk", "pitcher", "who", "point", "books", "regular", "market_p_over",
               "p_model", "p_blend", "lean_pts", "side", "lineup_source", "blend_w", "candidate_sha256"]
OUTCOME_FIELDS = ["identity", "slate_date", "game_pk", "pitcher", "strikeouts", "graded_utc", "source"]


def _dh():
    return _load("dhc", "dh_forward_automation_common.py")


def ledger_append(rows: pd.DataFrame, day: str, w: float, ledger_dir: Path) -> dict:
    from datetime import datetime, timezone
    dhc = _dh()
    run = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    sha = json.load(open(CAND / "candidate_2022_2026_milb_manifest.json"))["sha256"]
    recs = []
    for r in rows.itertuples():
        recs.append({"identity": f"{day}|{r.game_pk}|{r.pitcher}|{run}", "slate_date": day, "run_utc": run, "game_pk": r.game_pk,
                     "pitcher": r.pitcher, "who": r.who, "point": r.point, "books": r.books, "regular": bool(r.regular),
                     "market_p_over": round(r.market_p_over, 6), "p_model": round(r.p_model, 6), "p_blend": round(r.p_blend, 6),
                     "lean_pts": round(r.lean_pts, 3), "side": r.side, "lineup_source": getattr(r, "lineup_source", ""),
                     "blend_w": w, "candidate_sha256": sha})
    with dhc.exclusive_lock(ledger_dir / "locks/predict.lock"):
        added, dup = dhc.append_unique_atomic(ledger_dir / "prediction_ledger_v1.csv", PRED_FIELDS, recs, "identity", ledger_dir / "backups")
    return {"ledger_added": added, "ledger_duplicates": dup, "run_utc": run}


def ledger_grade(day: str, ledger_dir: Path) -> dict:
    from datetime import datetime, timezone
    from urllib.request import Request, urlopen
    dhc = _dh()
    _, preds = dhc.read_csv(ledger_dir / "prediction_ledger_v1.csv")
    todo = {(int(r["game_pk"]), int(r["pitcher"])) for r in preds if r["slate_date"] == day}
    get = lambda u: json.loads(urlopen(Request(u, headers={"User-Agent": "proppadia-research/1.0"}), timeout=60).read())  # noqa: E731
    sched = get(f"{STATSAPI}/schedule?sportId=1&gameType=R&date={day}")
    final = {g["gamePk"] for d in sched.get("dates", []) for g in d.get("games", []) if g.get("status", {}).get("codedGameState") == "F"}
    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    recs = []
    for gpk in sorted({g for g, _ in todo} & final):
        box = get(f"{STATSAPI}/game/{gpk}/boxscore")
        for side in ("home", "away"):
            for key, pl in box["teams"][side]["players"].items():
                pid = pl["person"]["id"]
                st = pl.get("stats", {}).get("pitching", {})
                if (gpk, pid) in todo and st.get("gamesStarted") == 1:
                    recs.append({"identity": f"{gpk}|{pid}", "slate_date": day, "game_pk": gpk, "pitcher": pid,
                                 "strikeouts": st.get("strikeOuts"), "graded_utc": now, "source": "STATSAPI_BOXSCORE"})
    with dhc.exclusive_lock(ledger_dir / "locks/grade.lock"):
        added, dup = dhc.append_unique_atomic(ledger_dir / "outcome_ledger_v1.csv", OUTCOME_FIELDS, recs, "identity", ledger_dir / "backups")
    return {"date": day, "ledger_starts": len(todo), "final_games": len(final), "graded": added, "already_graded": dup,
            "not_final_or_not_started": len(todo) - added - dup}


def ledger_report(ledger_dir: Path) -> dict:
    p = pd.read_csv(ledger_dir / "prediction_ledger_v1.csv", parse_dates=["run_utc"])
    o = pd.read_csv(ledger_dir / "outcome_ledger_v1.csv")
    sched_start = p.groupby(["game_pk", "pitcher"]).run_utc.transform("max")
    last = p[p.run_utc.eq(sched_start)].drop_duplicates(["game_pk", "pitcher"])   # latest run per start (runs are pregame)
    m = last.merge(o[["game_pk", "pitcher", "strikeouts"]], on=["game_pk", "pitcher"])
    m = m[m.regular.astype(str).eq("True")]
    if m.empty:
        return {"graded_regular_starts": 0}
    y = (m.strikeouts > m.point).astype(float).to_numpy()
    push = m.strikeouts.eq(m.point)
    d = k.log_loss(m.p_blend, y) - k.log_loss(m.market_p_over, y)
    out = {"graded_regular_starts": int(len(m)), "blend_minus_market_x1000": round(1e3 * float(d.mean()), 2)}
    for thr in (0, 2, 4):
        x = m[(m.lean_pts.abs() >= thr) & ~push]
        won = np.where(x.side.eq("Over"), x.strikeouts > x.point, x.strikeouts < x.point)
        out[f"lean_{thr}+"] = {"plays": int(len(x)), "won": round(float(won.mean()), 4) if len(x) else None}
    return out


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--date")
    ap.add_argument("--ledger", action="store_true")
    ap.add_argument("--grade", metavar="DATE")
    ap.add_argument("--report", action="store_true")
    ap.add_argument("--ledger-dir", type=Path, default=LEDGER_DIR)
    ap.add_argument("--model", choices=("candidate", "walkforward"), default="candidate")
    ap.add_argument("--check", action="store_true")
    ap.add_argument("--inputs", choices=("replay", "asof"), default="replay",
                    help="replay: research inputs of a completed date; asof: build inputs for the date's probable starters "
                         "from games strictly before it (the live path)")
    a = ap.parse_args()
    if a.grade:
        print(json.dumps(ledger_grade(a.grade, a.ledger_dir), indent=1))
        return 0
    if a.report:
        print(json.dumps(ledger_report(a.ledger_dir), indent=1))
        return 0
    if not a.date:
        ap.error("--date is required to score a slate")
    if a.ledger and (a.inputs != "asof" or a.model != "candidate"):
        ap.error("--ledger records live predictions only: use --inputs asof --model candidate")
    day, season = a.date, int(a.date[:4])
    q = slate_quotes(day, {"pitcher_strikeouts", "pitcher_outs"})
    kl, ol = main_lines(q, "pitcher_strikeouts"), main_lines(q, "pitcher_outs")
    kl["regular"] = kl.who.isin(set(ol.who))
    names = k.name_map()
    kl["pitcher"] = kl.who.map(names)
    starts = pd.read_csv(k.OUT / "starts.csv.gz")
    starts["pitcher"] = starts.pitcher.astype("int64")
    starts, _ = milb.add_minor_league_inputs(starts)
    starts["game_date"] = pd.to_datetime(starts.game_date)
    feats = wf.FEATS + milb.MILB_FEATURES
    if a.model == "candidate":
        saved = joblib.load(CAND / "candidate_2022_2026_milb.joblib")
        parts_, feats = saved["parts"], saved["features"]
        w = json.load(open(CAND / "candidate_2022_2026_milb_blend.json"))["w"]
    else:
        tr = starts[starts.k_bf_shrunk.notna() & starts.season.between(2022, season - 1)]
        k.KW = dict(loss="poisson", **wf.SETTINGS[wf.CHOSEN], **wf.COMMON)
        k.RATE_KW = dict(loss="squared_error", **wf.SETTINGS[wf.CHOSEN], **wf.COMMON)
        parts_ = k._with_features(feats, k.fit_two_part, tr)
        w = WALK_FORWARD_W[season]
    out = OUT / day
    out.mkdir(parents=True, exist_ok=True)
    info = {}
    if a.inputs == "asof":
        today, info = asof_inputs(day, out)
        today["k"] = np.nan
        today[["game_pk", "pitcher", "lineup_source"] + feats].to_csv(out / "inputs__asof.csv", index=False)
    else:
        today = starts[starts.game_date.eq(pd.Timestamp(day))]
    rows = kl.dropna(subset=["pitcher"]).astype({"pitcher": "int64"}).merge(
        today[["game_pk", "pitcher", "k"] + (["lineup_source"] if "lineup_source" in today else []) + feats], on="pitcher", how="inner")
    rows["p_model"] = k._with_features(feats, k.two_part_p_over, rows, rows.point.to_numpy(float), parts_)[0]
    lg = lambda p: np.log(np.clip(p, 1e-4, 1 - 1e-4) / (1 - np.clip(p, 1e-4, 1 - 1e-4)))  # noqa: E731
    rows["p_blend"] = 1 / (1 + np.exp(-(lg(rows.market_p_over) + w * (lg(rows.p_model) - lg(rows.market_p_over)))))
    rows["lean_pts"] = 100 * (rows.p_blend - rows.market_p_over)
    rows["side"] = np.where(rows.lean_pts > 0, "Over", "Under")
    keep = ["game_pk", "pitcher", "who", "point", "books", "regular", "market_p_over", "p_model", "p_blend", "lean_pts", "side", "k"] + (
        ["lineup_source"] if "lineup_source" in rows else [])
    rows[keep].sort_values("lean_pts", key=abs, ascending=False).to_csv(out / f"slate__{a.model}__{a.inputs}.csv", index=False)
    summary = {"date": day, "model": a.model, "inputs": a.inputs, **info, "w": w, "strikeout_main_lines": int(len(kl)), "outs_main_lines": int(len(ol)),
               "scored": int(len(rows)), "regular": int(rows.regular.sum()), "unmatched_names": int(kl.pitcher.isna().sum())}
    if a.check:
        ref = pd.read_csv(k.OUT / "blend_test/rows.csv.gz", parse_dates=["game_date"])
        ref = ref[ref.game_date.eq(pd.Timestamp(day))]
        c = rows[rows.regular].merge(ref[["game_pk", "pitcher", "point", "market_p_over", "p_model", "p_shrink_reg"]],
                                     on=["game_pk", "pitcher"], suffixes=("", "_ref"))
        summary["check"] = {"research_rows": int(len(ref)), "matched": int(len(c)),
                            "same_point": float((c.point == c.point_ref).mean()) if len(c) else None,
                            "max_abs_diff_market": float((c.market_p_over - c.market_p_over_ref).abs().max()) if len(c) else None,
                            "max_abs_diff_model": float((c.p_model - c.p_model_ref).abs().max()) if len(c) else None,
                            "max_abs_diff_blend": float((c.p_blend - c.p_shrink_reg).abs().max()) if len(c) else None}
    if a.ledger:
        summary.update(ledger_append(rows, day, w, a.ledger_dir))
    (out / f"summary__{a.model}__{a.inputs}.json").write_text(json.dumps(summary, indent=1) + "\n")
    print(json.dumps(summary, indent=1))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
