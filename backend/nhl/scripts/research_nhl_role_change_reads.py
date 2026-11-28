"""Grade the input watch's role-change reads against outcomes (NHL Backlog P2.44).

For each slate, rebuilds the role-change section from the last Points capture
before the first puck drop, with market quotes up to one minute before it,
then scores model vs market P(Over) at SOG 1.5 and Points 0.5 by read. Use
only dates on the current models (SOG HGB from 2026-10-26, Points goals+
assists from 2026-11-01). Read-only; writes under ``tmp/``.

``--rule-w`` adds P2.67: players with ``ROLE_MIN_GAMES``+ games this season and
fewer than ``ROLE_MIN_PRIOR_GAMES`` last season (never read by P2.44), role UP
or DOWN when last-5 TOI is ``RULE_W_TOI_DELTA``+ minutes from the season
average, scored the same way plus the model-lean side's ROI at the no-vig price.

    ./bin/python backend/nhl/scripts/research_nhl_role_change_reads.py \
        --start 2026-10-26 --end 2026-11-05 --points-start 2026-11-01
"""
from __future__ import annotations

import argparse
import glob
import json
import os
import re
from pathlib import Path

import numpy as np
import pandas as pd

from backend.nhl.input_watch import (PRIOR_USAGE_PATH, ROLE_MARKET_GAP, ROLE_MIN_GAMES, ROLE_MIN_PRIOR_GAMES,
                                     ROOT, run_input_watch, season_of)

OPS = ROOT / "artifacts/operational/nhl"
RULE_W_TOI_DELTA = 1.5   # P2.67, fixed at pre-registration


def rule_w(day: str, run: str, cap: Path, result: dict) -> list[dict]:
    """P2.67 rows: every slate player rule W reads, with model and market P(Over) at both lines."""
    run_dir = ROOT / f"backend/nhl/data/processed/daily_runs/{run}"
    feats = pd.read_csv(run_dir / "sog_hgb_features.csv")
    usage = pd.read_csv(PRIOR_USAGE_PATH)
    prior = usage[usage.season.eq(season_of(day) - 1)].set_index("player_id").games
    f = feats[feats.feature_games_season.ge(ROLE_MIN_GAMES)].copy()
    f = f[f.player_id.map(prior).fillna(0).lt(ROLE_MIN_PRIOR_GAMES)]
    f["toi_delta"] = f.feature_toi_avg_5 - f.feature_toi_season
    f = f[f.toi_delta.abs().ge(RULE_W_TOI_DELTA)]
    if f.empty:
        return []
    sog = pd.read_csv(run_dir / "sog_predictions_wide_calibrated.csv").set_index("player_id").p_over_1_5
    pts = pd.read_csv(cap / "predictions.csv").set_index("player_id").prob_over_0_5
    ident = json.loads((cap / "model_identity.json").read_text()).get("hgb_artifact_identity", "")[:8]
    market = {(m["lane"], m["player_id"]): m["market_p_over"]
              for m in (result.get("disagreements") or {}).get("line_market") or []}
    return [{"slate_date": day, "player_id": int(r.player_id), "game_id": int(r.game_id),
             "direction": "UP" if r.toi_delta > 0 else "DOWN", "toi_delta": float(r.toi_delta),
             "points_version": ident,
             "sog_model_p_over": sog.get(r.player_id), "sog_market_p_over": market.get(("sog", int(r.player_id))),
             "points_model_p_over": pts.get(r.player_id),
             "points_market_p_over": market.get(("points", int(r.player_id)))} for r in f.itertuples()]


def rebuild(day: str, out: Path, *, with_w: bool = False):
    caps = sorted(glob.glob(str(OPS / f"points_hgb_shadow/season=2026/slate_date={day}/run_id=*/phase=*/captured_at=*")),
                  key=lambda c: re.search(r"captured_at=(\S+)", c).group(1))
    if not caps:
        return ([], []) if with_w else []
    first = pd.to_datetime(pd.read_csv(Path(caps[0]) / "features.csv").game_start_utc, utc=True).min()
    stamp = lambda c: pd.Timestamp(re.search(r"captured_at=(\d{8}T\d{6})", c).group(1), tz="UTC")
    before = [c for c in caps if stamp(c) < first]
    if not before:
        return ([], []) if with_w else []
    cap = before[-1]
    run = re.search(r"run_id=([^/]+)", cap).group(1)
    result = run_input_watch(
        slate_date=day, run_id=run, prediction_run_dir=ROOT / f"backend/nhl/data/processed/daily_runs/{run}",
        points_capture_dir=Path(cap), operational_root=OPS,
        prior_date=(pd.Timestamp(day) - pd.Timedelta(days=1)).strftime("%Y-%m-%d"), output_root=out,
        now_utc=(first - pd.Timedelta(minutes=1)).strftime("%Y-%m-%dT%H:%M:%SZ"))
    roles = [{**p, "slate_date": day} for p in result["role_changes"]["players"]]
    return (roles, rule_w(day, run, Path(cap), result)) if with_w else roles


def outcomes(days) -> pd.DataFrame:
    frames = []
    for day in days:
        paths = sorted(glob.glob(str(OPS / f"postgame_reconciliation/{day}/reconciliation=*/canonical_skater_outcomes.csv")),
                       key=os.path.getmtime)
        if paths:
            frames.append(pd.read_csv(paths[-1]).assign(slate_date=day))
    frame = pd.concat(frames)
    return frame[frame.participation_state.eq("PARTICIPATED")]


def log_loss(p: pd.Series, y: pd.Series) -> float:
    p = p.clip(1e-6, 1 - 1e-6)
    return float(-(y * np.log(p) + (1 - y) * np.log(1 - p)).mean())


def grade(roles: pd.DataFrame, outs: pd.DataFrame, *, sog_start: str, points_start: str) -> pd.DataFrame:
    merged = roles.merge(outs[["slate_date", "player_id", "official_points", "official_sog"]],
                         on=["slate_date", "player_id"], how="inner")
    rows = []
    for lane, line, column, start in (("sog", 1.5, "official_sog", sog_start),
                                      ("points", 0.5, "official_points", points_start)):
        x = merged[(merged.slate_date >= start) & merged[f"{lane}_market_p_over"].notna()].copy()
        x["y"] = (x[column] > line).astype(int)
        x["model"], x["market"] = x[f"{lane}_model_p_over"], x[f"{lane}_market_p_over"]
        gap = x.model - x.market
        behind = ((x.direction == "UP") & (gap < 0)) | ((x.direction == "DOWN") & (gap > 0))
        x["read"] = np.select([gap.abs() < ROLE_MARKET_GAP, x.direction == "MIXED", behind],
                              ["agree", "mixed, gap 5+", "model behind"], "model ahead")
        groups = list(x.groupby("read")) + [("gap 5+ (all)", x[gap.abs() >= ROLE_MARKET_GAP]), ("ALL", x)]
        for read, part in groups:
            rows.append({"lane": lane, "read": read, "n": len(part), "players": part.player_id.nunique(),
                         "over_rate": part.y.mean(), "model": part.model.mean(), "market": part.market.mean(),
                         "log_loss_model": log_loss(part.model, part.y),
                         "log_loss_market": log_loss(part.market, part.y)})
    return pd.DataFrame(rows).round(4)


def _cluster(v: pd.Series, g: pd.Series) -> tuple[float, float]:
    """Mean and player-clustered SE."""
    k = g.nunique()
    if len(v) < 2 or k < 2:
        return float(v.mean()), float("nan")
    resid = (v - v.mean()).groupby(g.values).sum()
    return float(v.mean()), float(np.sqrt(k / (k - 1) * (resid ** 2).sum()) / len(v))


def grade_w(rows: pd.DataFrame, outs: pd.DataFrame, *, sog_start: str, points_start: str) -> pd.DataFrame:
    """P2.67 table: by lane, direction and read; log loss x1000 model minus market, SE by player;
    model-lean side (Under when the model is below the market) at $10 and the no-vig price."""
    merged = rows.merge(outs[["slate_date", "player_id", "official_points", "official_sog"]],
                        on=["slate_date", "player_id"], how="inner")
    parts = []
    for lane, line, column, start in (("points", 0.5, "official_points", points_start),
                                      ("sog", 1.5, "official_sog", sog_start)):
        x = merged[(merged.slate_date >= start) & merged[f"{lane}_market_p_over"].notna()
                   & merged[f"{lane}_model_p_over"].notna()].copy()
        x["lane"], x["y"] = lane, (x[column] > line).astype(int)
        x["model"] = x[f"{lane}_model_p_over"].astype(float).clip(1e-6, 1 - 1e-6)
        x["market"] = x[f"{lane}_market_p_over"].astype(float).clip(1e-6, 1 - 1e-6)
        parts.append(x)
    x = pd.concat(parts)
    ll = lambda p: -(x.y * np.log(p) + (1 - x.y) * np.log(1 - p))
    x["ll_diff"] = 1000 * (ll(x.model) - ll(x.market))
    gap = x.model - x.market
    x["read"] = np.where(gap.abs() < ROLE_MARKET_GAP, "agree",
                         np.where(gap < 0, "model 5+ below", "model 5+ above"))
    over = gap > 0                                   # model-lean side
    p_side = np.where(over, x.market, 1 - x.market)
    won = np.where(over, x.y == 1, x.y == 0)
    x["roi"] = np.where(won, (1 - p_side) / p_side, -1.0)
    out = []
    groups = [(lane, d, r, g) for (lane, d, r), g in x.groupby(["lane", "direction", "read"])]
    up_below = x[x.direction.eq("UP") & x.read.eq("model 5+ below")]
    groups += [("pooled", "UP", "model 5+ below", up_below)]
    for lane, d, r, g in groups:
        m, se = _cluster(g.ll_diff, g.player_id)
        roi, roi_se = _cluster(g.roi, g.player_id)
        out.append({"lane": lane, "direction": d, "read": r, "n": len(g), "players": g.player_id.nunique(),
                    "over_rate": g.y.mean(), "model": g.model.mean(), "market": g.market.mean(),
                    "ll_x1000_model_minus_market": m, "ll_se": se, "ll_z": m / se if se else np.nan,
                    "lean": "mixed" if r == "agree" else ("Under" if "below" in r else "Over"),
                    "lean_roi_pct": 100 * roi, "lean_roi_se": 100 * roi_se,
                    "lean_dollars_at_10": 10 * g.roi.sum()})
    order = {"points": 0, "sog": 1, "pooled": 2}
    return pd.DataFrame(out).sort_values(["lane", "direction"], key=lambda c: c.map(order) if c.name == "lane" else c,
                                         ascending=[True, False]).round(3)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--start", required=True)
    parser.add_argument("--end", required=True)
    parser.add_argument("--points-start", required=True, help="first date on the current Points model")
    parser.add_argument("--out", type=Path, default=ROOT / "tmp/role_change_reads")
    parser.add_argument("--rule-w", action="store_true", help="also grade P2.67 rule W (no full last season)")
    args = parser.parse_args()
    days = pd.date_range(args.start, args.end).strftime("%Y-%m-%d")
    built = [rebuild(day, args.out / "watch", with_w=args.rule_w) for day in days]
    roles = pd.DataFrame([row for b in built for row in (b[0] if args.rule_w else b)])
    outs = outcomes(days)
    if args.rule_w:
        w = pd.DataFrame([row for b in built for row in b[1]])
        args.out.mkdir(parents=True, exist_ok=True)
        w.to_csv(args.out / "rule_w_rows.csv", index=False)
        wt = grade_w(w, outs, sog_start=args.start, points_start=args.points_start)
        wt.to_csv(args.out / "rule_w_reads.csv", index=False)
        print("Points versions:", w.groupby("points_version").slate_date.agg(["min", "max", "size"]).to_dict("index"))
        print(wt.to_string(index=False), "\n")
    table = grade(roles, outs, sog_start=args.start, points_start=args.points_start)
    args.out.mkdir(parents=True, exist_ok=True)
    table.to_csv(args.out / "role_change_reads.csv", index=False)
    print(table.to_string(index=False))


if __name__ == "__main__":
    main()
