#!/usr/bin/env python3
"""Minor-league priors for the strikeout model (MLB 2027 off-season, 2026-11-20).

Research only, read-only. Operator 2026-11-20: "Pull minor-league data", then "Add and regrade".
The biggest disagreements with the market sit on debuts and early-career starters, whom the model
sees only through MLB history (or the league average). Inputs from the StatsAPI minor-league pull
(`acquire_mlb_statsapi_minor_league_pitching.py`), all strictly before the game:

  translation   per level (AAA, AA, A+, A), the K/BF and batters-per-start ratio to the level above from
                pitchers at both in the same season, chained up to MLB (A -> A+ -> AA -> AAA -> MLB);
                seasons up to 2024 only (MLB side from normalized v2, so 2021-2024; never graded seasons);
  prior         the two previous seasons' minor-league totals (previous season full weight, the one
                before half), each level translated to MLB: K/BF, walks/BF, batters faced per start,
                batters faced in all (the sample size), start share;
  same season   game logs dated before the MLB start (same-day games never count): translated K/BF
                and batters faced, the last minor-league appearance's pitch count and days since it
                (rehab and build-up starts);
  shrunk rate   the model's shrunk K/BF with the league-average anchor replaced by the translated
                minor-league rate when there is one (k_bf_shrunk_milb).

Model: the pitch-quality two-part model (FEATURES3 + stuff, 2022-24 training, as graded) refitted with
these inputs added; graded against the same market rows (no calibration layer). Reported overall and
for starts whose pitcher had no previous MLB season, where the inputs matter.
"""
from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
_spec = importlib.util.spec_from_file_location("kmodel", ROOT / "backend/mlb/scripts/research_mlb_pitcher_strikeouts_count_model.py")
k = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(k)
MILB = ROOT / "backend/mlb/data/external/statsapi/minor_league_pitching"
OUT = k.OUT / "minor_league_priors"
MILB_FEATURES = ["milb_k_bf_prior", "milb_bb_bf_prior", "milb_bf_start_prior", "milb_bf_prior", "milb_start_share_prior",
                 "milb_k_bf_season", "milb_bf_start_season", "milb_bf_season", "milb_last_pitches", "milb_days_since",
                 "k_bf_shrunk_milb"]


def _n(v) -> float:
    try:
        return float(v)
    except (TypeError, ValueError):
        return 0.0


def season_totals() -> pd.DataFrame:
    rows = []
    for f in sorted((MILB / "season").glob("*.json")):
        body = json.loads(f.read_text())
        for s in body["splits"]:
            st, p = s.get("stat", {}), s.get("player") or {}
            if not p.get("id"):
                continue
            rows.append((int(p["id"]), int(body["season"]), int(body["sportId"]), _n(st.get("battersFaced")),
                         _n(st.get("strikeOuts")), _n(st.get("baseOnBalls")) + _n(st.get("hitByPitch")),
                         _n(st.get("gamesStarted")), _n(st.get("gamesPitched") or st.get("gamesPlayed"))))
    t = pd.DataFrame(rows, columns=["pitcher", "season", "sport", "bf", "k", "bb", "gs", "g"])
    return t.groupby(["pitcher", "season", "sport"], as_index=False).sum()


def game_logs() -> pd.DataFrame:
    rows = []
    for f in sorted((MILB / "gamelog").glob("*/*.json")):
        body = json.loads(f.read_text())
        for blk in body.get("stats", []):
            for s in blk.get("splits", []):
                st, p = s.get("stat", {}), s.get("player") or {}
                if not p.get("id") or not s.get("date"):
                    continue
                rows.append((int(p["id"]), pd.Timestamp(s["date"]), int((s.get("sport") or {}).get("id") or 0),
                             _n(st.get("battersFaced")), _n(st.get("strikeOuts")), _n(st.get("numberOfPitches")),
                             _n(st.get("gamesStarted"))))
    g = pd.DataFrame(rows, columns=["pitcher", "date", "sport", "bf", "k", "pitches", "gs"])
    return g.drop_duplicates()


def _ratio(lo: pd.DataFrame, hi: pd.DataFrame) -> dict:
    """Higher-level over lower-level K/BF and BF per start, same pitcher and season."""
    j = lo.merge(hi, on=["pitcher", "season"], suffixes=("_lo", "_hi"))
    both = j[(j.bf_lo >= 50) & (j.bf_hi >= 50) & (j.k_lo > 0)]
    # Ratio of rates weighted by the smaller sample (harmonic weight), the usual equivalency method.
    w = 1 / (1 / both.bf_lo + 1 / both.bf_hi)
    st = j[(j.gs_lo >= 3) & (j.gs_hi >= 3)]
    return {"pairs_k": int(len(both)), "k": float(np.average((both.k_hi / both.bf_hi) / (both.k_lo / both.bf_lo), weights=w)),
            "pairs_bf": int(len(st)), "bf": float(np.average((st.bf_start_hi / st.gs_hi) / (st.bf_start_lo / st.gs_lo),
                                                             weights=np.minimum(st.gs_lo, st.gs_hi)))}


def translations(tot: pd.DataFrame, pg: pd.DataFrame) -> pd.DataFrame:
    """Per level, chained through adjacent levels (A -> A+ -> AA -> AAA -> MLB), seasons up to 2024 only:
    direct level-to-MLB pairs below AAA are too few (1-90 pitchers) to estimate a ratio."""
    mlb = pg[pg.season.le(2024)].groupby(["pitcher", "season"]).agg(k=("k", "sum"), bf=("bf", "sum"), gs=("is_start", "sum")).reset_index()
    mlb["bf_start"] = pg[pg.is_start & pg.season.le(2024)].groupby(["pitcher", "season"]).bf.sum().reindex(
        pd.MultiIndex.from_frame(mlb[["pitcher", "season"]])).fillna(0).to_numpy()
    lv = {s: tot[tot.sport.eq(s) & tot.season.le(2024)][["pitcher", "season", "k", "bf", "gs", "bf_start"]] for s in (11, 12, 13, 14)}
    out, kc, bc, above = [], 1.0, 1.0, mlb
    for s in (11, 12, 13, 14):
        r = _ratio(lv[s], above)
        kc, bc = kc * r["k"], bc * r["bf"]
        out.append({"sport": s, "step": "to MLB" if s == 11 else f"to sportId {s - 1}", "pairs_k": r["pairs_k"],
                    "step_k": round(r["k"], 4), "pairs_bf": r["pairs_bf"], "step_bf": round(r["bf"], 4),
                    "k_ratio": kc, "bf_ratio": bc})
        above = lv[s]
    return pd.DataFrame(out)


def milb_inputs(starts: pd.DataFrame, pg: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    tot = season_totals()
    logs = game_logs()
    # Batters faced in starts per level-season: season totals give BF over all games; use the game logs'
    # starts where present, otherwise BF x (starts / games) as the starter share of the work.
    tot["bf_start"] = tot.bf * np.where(tot.g > 0, tot.gs / tot.g.replace(0, np.nan), 0)
    tr = translations(tot, pg)
    trk, trb = tr.set_index("sport").k_ratio, tr.set_index("sport").bf_ratio
    tot["k_t"] = tot.k * tot.sport.map(trk)
    tot["bb_t"] = tot.bb                      # walks left untranslated (rate input, the model learns its weight)
    tot["bf_start_t"] = tot.bf_start * tot.sport.map(trb)
    agg = tot.groupby(["pitcher", "season"])[["bf", "k_t", "bb_t", "gs", "g", "bf_start_t"]].sum().reset_index()
    p1 = agg.assign(season=agg.season + 1)
    p2 = agg.assign(season=agg.season + 2)
    pr = p1.merge(p2, on=["pitcher", "season"], how="outer", suffixes=("", "_2")).fillna(0)
    c = lambda col: pr[col] + 0.5 * pr[f"{col}_2"]  # noqa: E731
    bf, gs = c("bf"), c("gs")
    prior = pd.DataFrame({"pitcher": pr.pitcher, "season": pr.season,
                          "milb_k_bf_prior": c("k_t") / bf.replace(0, np.nan),
                          "milb_bb_bf_prior": c("bb_t") / bf.replace(0, np.nan),
                          "milb_bf_start_prior": c("bf_start_t") / gs.replace(0, np.nan),
                          "milb_bf_prior": bf,
                          "milb_start_share_prior": gs / c("g").replace(0, np.nan)})
    out = starts[["game_pk", "pitcher", "season", "game_date"]].copy()
    out["game_date"] = pd.to_datetime(out.game_date)
    out = out.merge(prior, on=["pitcher", "season"], how="left")
    # Same season: game logs strictly before the MLB game date.
    logs["season"] = logs.date.dt.year
    logs["k_t"] = logs.k * logs.sport.map(trk)
    logs["bf_start_t"] = np.where(logs.gs > 0, logs.bf * logs.sport.map(trb), 0.0)
    logs = logs.sort_values(["pitcher", "date"])
    gl = logs.groupby(["pitcher", "date"], as_index=False).agg(
        bf=("bf", "sum"), k_t=("k_t", "sum"), gs=("gs", "sum"), bf_start_t=("bf_start_t", "sum"), pitches=("pitches", "last"))
    gl["season"] = gl.date.dt.year
    g = gl.groupby(["pitcher", "season"])
    for col in ("bf", "k_t", "gs", "bf_start_t"):
        gl[f"{col}_c"] = g[col].cumsum()
    gl = gl.rename(columns={"date": "milb_date"}).sort_values("milb_date")
    o = out.sort_values("game_date").reset_index(drop=True)
    o["lookup"] = o.game_date - pd.Timedelta(days=1)
    m = pd.merge_asof(o, gl[["pitcher", "milb_date", "season", "bf_c", "k_t_c", "gs_c", "bf_start_t_c", "pitches"]]
                      .rename(columns={"season": "milb_season"}),
                      left_on="lookup", right_on="milb_date", by="pitcher", direction="backward")
    same = m.milb_season.eq(m.season)
    m["milb_bf_season"] = m.bf_c.where(same)
    m["milb_k_bf_season"] = (m.k_t_c / m.bf_c.replace(0, np.nan)).where(same)
    m["milb_bf_start_season"] = (m.bf_start_t_c / m.gs_c.replace(0, np.nan)).where(same)
    m["milb_last_pitches"] = m.pitches.where(same)
    m["milb_days_since"] = (m.game_date - m.milb_date).dt.days.where(same).clip(upper=60)
    keep = ["game_pk", "pitcher"] + [c for c in MILB_FEATURES if c != "k_bf_shrunk_milb"]
    return m[keep], tr


def add_minor_league_inputs(starts: pd.DataFrame, pg: pd.DataFrame | None = None) -> tuple[pd.DataFrame, pd.DataFrame]:
    """starts plus MILB_FEATURES (the shrunk rate included); also returns the level translations."""
    if pg is None:
        pg, _ = k.pitcher_games()
    pg["pitcher"] = pg.pitcher.astype("int64")
    pg["season"] = pd.to_datetime(pg.game_date).dt.year
    mi, tr = milb_inputs(starts, pg)
    starts = starts.drop(columns=[c for c in MILB_FEATURES if c in starts]).merge(mi, on=["game_pk", "pitcher"], how="left")
    # Shrunk rate with the minor-league anchor: same MLB counts as k_bf_shrunk, anchor = the translated
    # minor-league rate (same season before the game if any, else prior seasons), else the league.
    # k_bf_shrunk = (k_cum + 0.5 k_p + LEAGUE_K x SHRINK) / (bf_cum + 0.5 bf_p + SHRINK); invert for the counts.
    anchor = starts.milb_k_bf_season.where(starts.milb_bf_season.ge(30)).fillna(
        starts.milb_k_bf_prior.where(starts.milb_bf_prior.ge(30))).fillna(k.LEAGUE_K)
    mlb_bf = starts.bf_season.fillna(0) * starts.starts_season.fillna(0)  # starts only; approximation of bf_cum
    starts["k_bf_shrunk_milb"] = starts.k_bf_shrunk + (anchor - k.LEAGUE_K) * k.SHRINK_PA / (mlb_bf + k.SHRINK_PA)
    return starts, tr


def main() -> int:
    OUT.mkdir(parents=True, exist_ok=True)
    starts = pd.read_csv(k.OUT / "starts.csv.gz")
    starts["pitcher"] = starts.pitcher.astype("int64")
    starts, tr = add_minor_league_inputs(starts)
    starts["no_prior_mlb"] = starts.k_bf_prior.isna()

    base = k.FEATURES3 + k.FEATURES4_ADD
    feats = base + MILB_FEATURES
    train = starts[starts.k_bf_shrunk.notna() & starts.season.between(2022, 2024)]
    fb = k._with_features(base, k.fit_two_part, train)
    fm = k._with_features(feats, k.fit_two_part, train)
    mk = pd.read_csv(k.OUT / "market_rows.csv.gz")
    rows = mk.merge(starts[["game_pk", "pitcher", "bf", "no_prior_mlb"] + feats], on=["game_pk", "pitcher"], how="left")
    pt = rows.point.to_numpy(float)
    rows["p_base"], rows["mu_base"], _ = k._with_features(base, k.two_part_p_over, rows, pt, fb)
    rows["p_milb"], rows["mu_milb"], _ = k._with_features(feats, k.two_part_p_over, rows, pt, fm)
    rows["game_date"] = pd.to_datetime(rows.game_date)
    out = []
    windows = {"2025 (criteria 1-2)": rows.season.eq(2025),
               "2026 Apr-Jul (criterion 3)": rows.game_date.between("2026-03-01", "2026-07-31"),
               "2026 Aug-Sep": rows.game_date.between("2026-08-01", "2026-09-30")}
    for name, w in windows.items():
        for grp, gm in (("all starts", w), ("no previous MLB season", w & rows.no_prior_mlb.eq(True))):
            g = rows[gm & rows.main]
            if g.empty:
                continue
            y, dates = g.y.to_numpy(), g.game_date.dt.strftime("%Y-%m-%d").to_numpy()
            lm, lb, lmi = k.log_loss(g.market_p_over, y), k.log_loss(g.p_base, y), k.log_loss(g.p_milb, y)
            out.append({"window": name, "starts": grp, "rows": int(len(g)),
                        "base_minus_market_x1000": round(1e3 * float((lb - lm).mean()), 2),
                        "base_ci95": [round(1e3 * c, 2) for c in k.clustered(lb - lm, dates)],
                        "milb_minus_market_x1000": round(1e3 * float((lmi - lm).mean()), 2),
                        "milb_ci95": [round(1e3 * c, 2) for c in k.clustered(lmi - lm, dates)],
                        "milb_minus_base_x1000": round(1e3 * float((lmi - lb).mean()), 2),
                        "milb_minus_base_ci95": [round(1e3 * c, 2) for c in k.clustered(lmi - lb, dates)],
                        "bf_mae_base": round(float((g.bf - g.mu_base).abs().mean()), 3),
                        "bf_mae_milb": round(float((g.bf - g.mu_milb).abs().mean()), 3)})
    cov = starts[starts.season.ge(2025)]
    coverage = {"starts_2025_2026": int(len(cov)),
                "with_prior_milb": float(cov.milb_bf_prior.gt(0).mean()),
                "with_same_season_milb": float(cov.milb_bf_season.gt(0).mean()),
                "no_prior_mlb_starts": int(cov.no_prior_mlb.sum()),
                "no_prior_mlb_with_any_milb": float((cov.milb_bf_prior.gt(0) | cov.milb_bf_season.gt(0))[cov.no_prior_mlb].mean())}
    res = {"translations_chained_to_2024": tr.round(4).to_dict("records"), "coverage": coverage, "grades_main_lines": out}
    rows[["game_pk", "pitcher", "game_date", "point", "y", "market_p_over", "p_base", "p_milb", "mu_base", "mu_milb",
          "bf", "no_prior_mlb"]].to_csv(OUT / "rows.csv.gz", index=False)
    (OUT / "summary.json").write_text(json.dumps(res, indent=1, default=str) + "\n")
    print(json.dumps(res, indent=1, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
