#!/usr/bin/env python3
"""MLB starting-pitcher strikeouts: count model vs the market (MLB backlog "2027 off-season model building").

Research only, read-only (operator 2026-11-20: "Start the build"; criteria approved the same day
before training). Goal (operator): first make the model as good as the market.

Data: `backend/mlb/data/external/normalized/v2` (Statcast pitches and plate appearances 2021-2026).
Rows: every regular-season start (the pitcher of his team's first plate appearance against).
Target: strikeouts in the start. Inputs, all strictly before the game date:
  pitcher  K per batter faced (last 5 starts, season to date, prior season, shrunk career),
           batters faced and pitches per start (last 3 / 5, season), whiff, called+swinging strike
           and chase rates (last 5 starts, season), four-seam/sinker velocity (last 3 starts vs
           season), days of rest, starts this season, throwing hand, home/away;
  opponent the game's starting nine (first nine batters to bat) strikeout rate against the
           pitcher's hand (season to date + half of prior season, shrunk to the league), mean and
           batting-order weighted; park strikeout factor (prior season).
Model: HistGradientBoosting Poisson (the NHL SOG recipe, BASE_KW) fitted on 2022-2024 starts; a
reference "rate x workload" baseline (shrunk K/BF x mean BF of last 5 starts).

Market: two-sided pitcher-strikeout lines, last pregame quote per book (2024-25 local odds
history; 2026 local history plus the 2026-11-20 closing backfill, which wins where both exist);
pairs above a 1.15 implied sum dropped; median no-vig P(Over) across 2+ books; only when the
listed pitcher started. Grades (criteria approved 2026-11-20): log loss model vs market on 2025
(parity / beats) and 2026 April-July (confirmation), 95% interval by date-clustered bootstrap.
No calibration layer.
"""
from __future__ import annotations

import glob
import json
import sys
import unicodedata
from pathlib import Path

import numpy as np
import pandas as pd
from scipy.stats import poisson
from sklearn.ensemble import HistGradientBoostingRegressor

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
NORM = ROOT / "backend/mlb/data/external/normalized/v2"
OUT = ROOT / "artifacts/analysis/model_development/mlb_pitcher_strikeouts_count_model/2026-11-20"
LOCAL_LINES = ROOT / "tmp/mlb_k_line_audit_rows.csv.gz"   # regenerate with tmp/mlb_k_line_audit.py
BACKFILL = ROOT / "backend/mlb/data/external/oddsapi_historical/player_props"
CHADWICK = ROOT / "backend/mlb/data/raw/retrosheet/chadwick_register/people.csv"
STATSAPI = ROOT / "backend/mlb/data/external/statsapi/raw/2026"
KW = dict(loss="poisson", max_iter=100, max_leaf_nodes=15, l2_regularization=1.0, early_stopping=False,
          random_state=42)
HOLD_CAP = 1.15
LEAGUE_K = 0.225
SHRINK_PA = 120.0
SWINGS = {"swinging_strike", "swinging_strike_blocked", "foul", "foul_tip", "hit_into_play", "foul_bunt",
          "missed_bunt", "bunt_foul_tip"}
WHIFFS = {"swinging_strike", "swinging_strike_blocked", "foul_tip", "missed_bunt"}
CALLED = {"called_strike"}
FASTBALLS = {"FF", "SI"}
ORDER_W = np.array([4.65, 4.55, 4.45, 4.35, 4.25, 4.15, 4.05, 3.95, 3.85])
FEATURES = ["k_bf_l5", "k_bf_season", "k_bf_prior", "k_bf_shrunk", "bf_l3", "bf_l5", "bf_season", "pitches_l3",
            "pitches_l5", "whiff_l5", "whiff_season", "csw_l5", "csw_season", "chase_l5", "chase_season",
            "velo_l3", "velo_delta", "rest_days", "starts_season", "is_home", "throws_r", "opp_k_mean",
            "opp_k_weighted", "park_k_factor"]
# Second structure (operator 2026-11-20: "Yes, try it"): batters faced x strikeouts per batter faced.
# Batters faced: HGB mean; its spread is the out-of-fold residuals of the 2022-24 starts by
# predicted-mean fifth (part of the model's predictive distribution, fitted on training only; no
# calibration layer on market grades). Strikeouts given batters faced: binomial with the rate from an
# HGB regression on K/BF weighted by BF. Both use FEATURES plus the start share.
FEATURES2 = FEATURES + ["start_share"]
RATE_KW = dict(loss="squared_error", max_iter=100, max_leaf_nodes=15, l2_regularization=1.0, early_stopping=False,
               random_state=42)
QUANTILES = np.linspace(0.01, 0.99, 50)
# Rebuild after the disagreement audit (operator 2026-11-20: "Pull, fix, rebuild"). Same two-part
# structure, inputs FEATURES3:
#  fixes  (a) role: start share over the last 10 appearances (missing when none) and the pitch count
#             of the last appearance in any role; (b) long absences: rest capped at 30 plus days since
#             the last appearance as a separate flag over 30; (c) thin windows: last-3/last-5 start
#             windows are missing when fewer than 3 earlier starts, with the count of earlier starts;
#  new    MLB transactions (StatsAPI): days since activation from the injured list and that stint's
#         length, days since a recall or selection. Same-day moves count (they are announced before
#         the game); later-dated ones never do.
TRANSACTIONS = ROOT / "backend/mlb/data/external/statsapi/transactions"
# The candidates were trained with transactions from 2021-01 (the 2017-10..2020-12 months were pulled
# 2026-11-20 for the 2018-2020 backfill). Earlier months would turn "no call-up since 2021" into a
# clipped 60 days and change trained inputs; keep the window fixed (live scoring parity, 2026-11-21).
TRANSACTIONS_FIRST_MONTH = "2021-01"
FEATURES3 = [c for c in FEATURES2 if c not in ("start_share", "rest_days")] + [
    "k_bf_l5_m", "bf_l3_m", "bf_l5_m", "pitches_l3_m", "pitches_l5_m", "whiff_l5_m", "csw_l5_m", "chase_l5_m",
    "prior_starts_l5", "start_share_l10", "pitches_last_app", "rest_capped", "long_absence",
    "days_since_il_return", "il_stint_days", "days_since_callup"]


def parts(table: str, columns: list[str]) -> pd.DataFrame:
    fs = sorted(glob.glob(str(NORM / table / "season=*" / "**" / "*.parquet"), recursive=True))
    return pd.concat([pd.read_parquet(f, columns=columns) for f in fs], ignore_index=True)


def norm(name) -> str:
    s = unicodedata.normalize("NFKD", str(name)).encode("ascii", "ignore").decode().lower()
    return " ".join(s.replace(".", " ").replace("-", " ").replace("'", "").split())


# ------------------------------------------------------------------------------- frames

def pitcher_games() -> tuple[pd.DataFrame, pd.DataFrame]:
    pa = parts("plate_appearances", ["game_pk", "game_date", "game_type", "batter", "pitcher", "p_throws", "home_team",
                                     "away_team", "inning_topbot", "at_bat_number", "strikeout", "events"])
    pa = pa[pa.game_type.eq("R")].copy()
    pa["game_date"] = pd.to_datetime(pa.game_date)
    pa["season"] = pa.game_date.dt.year
    pa["fielding_home"] = pa.inning_topbot.eq("Top")
    # The plate-appearance `strikeout` flag leaves strikeout double plays at 0 (diligence 2026-11-20).
    pa["k"] = (pa.strikeout.astype(float).fillna(0).eq(1) | pa.events.astype(str).eq("strikeout_double_play")).astype(float)
    pt = parts("pitches", ["game_pk", "game_type", "pitcher", "description", "zone", "pitch_type", "release_speed"])
    pt = pt[pt.game_type.eq("R")]
    d = pt.description.astype(str)
    zone = pd.to_numeric(pt.zone, errors="coerce")
    agg = pd.DataFrame({"game_pk": pt.game_pk, "pitcher": pt.pitcher, "n": 1.0,
                        "swing": d.isin(SWINGS).astype(float), "whiff": d.isin(WHIFFS).astype(float),
                        "csw": (d.isin(WHIFFS) | d.isin(CALLED)).astype(float),
                        "out_zone": (zone >= 11).astype(float),
                        "chase": ((zone >= 11) & d.isin(SWINGS)).astype(float),
                        "fb_v": np.where(pt.pitch_type.isin(FASTBALLS), pd.to_numeric(pt.release_speed, errors="coerce"), np.nan)})
    pg_p = agg.groupby(["game_pk", "pitcher"]).agg(pitches=("n", "sum"), swings=("swing", "sum"), whiffs=("whiff", "sum"),
                                                   csws=("csw", "sum"), out_zone=("out_zone", "sum"), chases=("chase", "sum"),
                                                   fb_v=("fb_v", "mean")).reset_index()
    pg = pa.groupby(["game_pk", "pitcher"]).agg(game_date=("game_date", "first"), season=("season", "first"),
                                                bf=("k", "size"), k=("k", "sum"), throws=("p_throws", "first"),
                                                fielding_home=("fielding_home", "first"), home_team=("home_team", "first"),
                                                first_ab=("at_bat_number", "min")).reset_index()
    first = pa.sort_values("at_bat_number").groupby(["game_pk", "fielding_home"]).pitcher.first().reset_index(name="starter")
    pg = pg.merge(first, on=["game_pk", "fielding_home"], how="left")
    pg["is_start"] = pg.pitcher.eq(pg.starter)
    pg = pg.merge(pg_p, on=["game_pk", "pitcher"], how="left")
    return pg.drop(columns="starter"), pa


def batter_k_rates(pa: pd.DataFrame) -> pd.DataFrame:
    """Strict-prior strikeout rate per batter vs each pitcher hand: season to date + half the prior season, shrunk."""
    b = pa.groupby(["batter", "p_throws", "season", "game_date"]).agg(k=("k", "sum"), n=("k", "size")).reset_index()
    b = b.sort_values(["batter", "p_throws", "game_date"])
    g = b.groupby(["batter", "p_throws", "season"])
    b["k_cur"] = g.k.cumsum() - b.k
    b["n_cur"] = g.n.cumsum() - b.n
    tot = b.groupby(["batter", "p_throws", "season"]).agg(k_s=("k", "sum"), n_s=("n", "sum")).reset_index()
    tot["season"] += 1
    b = b.merge(tot, on=["batter", "p_throws", "season"], how="left").fillna({"k_s": 0, "n_s": 0})
    b["rate"] = (b.k_cur + 0.5 * b.k_s + LEAGUE_K * SHRINK_PA) / (b.n_cur + 0.5 * b.n_s + SHRINK_PA)
    return b[["batter", "p_throws", "game_date", "rate"]]


def opponent_inputs(pa: pd.DataFrame, starts: pd.DataFrame) -> pd.DataFrame:
    """The opposing starting nine (first nine batters to bat) and their strict-prior K rates vs the hand."""
    lineup = (pa.sort_values("at_bat_number").drop_duplicates(["game_pk", "fielding_home", "batter"])
              .groupby(["game_pk", "fielding_home"]).head(9))
    lineup = lineup.assign(order=lineup.groupby(["game_pk", "fielding_home"]).cumcount())
    rates = batter_k_rates(pa)
    # Rate as of the game date (strictly prior: computed from earlier dates only).
    lineup = lineup.merge(starts[["game_pk", "fielding_home", "throws", "game_date"]].rename(columns={"throws": "hand"}),
                          on=["game_pk", "fielding_home", "game_date"], how="inner")
    m = lineup.merge(rates.rename(columns={"p_throws": "hand"}), on=["batter", "hand", "game_date"], how="left")
    m["rate"] = m.rate.fillna(LEAGUE_K)
    m["w"] = ORDER_W[m.order.clip(0, 8).to_numpy()]
    return m.groupby(["game_pk", "fielding_home"]).apply(
        lambda x: pd.Series({"opp_k_mean": x.rate.mean(), "opp_k_weighted": np.average(x.rate, weights=x.w)}),
        include_groups=False).reset_index()


def pitcher_inputs(pg: pd.DataFrame) -> pd.DataFrame:
    pg = pg.sort_values(["pitcher", "game_date", "game_pk"]).copy()
    by = pg.groupby("pitcher", sort=False)
    pg["rest_days"] = (pg.game_date - by.game_date.shift(1)).dt.days
    pg["pitches_last_app"] = by.pitches.shift(1)
    pg["start_share_l10"] = by.is_start.transform(lambda x: x.astype(float).shift(1).rolling(10, min_periods=1).mean())
    s = pg[pg.is_start].copy()
    gs = s.groupby("pitcher", sort=False)

    def roll(col, n):
        return gs[col].transform(lambda x: x.shift(1).rolling(n, min_periods=1).sum())
    for n in (3, 5):
        s[f"bf_sum{n}"], s[f"pitches_sum{n}"] = roll("bf", n), roll("pitches", n)
        s[f"cnt{n}"] = gs.bf.transform(lambda x: x.shift(1).rolling(n, min_periods=1).count())
    s["k_bf_l5"] = roll("k", 5) / s.bf_sum5
    s["bf_l3"], s["bf_l5"] = s.bf_sum3 / s.cnt3, s.bf_sum5 / s.cnt5
    s["pitches_l3"], s["pitches_l5"] = s.pitches_sum3 / s.cnt3, s.pitches_sum5 / s.cnt5
    s["whiff_l5"] = roll("whiffs", 5) / roll("swings", 5)
    s["csw_l5"] = roll("csws", 5) / s.pitches_sum5
    s["chase_l5"] = roll("chases", 5) / roll("out_zone", 5)
    s["velo_l3"] = gs.fb_v.transform(lambda x: x.shift(1).rolling(3, min_periods=1).mean())
    # Season to date over all appearances (starts and relief), strictly before the game.
    gss = pg.groupby(["pitcher", "season"], sort=False)
    for c in ("k", "bf", "pitches", "whiffs", "swings", "csws", "chases", "out_zone"):
        pg[f"{c}_cum"] = gss[c].cumsum() - pg[c].fillna(0)
    pg["velo_season"] = gss.fb_v.transform(lambda x: x.shift(1).expanding().mean())
    pg["start_cum"] = gss.is_start.cumsum() - pg.is_start.astype(int)
    pg["app_cum"] = gss.cumcount()
    keep = ["game_pk", "pitcher", "start_cum", "app_cum", "k_cum", "bf_cum", "pitches_cum", "whiffs_cum", "swings_cum", "csws_cum",
            "chases_cum", "out_zone_cum", "velo_season", "rest_days", "pitches_last_app", "start_share_l10"]
    s = s.drop(columns=["rest_days", "pitches_last_app", "start_share_l10"]).merge(pg[keep], on=["game_pk", "pitcher"], how="left")
    s["starts_season"] = s.groupby(["pitcher", "season"]).cumcount()
    s["bf_season"] = (s.groupby(["pitcher", "season"]).bf.cumsum() - s.bf) / s.starts_season.replace(0, np.nan)
    s["k_bf_season"] = s.k_cum / s.bf_cum.replace(0, np.nan)
    s["whiff_season"] = s.whiffs_cum / s.swings_cum.replace(0, np.nan)
    s["csw_season"] = s.csws_cum / s.pitches_cum.replace(0, np.nan)
    s["chase_season"] = s.chases_cum / s.out_zone_cum.replace(0, np.nan)
    s["velo_delta"] = s.velo_l3 - s.velo_season
    prior = pg.groupby(["pitcher", "season"]).agg(k_p=("k", "sum"), bf_p=("bf", "sum"), starts_p=("is_start", "sum"),
                                                  apps_p=("is_start", "size")).reset_index()
    prior["season"] += 1
    s = s.merge(prior, on=["pitcher", "season"], how="left")
    s["k_bf_prior"] = s.k_p / s.bf_p
    s["start_share"] = (s.start_cum.fillna(0) + s.starts_p.fillna(0)) / (s.app_cum.fillna(0) + s.apps_p.fillna(0)).replace(0, np.nan)
    s["k_bf_shrunk"] = (s.k_cum.fillna(0) + 0.5 * s.k_p.fillna(0) + LEAGUE_K * SHRINK_PA) / (
        s.bf_cum.fillna(0) + 0.5 * s.bf_p.fillna(0) + SHRINK_PA)
    s["prior_starts_l5"] = s.cnt5.fillna(0)
    thin = s.prior_starts_l5 < 3
    for c in ("k_bf_l5", "bf_l3", "bf_l5", "pitches_l3", "pitches_l5", "whiff_l5", "csw_l5", "chase_l5"):
        s[f"{c}_m"] = s[c].where(~thin)
    s["rest_capped"] = s.rest_days.clip(upper=30)
    s["long_absence"] = (s.rest_days > 30).astype(float)
    s["is_home"] = s.fielding_home.astype(float)
    s["throws_r"] = s.throws.eq("R").astype(float)
    # Park factor: home park K/BF over the prior season relative to the league.
    park = pg.groupby(["home_team", "season"]).agg(k=("k", "sum"), bf=("bf", "sum")).reset_index()
    lg = pg.groupby("season").agg(k=("k", "sum"), bf=("bf", "sum"))
    park["park_k_factor"] = (park.k / park.bf) / park.season.map(lg.k / lg.bf)
    park["season"] += 1
    return s.merge(park[["home_team", "season", "park_k_factor"]], on=["home_team", "season"], how="left")


# ------------------------------------------------------------------------------- market

def name_map() -> dict[str, int]:
    c = pd.read_csv(CHADWICK, usecols=["key_mlbam", "name_first", "name_last", "mlb_played_last"], dtype=str)
    c = c[c.key_mlbam.notna() & c.mlb_played_last.fillna("0").astype(float).ge(2018)]
    out = {norm(f"{a} {b}"): int(k) for k, a, b in zip(c.key_mlbam, c.name_first, c.name_last)}
    for f in glob.glob(str(STATSAPI / "*" / "feed_live.json")):
        for p in json.load(open(f))["gameData"]["players"].values():
            out.setdefault(norm(p["fullName"]), int(p["id"]))
    return out


def market_rows(market: str = "pitcher_strikeouts") -> pd.DataFrame:
    local = pd.read_csv(LOCAL_LINES)
    local = local[local.market.eq(market)].assign(source="local_history")
    rows = []
    for f in glob.glob(str(BACKFILL / "2026" / "*" / "*__close.json")):
        j = json.load(open(f))
        e = j.get("data") or {}
        for b in e.get("bookmakers", []):
            for m in b.get("markets", []):
                if m["key"] != market:
                    continue
                for o in m["outcomes"]:
                    rows.append((Path(f).parent.name, e["commence_time"], b["key"], o.get("description"), o["name"],
                                 o.get("point"), o.get("price")))
    back = pd.DataFrame(rows, columns=["date", "commence", "book", "pitcher", "side", "point", "price"]).assign(source="backfill_close")
    q = pd.concat([local[back.columns], back], ignore_index=True)
    q["commence"] = pd.to_datetime(q.commence, utc=True)
    q["game_date"] = q.commence.dt.tz_convert("America/New_York").dt.normalize().dt.tz_localize(None)
    # Backfill wins for a pitcher-date it covers.
    have = set(zip(q[q.source.eq("backfill_close")].game_date, q[q.source.eq("backfill_close")].pitcher.map(norm)))
    q["who"] = q.pitcher.map(norm)
    q = q[q.source.eq("backfill_close") | ~pd.Series(list(zip(q.game_date, q.who))).isin(have).to_numpy()]
    q["dec"] = np.where(q.price > 0, 1 + q.price / 100, 1 + 100 / -q.price)
    two = q.pivot_table(index=["game_date", "who", "point", "book"], columns="side", values="dec", aggfunc="last")
    two = two.dropna(subset=["Over", "Under"]).reset_index()
    io, iu = 1 / two.Over, 1 / two.Under
    two = two.assign(p_over=io / (io + iu))[(io + iu) <= HOLD_CAP]
    mk = two.groupby(["game_date", "who", "point"]).agg(market_p_over=("p_over", "median"),
                                                        books=("book", "nunique")).reset_index()
    mk = mk[mk.books >= 2]
    mk["pitcher"] = mk.who.map(name_map())
    return mk


# ------------------------------------------------------------------------------- scoring

def log_loss(p, y):
    p = np.clip(np.asarray(p, float), 1e-6, 1 - 1e-6)
    return -(y * np.log(p) + (1 - y) * np.log(1 - p))


def clustered(diff: np.ndarray, dates: np.ndarray, n: int = 2000, seed: int = 7) -> list[float]:
    rng = np.random.default_rng(seed)
    days = pd.Series(diff).groupby(dates)
    sums, counts = days.sum().to_numpy(), days.size().to_numpy()
    k = len(sums)
    draws = rng.integers(0, k, size=(n, k))
    est = sums[draws].sum(axis=1) / counts[draws].sum(axis=1)
    return [float(np.quantile(est, 0.025)), float(np.quantile(est, 0.975))]


def fit_two_part(train: pd.DataFrame):
    x = lambda f: f[FEATURES2].astype(float).to_numpy()  # noqa: E731
    bf_model = HistGradientBoostingRegressor(**KW).fit(x(train), train.bf.to_numpy(int))
    rate_model = HistGradientBoostingRegressor(**RATE_KW).fit(x(train), (train.k / train.bf).to_numpy(),
                                                               sample_weight=train.bf.to_numpy(float))
    # Out-of-fold batters-faced residuals (each season predicted by a model fitted on the other two).
    res = []
    for season in sorted(train.season.unique()):
        fit_on, held = train[train.season.ne(season)], train[train.season.eq(season)]
        m = HistGradientBoostingRegressor(**KW).fit(x(fit_on), fit_on.bf.to_numpy(int))
        res.append(pd.DataFrame({"mu": m.predict(x(held)), "r": held.bf.to_numpy(float) - m.predict(x(held))}))
    res = pd.concat(res, ignore_index=True)
    edges = np.quantile(res.mu, [0.2, 0.4, 0.6, 0.8])
    res["bin"] = np.searchsorted(edges, res.mu)
    spread = np.vstack([np.quantile(res[res.bin.eq(b)].r, QUANTILES) for b in range(5)])
    return bf_model, rate_model, edges, spread


def two_part_p_over(frame: pd.DataFrame, lines: np.ndarray, parts_) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    from scipy.stats import binom
    bf_model, rate_model, edges, spread = parts_
    x = frame[FEATURES2].astype(float).to_numpy()
    mu = bf_model.predict(x)
    p = np.clip(rate_model.predict(x), 0.02, 0.6)
    bf = np.clip(np.rint(mu[:, None] + spread[np.searchsorted(edges, mu)]), 1, 40)
    p_over = binom.sf(np.floor(lines)[:, None], bf, p[:, None]).mean(axis=1)
    return p_over, mu, p


# Pitch quality (operator 2026-11-20: "Pitch quality first"). Per pitch, a whiff model and a
# called-plus-swinging-strike model from physics only (no location): pitch type, velocity, movement,
# spin, spin axis, extension and release point (arm side mirrored for left-handers), same-side
# matchup, and differences from the pitcher's fastball in the same game. For each season the models
# are fitted on the two previous seasons only, so a pitch's expected value never uses its own season;
# pitcher inputs then average them over earlier games (season to date, last 3 starts, prior season).
PHYS = ["release_speed", "pfx_x", "pfx_z", "release_spin_rate", "release_extension", "release_pos_x", "release_pos_z",
        "spin_axis"]
PITCH_CODES = {t: i for i, t in enumerate(["FF", "SI", "FC", "SL", "ST", "SV", "CU", "KC", "CS", "CH", "FS", "FO", "SC", "KN", "EP", "FA"])}
STUFF_IN = ["ptype", "release_speed", "pfx_x", "pfx_z", "release_spin_rate", "release_extension", "release_pos_x",
            "release_pos_z", "spin_axis", "same_side", "d_velo", "d_pfx_x", "d_pfx_z"]
STUFF_KW = dict(max_iter=150, max_leaf_nodes=31, learning_rate=0.1, early_stopping=False, random_state=42)
STUFF_TRAIN_ROWS = 800_000
STUFF_FIRST_SEASON = 2022   # first season scored; earlier seasons are history only (2019 on the 2018-2026 platform v3)
FEATURES4_ADD = ["xwhiff_season", "xwhiff_l3", "xwhiff_prior", "xcsw_season", "xcsw_l3", "xcsw_prior"]


def stuff_pitches() -> pd.DataFrame:
    cols = ["game_pk", "game_type", "pitcher", "p_throws", "stand", "pitch_type", "description"] + PHYS
    pt = parts("pitches", cols)
    pt = pt[pt.game_type.eq("R")].drop(columns="game_type")
    for c in PHYS:
        pt[c] = pd.to_numeric(pt[c], errors="coerce")
    left = pt.p_throws.eq("L")
    pt.loc[left, "pfx_x"] *= -1
    pt.loc[left, "release_pos_x"] *= -1
    pt.loc[left, "spin_axis"] = 360 - pt.loc[left, "spin_axis"]
    pt["ptype"] = pt.pitch_type.map(PITCH_CODES).astype(float)
    pt["same_side"] = pt.p_throws.eq(pt.stand).astype(float)
    fb = pt[pt.pitch_type.isin(FASTBALLS)].groupby(["game_pk", "pitcher"])[["release_speed", "pfx_x", "pfx_z"]].mean()
    fb.columns = ["fb_v", "fb_x", "fb_z"]
    pt = pt.merge(fb.reset_index(), on=["game_pk", "pitcher"], how="left")
    pt["d_velo"], pt["d_pfx_x"], pt["d_pfx_z"] = pt.release_speed - pt.fb_v, pt.pfx_x - pt.fb_x, pt.pfx_z - pt.fb_z
    d = pt.description.astype(str)
    pt["y_whiff"] = d.isin(WHIFFS).astype(int)
    pt["y_csw"] = (d.isin(WHIFFS) | d.isin(CALLED)).astype(int)
    return pt.drop(columns=["fb_v", "fb_x", "fb_z", "description", "pitch_type", "stand"])


def stuff_scores(pt: pd.DataFrame, game_season: pd.Series, per_pitch: bool = False) -> pd.DataFrame:
    from sklearn.ensemble import HistGradientBoostingClassifier
    pt = pt.assign(season=pt.game_pk.map(game_season))
    out = []
    for season in sorted(pt.season.dropna().unique()):
        season = int(season)
        if season < STUFF_FIRST_SEASON:
            continue
        hist = pt[pt.season.between(season - 2, season - 1)]
        hist = hist.sample(min(len(hist), STUFF_TRAIN_ROWS), random_state=season)
        cur = pt[pt.season.eq(season)]
        row = {"game_pk": cur.game_pk.to_numpy(), "pitcher": cur.pitcher.to_numpy(), "ptype": cur.ptype.to_numpy()}
        for target in ("y_whiff", "y_csw"):
            m = HistGradientBoostingClassifier(**STUFF_KW).fit(hist[STUFF_IN].to_numpy(float), hist[target].to_numpy())
            row["x" + target[2:]] = m.predict_proba(cur[STUFF_IN].to_numpy(float))[:, 1]
        out.append(pd.DataFrame(row))
    sc = pd.concat(out, ignore_index=True)
    if per_pitch:
        return sc
    return sc.groupby(["game_pk", "pitcher"]).agg(xwhiff_sum=("xwhiff", "sum"), xcsw_sum=("xcsw", "sum"),
                                                  xn=("xwhiff", "size")).reset_index()


def stuff_inputs(starts: pd.DataFrame, pg: pd.DataFrame, placeholders: pd.DataFrame | None = None) -> pd.DataFrame:
    """placeholders (live scoring, 2026-11-21): unplayed starts (game_pk, pitcher, game_date, season,
    is_start) appended with zero pitch-quality sums, so their inputs use earlier games only."""
    game_season = pg.drop_duplicates("game_pk").set_index("game_pk").season
    sc = stuff_scores(stuff_pitches(), game_season)
    g = pg[["game_pk", "pitcher", "game_date", "season", "is_start"]].merge(sc, on=["game_pk", "pitcher"], how="inner")
    if placeholders is not None and len(placeholders):
        g = pd.concat([g, placeholders[["game_pk", "pitcher", "game_date", "season", "is_start"]].assign(
            xwhiff_sum=0.0, xcsw_sum=0.0, xn=0.0)], ignore_index=True)
    g = g.sort_values(["pitcher", "game_date", "game_pk"])
    gs = g.groupby(["pitcher", "season"], sort=False)
    for c in ("xwhiff_sum", "xcsw_sum", "xn"):
        g[c + "_cum"] = gs[c].cumsum() - g[c]
    g["xwhiff_season"] = g.xwhiff_sum_cum / g.xn_cum.replace(0, np.nan)
    g["xcsw_season"] = g.xcsw_sum_cum / g.xn_cum.replace(0, np.nan)
    st = g[g.is_start].copy()
    gst = st.groupby("pitcher", sort=False)
    r = lambda c: gst[c].transform(lambda x: x.shift(1).rolling(3, min_periods=1).sum())  # noqa: E731
    st["xwhiff_l3"], st["xcsw_l3"] = r("xwhiff_sum") / r("xn"), r("xcsw_sum") / r("xn")
    prior = g.groupby(["pitcher", "season"]).agg(a=("xwhiff_sum", "sum"), b=("xcsw_sum", "sum"), n=("xn", "sum")).reset_index()
    prior["xwhiff_prior"], prior["xcsw_prior"] = prior.a / prior.n, prior.b / prior.n
    prior["season"] += 1
    st = st.merge(prior[["pitcher", "season", "xwhiff_prior", "xcsw_prior"]], on=["pitcher", "season"], how="left")
    return st[["game_pk", "pitcher"] + FEATURES4_ADD]


def transaction_inputs(starts: pd.DataFrame) -> pd.DataFrame:
    rows = []
    for f in sorted(TRANSACTIONS.glob("*/*-*.json")):
        if f.name.endswith(".meta.json") or f.stem < TRANSACTIONS_FIRST_MONTH:
            continue
        for t in json.load(open(f)).get("transactions", []):
            p, d = (t.get("person") or {}).get("id"), t.get("date")
            desc = str(t.get("description", "")).lower()
            if not p or not d:
                continue
            kind = ("il_out" if "placed" in desc and "injured list" in desc else
                    "il_back" if "activated" in desc and "injured list" in desc else
                    "callup" if t.get("typeCode") in ("CU", "SE") or "recalled" in desc or "selected the contract" in desc
                    else None)
            if kind:
                rows.append((int(p), pd.Timestamp(d), kind))
    tx = pd.DataFrame(rows, columns=["pitcher", "date", "kind"]).drop_duplicates().sort_values("date")
    out = starts[["game_pk", "pitcher", "game_date"]].sort_values("game_date").copy()
    out["pitcher"] = out.pitcher.astype("int64")

    def last(kind, name):
        k = tx[tx.kind.eq(kind)][["pitcher", "date"]].rename(columns={"date": name})
        return pd.merge_asof(out, k, left_on="game_date", right_on=name, by="pitcher", direction="backward")[name]
    out["back"], out["call"] = last("il_back", "back").to_numpy(), last("callup", "call").to_numpy()
    outs = tx[tx.kind.eq("il_out")][["pitcher", "date"]].rename(columns={"date": "out_date"})
    b = out[["pitcher", "back"]].dropna().drop_duplicates().sort_values("back")
    b = pd.merge_asof(b, outs.sort_values("out_date"), left_on="back", right_on="out_date", by="pitcher", direction="backward")
    out = out.merge(b, on=["pitcher", "back"], how="left")
    out["days_since_il_return"] = (out.game_date - out.back).dt.days.clip(upper=60)
    out["il_stint_days"] = (out.back - out.out_date).dt.days.clip(upper=120).where(out.days_since_il_return.le(30))
    out["days_since_callup"] = (out.game_date - out.call).dt.days.clip(upper=60)
    return out[["game_pk", "pitcher", "days_since_il_return", "il_stint_days", "days_since_callup"]]


def _with_features(cols, fn, *args):
    global FEATURES2
    saved, FEATURES2 = FEATURES2, cols
    try:
        return fn(*args)
    finally:
        FEATURES2 = saved


def fit_two_part_v3(train: pd.DataFrame):
    global FEATURES2
    saved, FEATURES2 = FEATURES2, FEATURES3
    try:
        return fit_two_part(train)
    finally:
        FEATURES2 = saved


def p_over_v3(frame, lines, parts_):
    global FEATURES2
    saved, FEATURES2 = FEATURES2, FEATURES3
    try:
        return two_part_p_over(frame, lines, parts_)
    finally:
        FEATURES2 = saved


def main() -> int:
    OUT.mkdir(parents=True, exist_ok=True)
    pg, pa = pitcher_games()
    starts = pitcher_inputs(pg)
    starts = starts.merge(opponent_inputs(pa, starts), on=["game_pk", "fielding_home"], how="left")
    starts["pitcher"] = starts.pitcher.astype("int64")
    starts = starts.merge(transaction_inputs(starts), on=["game_pk", "pitcher"], how="left")
    pg["pitcher"] = pg.pitcher.astype("int64")
    starts = starts.merge(stuff_inputs(starts, pg), on=["game_pk", "pitcher"], how="left")
    starts = starts[starts.season.ge(2022)].copy()
    ok = starts.k_bf_shrunk.notna()
    train = starts[ok & starts.season.between(2022, 2024)]
    model = HistGradientBoostingRegressor(**KW).fit(train[FEATURES].astype(float).to_numpy(), train.k.to_numpy(int))
    starts["lam_model"] = model.predict(starts[FEATURES].astype(float).to_numpy())
    starts["lam_base"] = starts.k_bf_shrunk * starts.bf_l5.fillna(starts.bf_season).fillna(22.0)
    two = fit_two_part(train)
    _, starts["bf_mu"], starts["k_rate"] = two_part_p_over(starts, np.full(len(starts), 4.5), two)
    starts["lam_two"] = starts.bf_mu * starts.k_rate
    three = fit_two_part_v3(train)
    _, starts["bf_mu3"], starts["k_rate3"] = p_over_v3(starts, np.full(len(starts), 4.5), three)
    features4 = FEATURES3 + FEATURES4_ADD
    four = _with_features(features4, fit_two_part, train)
    _, starts["bf_mu4"], starts["k_rate4"] = _with_features(features4, two_part_p_over, starts, np.full(len(starts), 4.5), four)
    starts.drop(columns=[c for c in starts.columns if c.endswith("_cum")]).to_csv(OUT / "starts.csv.gz", index=False)

    mk = market_rows()
    rows = mk.merge(starts[["game_pk", "game_date", "pitcher", "season", "k", "lam_model", "lam_base"] + sorted(set(FEATURES2) | set(FEATURES3) | set(FEATURES4_ADD))],
                    on=["game_date", "pitcher"], how="inner")
    rows["y"] = (rows.k > rows.point).astype(float)
    th = np.floor(rows.point).astype(int).to_numpy()
    rows["p_model"] = poisson.sf(th, rows.lam_model.to_numpy())
    rows["p_base"] = poisson.sf(th, rows.lam_base.to_numpy())
    rows["p_two"] = two_part_p_over(rows, rows.point.to_numpy(float), two)[0]
    rows["p_three"] = p_over_v3(rows, rows.point.to_numpy(float), three)[0]
    rows["p_four"] = _with_features(features4, two_part_p_over, rows, rows.point.to_numpy(float), four)[0]
    rows = rows.drop(columns=[c for c in set(FEATURES2) | set(FEATURES3) | set(FEATURES4_ADD) if c in rows])
    rows["main"] = rows.books.eq(rows.groupby(["game_date", "pitcher"]).books.transform("max"))
    rows.to_csv(OUT / "market_rows.csv.gz", index=False)

    out = []
    windows = {"2025 (criteria 1-2)": rows.season.eq(2025),
               "2026 Apr-Jul (criterion 3)": rows.game_date.between("2026-03-01", "2026-07-31"),
               "2026 Aug-Sep": rows.game_date.between("2026-08-01", "2026-09-30"),
               "2024 (in training)": rows.season.eq(2024)}
    for name, w in windows.items():
        for lines, sub in (("main line", w & rows.main), ("every line", w)):
            g = rows[sub]
            if g.empty:
                continue
            y = g.y.to_numpy()
            lm, lk, lb = log_loss(g.market_p_over, y), log_loss(g.p_model, y), log_loss(g.p_base, y)
            lt, l3, l4 = log_loss(g.p_two, y), log_loss(g.p_three, y), log_loss(g.p_four, y)
            d, d2, d3, d4 = lk - lm, lt - lm, l3 - lm, l4 - lm
            out.append({"window": name, "lines": lines, "rows": len(g), "pitchers": g.pitcher.nunique(),
                        "dates": g.game_date.nunique(), "market": lm.mean(), "model": lk.mean(), "baseline": lb.mean(),
                        "model_minus_market_x1000": 1e3 * d.mean(),
                        "ci95_x1000": [round(1e3 * c, 2) for c in clustered(d, g.game_date.to_numpy())],
                        "two_part": lt.mean(), "two_part_minus_market_x1000": 1e3 * d2.mean(),
                        "two_part_ci95_x1000": [round(1e3 * c, 2) for c in clustered(d2, g.game_date.to_numpy())],
                        "two_part_mean_p": g.p_two.mean(),
                        "rebuild": l3.mean(), "rebuild_minus_market_x1000": 1e3 * d3.mean(),
                        "rebuild_ci95_x1000": [round(1e3 * c, 2) for c in clustered(d3, g.game_date.to_numpy())],
                        "rebuild_mean_p": g.p_three.mean(),
                        "stuff": l4.mean(), "stuff_minus_market_x1000": 1e3 * d4.mean(),
                        "stuff_ci95_x1000": [round(1e3 * c, 2) for c in clustered(d4, g.game_date.to_numpy())],
                        "stuff_mean_p": g.p_four.mean(), "stuff_gap_sd": float((g.p_four - g.market_p_over).std()),
                        "over_rate": y.mean(), "market_mean_p": g.market_p_over.mean(), "model_mean_p": g.p_model.mean()})
    t = pd.DataFrame(out)
    t.to_csv(OUT / "grades.csv", index=False)
    match = {"market_lines_2plus_books": int(len(mk)), "pitcher_name_unmatched": int(mk.pitcher.isna().sum()),
             "matched_to_a_start": int(len(rows)), "train_starts": int(len(train)),
             "starts_by_season": starts.groupby("season").size().to_dict(),
             "mean_k_by_season": starts.groupby("season").k.mean().round(3).to_dict()}
    (OUT / "summary.json").write_text(json.dumps({"match": match, "features": FEATURES, "hyperparameters": KW,
                                                  "features_two_part": FEATURES2, "features_rebuild": FEATURES3, "grades": out}, indent=1, default=str) + "\n")
    pd.set_option("display.width", 250)
    print(json.dumps(match))
    print(t.round(4).to_string(index=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
