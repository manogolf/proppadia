#!/usr/bin/env python3
"""Starter outs recorded, from Statcast, checked against box scores (MLB 2027 off-season, 2026-11-21).

Research only, read-only. Operator 2026-11-21: "move to next in the plan" (pitcher outs after strikeouts).
Outs per starter are counted per half-inning from `outs_when_up`: for each pitcher's stint, the next
pitcher's first outs_when_up in that half-inning (or 3 if he finished it) minus his own first, so outs on
the bases between plate appearances (caught stealing, pickoffs) count. Checked against Retrosheet
p_ipouts 2022-2025 and StatsAPI innings pitched 2026 (normalized v2). Writes the per-start target to
tmp/mlb_outs_target.csv.gz (scratch) for the build.

    ./bin/python backend/mlb/scripts/research_mlb_pitcher_outs_target.py
"""
import glob, importlib.util, numpy as np, pandas as pd
spec = importlib.util.spec_from_file_location("k", "backend/mlb/scripts/research_mlb_pitcher_strikeouts_count_model.py")
k = importlib.util.module_from_spec(spec); spec.loader.exec_module(k)
pa = k.parts("plate_appearances", ["game_pk", "game_type", "pitcher", "inning", "inning_topbot", "at_bat_number", "outs_when_up", "events", "normalized_season"])
pa = pa[pa.game_type.eq("R")].copy()
for c in ("inning", "outs_when_up", "at_bat_number"): pa[c] = pd.to_numeric(pa[c], errors="coerce")
pa = pa.sort_values(["game_pk", "at_bat_number"])
first = pa.groupby(["game_pk", "inning_topbot"]).pitcher.first().rename("starter").reset_index()
pa = pa.merge(first, on=["game_pk", "inning_topbot"])
# per half-inning, each pitcher's stint: first outs_when_up, and the outs_when_up of the next pitcher's first PA (else 3)
h = pa.groupby(["game_pk", "inning_topbot", "inning", "pitcher"], sort=False).agg(o0=("outs_when_up", "first"), ab0=("at_bat_number", "first"),
     ab1=("at_bat_number", "last"), season=("normalized_season", "first"), starter=("starter", "first")).reset_index()
h = h.sort_values(["game_pk", "inning_topbot", "inning", "ab0"])
h["next_o0"] = h.groupby(["game_pk", "inning_topbot", "inning"]).o0.shift(-1)
# last PA of the half-inning: did it end with 3 outs? (games can end mid-inning on a walk-off; starters rarely)
last_pa = pa.groupby(["game_pk", "inning_topbot", "inning"]).at_bat_number.max().rename("hab_last").reset_index()
h = h.merge(last_pa, on=["game_pk", "inning_topbot", "inning"])
end_events = pa.set_index(["game_pk", "at_bat_number"]).events
OUTS = {"field_out": 1, "strikeout": 1, "force_out": 1, "sac_fly": 1, "sac_bunt": 1, "fielders_choice_out": 1, "grounded_into_double_play": 2,
        "double_play": 2, "strikeout_double_play": 2, "sac_fly_double_play": 2, "sac_bunt_double_play": 2, "triple_play": 3, "other_out": 1}
h["outs"] = np.where(h.next_o0.notna(), h.next_o0 - h.o0, 3 - h.o0)
s = h[h.pitcher.eq(h.starter)].groupby(["game_pk", "pitcher"]).agg(outs=("outs", "sum"), season=("season", "first")).reset_index()
s["game_pk"], s["pitcher"] = s.game_pk.astype("int64"), s.pitcher.astype("int64")
# box scores
R = "backend/mlb/data/external/normalized/v2"
rs = pd.concat([pd.read_parquet(f, columns=["game_pk", "player_id", "p_gs", "p_ipouts"]) for f in glob.glob(f"{R}/player_game_pitching/season=202[2-5]/*.parquet")])
rs = rs[pd.to_numeric(rs.p_gs, errors="coerce").eq(1) & rs.game_pk.notna() & rs.player_id.notna()]
rs = rs.assign(game_pk=pd.to_numeric(rs.game_pk).astype("int64"), pitcher=pd.to_numeric(rs.player_id).astype("int64"), box=pd.to_numeric(rs.p_ipouts))
sa = pd.concat([pd.read_parquet(f) for f in glob.glob(f"{R}/player_game_pitching/season=2026/*.parquet")])
sa = sa[pd.to_numeric(sa.games_started, errors="coerce").eq(1)]
ip = sa.innings_pitched.astype(str).str.split(".", expand=True)
sa = sa.assign(game_pk=pd.to_numeric(sa.game_pk).astype("int64"), pitcher=pd.to_numeric(sa.player_id).astype("int64"),
               box=pd.to_numeric(ip[0]) * 3 + pd.to_numeric(ip[1]).fillna(0))
box = pd.concat([rs[["game_pk", "pitcher", "box"]], sa[["game_pk", "pitcher", "box"]]]).drop_duplicates(["game_pk", "pitcher"])
m = s.merge(box, on=["game_pk", "pitcher"], how="left")
for y, g in m.groupby("season"):
    b = g[g.box.notna()]
    print(int(y), "starts", len(g), "matched", len(b), "| exact", round((b.outs == b.box).mean(), 4), "within 1", round(((b.outs - b.box).abs() <= 1).mean(), 4),
          "| mean diff", round((b.outs - b.box).mean(), 3), "| mean outs", round(g.outs.mean(), 2))
bad = m[m.box.notna() & (m.outs != m.box)]
print("mismatch diff counts:", (bad.outs - bad.box).value_counts().head(6).to_dict())
s.to_csv("tmp/mlb_outs_target.csv.gz", index=False)
