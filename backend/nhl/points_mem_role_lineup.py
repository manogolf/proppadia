"""Points memory, role and lineup inputs (NHL Backlog P2.96).

Shared by the research script (`scripts/research_nhl_points_mem_role_lineup.py`), the Points candidate freeze and the
Points candidate shadow ``TOTALS_PPU_3S_MRL``:

- SOG's memory and role (`sog_memory_role.MEM_ROLE`) and the shift-chart lineup inputs (`sog_lineup_inputs.LINEUP`),
  built live by the SOG candidate shadow's own path for the same daily run;
- ``PTS_MEM``: points per 60, exponentially decayed with half-lives of 10, 30 and 80 games, strictly prior;
- ``lm_pts60``: the previous game's two linemates (shift charts), their 30-game points per 60 as of tonight.

Points come from official outcomes (2023-24..2025-26 frozen in the arm's history file; this season from the
reconciliation packages before the slate), minutes from the skater logs.
"""
from __future__ import annotations

from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from backend.nhl.sog_lineup_inputs import LINEUP
from backend.nhl.sog_memory_role import MEM_ROLE

ROOT = Path(__file__).resolve().parents[2]
KEYS = ["game_id", "player_id"]
HALF_LIVES = (10, 30, 80)
PTS_MEM = [f"pts60_hl{h}" for h in HALF_LIVES]
MRL = MEM_ROLE + LINEUP + PTS_MEM + ["lm_pts60"]
HISTORY_COLUMNS = ["player_id", "game_id", "game_date", "goals", "assists", "toi_minutes"]
POSTGAME = ROOT / "artifacts/operational/nhl/postgame_reconciliation"


def points_memory(pm: pd.DataFrame) -> pd.DataFrame:
    """PTS_MEM on rows that are one played player-game each (HISTORY_COLUMNS; targets carry NaN results)."""
    f = pm.assign(pts=pm.goals + pm.assists, game_date=pd.to_datetime(pm.game_date))
    f = f.sort_values(["player_id", "game_date", "game_id"]).reset_index(drop=True)
    by = f.groupby("player_id", sort=False)
    for h in HALF_LIVES:
        toi = by.toi_minutes.transform(lambda s: s.shift(1).ewm(halflife=h).mean())
        f[f"pts60_hl{h}"] = by.pts.transform(lambda s: s.shift(1).ewm(halflife=h).mean()) / toi * 60
    return f


def linemate_points(mem: pd.DataFrame, lm: pd.DataFrame, rows: pd.DataFrame | None = None) -> pd.DataFrame:
    """lm_pts60 for ``rows`` (default every row of ``mem``): previous game's linemates' pts60_hl30 as of the row's date."""
    lm = lm.drop_duplicates(KEYS).set_index(KEYS)[["lm1", "lm2"]]
    f = mem[KEYS + ["game_date"]].sort_values(["player_id", "game_date", "game_id"]).reset_index(drop=True)
    f["prev"] = f.groupby("player_id").game_id.shift(1)
    if rows is not None:
        f = f.merge(rows[KEYS], on=KEYS)
    p = lm.reindex(pd.MultiIndex.from_arrays([f.prev.fillna(-1).astype("int64"), f.player_id.astype("int64")])).to_numpy()
    rate = mem[["player_id", "game_date", "pts60_hl30"]].dropna().sort_values("game_date")
    vals = []
    for k in range(2):
        q = pd.DataFrame({"player_id": p[:, k], "game_date": f.game_date, "row": np.arange(len(f))}).dropna()
        q["player_id"] = q.player_id.astype("int64")
        q = pd.merge_asof(q.sort_values("game_date"), rate, on="game_date", by="player_id", direction="backward")
        v = np.full(len(f), np.nan)
        v[q.row.to_numpy()] = q.pts60_hl30.to_numpy()
        vals.append(v)
    with np.errstate(all="ignore"):
        f["lm_pts60"] = np.nanmean(np.vstack(vals), axis=0) if len(f) else np.nan
    return f[KEYS + ["lm_pts60"]]


def season_outcomes(slate_date: str) -> pd.DataFrame:
    """This season's official goals and assists from the latest reconciliation package of each date before the slate."""
    frames = []
    for d in sorted(POSTGAME.glob(f"{slate_date[:4]}-*")) + sorted(POSTGAME.glob(f"{int(slate_date[:4]) + 1}-0*")):
        if d.name >= slate_date or not d.name[:4].isdigit():
            continue
        files = sorted(d.glob("*/canonical_skater_outcomes.csv"))
        if not files:
            continue
        o = pd.read_csv(files[-1])
        o = o[o.official_final.astype(str).str.lower().isin({"true", "t", "1"}) & o.game_id.astype(str).str[4:6].eq("02")]
        frames.append(o.assign(game_date=d.name))
    o = pd.concat(frames, ignore_index=True).drop_duplicates(KEYS, keep="last")
    return o.rename(columns={"official_goals": "goals", "official_assists": "assists"})[KEYS + ["game_date", "goals", "assists"]]


def live_points_inputs(targets: pd.DataFrame, slate_date: str, history: pd.DataFrame, logs: pd.DataFrame,
                       lm: pd.DataFrame) -> pd.DataFrame:
    """PTS_MEM and lm_pts60 for tonight's rows (``targets``: KEYS) from the frozen history, this season's
    official outcomes before the slate and the capture's skater logs (minutes)."""
    cur = season_outcomes(slate_date).astype({"game_id": "int64", "player_id": "int64"})
    lg = logs[logs.game_id.astype(str).str[4:6].eq("02") & logs.toi_minutes.gt(0)][KEYS + ["toi_minutes"]]
    cur = cur.merge(lg.astype({"game_id": "int64", "player_id": "int64"}), on=KEYS)
    pm = pd.concat([cur[HISTORY_COLUMNS], history[HISTORY_COLUMNS]], ignore_index=True).drop_duplicates(KEYS, keep="first")
    pm = pm[pd.to_datetime(pm.game_date) < pd.Timestamp(slate_date)]
    t = targets[KEYS].drop_duplicates().assign(game_date=slate_date, goals=np.nan, assists=np.nan, toi_minutes=np.nan)
    mem = points_memory(pd.concat([pm, t], ignore_index=True))
    out = mem.merge(t[KEYS], on=KEYS)[KEYS + PTS_MEM]
    return out.merge(linemate_points(mem, lm, rows=t), on=KEYS, how="left")


def live_inputs(capture_dir: Path, frame: pd.DataFrame, slate_date: str, history: pd.DataFrame,
                now: pd.Timestamp | None = None) -> tuple[pd.DataFrame, dict[str, Any]]:
    """All MRL inputs for a Points capture: MEM_ROLE and LINEUP via the SOG shadow's path for the same daily run,
    PTS_MEM and lm_pts60 from ``live_points_inputs``. Rows the SOG run lacks stay missing."""
    from backend.nhl import sog_candidate_shadows as sog
    from backend.nhl import sog_lineup_inputs as lineup
    run_dir = sog.RUNS_ROOT / sog.run_id_of(capture_dir)
    sf, _ = sog.capture_inputs(run_dir, capture_dir, slate_date, now)
    li, lmeta = lineup.target_inputs(sf, slate_date)
    sf = sf.merge(li, on=KEYS, how="left")
    logs = pd.read_csv(Path(capture_dir) / "source_input_02_official_skater_logs.csv")
    pts = live_points_inputs(frame[KEYS], slate_date, history, logs, pd.read_pickle(lineup.CACHE / "linemates.pkl"))
    out = frame[KEYS].merge(sf[KEYS + MEM_ROLE + LINEUP].drop_duplicates(KEYS), on=KEYS, how="left").merge(pts, on=KEYS, how="left")
    return out, {"lineup": {k: v for k, v in lmeta.items() if k != "coverage"},
                 "sog_rows_matched": float(out[MEM_ROLE[0]].notna().mean())}
