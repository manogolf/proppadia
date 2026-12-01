from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any, Dict, Optional
from zoneinfo import ZoneInfo

from backend.shared.db import pg_fetchall, pg_fetchone
from .prop_repository import ensure_user_props_table


# Saves lines stored from February to 2026-11-30 are ten times too large (NHL Backlog P2.70).
_LINE_SQL = "CASE WHEN p.prop = 'goalie_saves' AND p.line >= 100 THEN p.line / 10 ELSE p.line END"


def _resolve_target_date(date: Optional[str]):
    if date:
        try:
            return datetime.fromisoformat(date).date(), None
        except ValueError:
            return None, "invalid date format; expected YYYY-MM-DD"
    return datetime.now(ZoneInfo("America/New_York")).date(), None


def fetch_games_today(date: Optional[str], limit: int, offset: int) -> Dict[str, Any]:
    target_date, err = _resolve_target_date(date)
    if err:
        return {"ok": False, "error": err}

    sql = """
        SELECT
            g.game_id,
            g.game_date,
            g.start_time_utc,
            g.status,
            g.season,
            g.game_type,
            g.home_team_id,
            g.away_team_id,
            g.home_team_code AS home_abbr,
            g.away_team_code AS away_abbr
        FROM nhl.games g
        WHERE g.game_date = %s
        ORDER BY g.start_time_utc NULLS LAST, g.game_id
        LIMIT %s OFFSET %s
    """
    try:
        rows = pg_fetchall(sql, (target_date, limit, offset))
        return {"ok": True, "date": str(target_date), "count": len(rows), "rows": rows}
    except Exception as e:
        return {"ok": False, "error": f"{type(e).__name__}: {e}"}


def fetch_props_today(date: Optional[str], limit: int, offset: int) -> Dict[str, Any]:
    target_date, err = _resolve_target_date(date)
    if err:
        return {"ok": False, "error": err}

    sql = f"""
        SELECT
            p.prediction_id, p.player_id, p.game_id, p.prop, ({_LINE_SQL})::numeric(4,1) AS line, p.p_over,
            p.model_version, p.created_at
        FROM nhl.predictions p
        JOIN nhl.games g ON g.game_id = p.game_id
        WHERE g.game_date = %s
        ORDER BY p.created_at DESC
        LIMIT %s OFFSET %s
    """
    try:
        rows = pg_fetchall(sql, (target_date, limit, offset))
        return {"ok": True, "date": str(target_date), "count": len(rows), "rows": rows}
    except Exception as e:
        return {"ok": False, "error": f"{type(e).__name__}: {e}"}


def fetch_sog(date: Optional[str], limit: int, offset: int):
    sql = """
    WITH base AS (
    SELECT
        p.player_id,
        p.game_id,
        p.line,
        p.p_over
    FROM nhl.predictions p
    WHERE p.prop = 'shots_on_goal'
    ),
    joined AS (
    SELECT
        b.player_id,
        pl.full_name AS player_name,
        b.game_id,
        gm.game_date,
        COALESCE(s.team_id, pl.current_team_id) AS team_id,
        t.team AS team_abbr,
        t.full_team_name,
        b.line,
        b.p_over
    FROM base b
    JOIN nhl.games gm
        ON gm.game_id = b.game_id
    LEFT JOIN nhl.skater_game_logs_raw s
        ON s.player_id = b.player_id
    AND s.game_id   = b.game_id
    LEFT JOIN nhl.players pl
        ON pl.player_id = b.player_id
    LEFT JOIN nhl.teams t
        ON t.team_id = COALESCE(s.team_id, pl.current_team_id)
    WHERE (%s::date IS NULL OR gm.game_date = %s::date)
    )
    SELECT
    player_id,
    player_name,
    game_id,
    game_date,
    team_id,
    team_abbr,
    full_team_name,
    MAX(p_over) FILTER (WHERE line = 1.5) AS p_over_1_5,
    MAX(p_over) FILTER (WHERE line = 2.5) AS p_over_2_5,
    MAX(p_over) FILTER (WHERE line = 3.5) AS p_over_3_5
    FROM joined
    GROUP BY player_id, player_name, game_id, game_date, team_id, team_abbr, full_team_name
    ORDER BY game_id, team_abbr NULLS LAST, player_name NULLS LAST
    LIMIT %s OFFSET %s;
    """
    try:
        return pg_fetchall(sql, (date, date, limit, offset))
    except Exception as e:
        return {"ok": False, "error": f"{type(e).__name__}: {e}"}


def fetch_market_lines(date: Optional[str]) -> Dict[str, Any]:
    """Model and market rows published by the NHL daily run (nhl.site_market_lines, P2.69)."""
    target_date, err = _resolve_target_date(date)
    if err:
        return {"ok": False, "error": err}
    sql = """
        SELECT
            m.game_id, m.player_id, pl.full_name AS player_name, m.prop,
            m.line::double precision AS line, m.slate_date, m.team_id, t.team AS team_abbr,
            g.home_team_code AS home_abbr, g.away_team_code AS away_abbr, g.start_time_utc,
            m.model_p_over, m.model_version, m.market_p_over, m.market_books,
            m.best_over_decimal::double precision AS best_over_decimal, m.best_over_book,
            m.best_under_decimal::double precision AS best_under_decimal, m.best_under_book,
            m.predicted_at, m.odds_observed_at, m.published_at, m.watch_note
        FROM nhl.site_market_lines m
        LEFT JOIN nhl.games g ON g.game_id = m.game_id
        LEFT JOIN nhl.players pl ON pl.player_id = m.player_id
        LEFT JOIN nhl.teams t ON t.team_id = m.team_id
        WHERE m.slate_date = %s
        ORDER BY m.prop, m.game_id, m.player_id, m.line
    """
    try:
        rows = pg_fetchall(sql, (target_date,))
    except Exception as e:
        return {"ok": False, "error": f"market lines unavailable ({type(e).__name__})"}
    published = [r["published_at"] for r in rows if r.get("published_at") is not None]
    return {"ok": True, "date": str(target_date), "count": len(rows),
            "published_at": max(published) if published else None, "rows": rows}


def fetch_saves(date: Optional[str], limit: int, offset: int):
    # The latest prediction per goalie, game and line.
    sql = f"""
    WITH base AS (
      SELECT DISTINCT ON (p.player_id, p.game_id, ({_LINE_SQL}))
        p.player_id,
        p.game_id,
        ({_LINE_SQL}) AS line,
        p.p_over
      FROM nhl.predictions p
      JOIN nhl.games g0 ON g0.game_id = p.game_id
      WHERE p.prop = 'goalie_saves'
        AND (%s::date IS NULL OR g0.game_date = %s::date)
        AND ({_LINE_SQL}) IN (18.5, 19.5, 20.5, 21.5, 22.5, 23.5)
      ORDER BY p.player_id, p.game_id, ({_LINE_SQL}), p.updated_at DESC NULLS LAST
    ),
    joined AS (
      SELECT
        b.player_id,
        pl.full_name AS player_name,
        b.game_id,
        gm.game_date,
        COALESCE(gl.team_id, pl.current_team_id) AS team_id,
        t.team AS team_abbr,
        t.full_team_name,
        b.line,
        b.p_over
      FROM base b
      JOIN nhl.games gm
        ON gm.game_id = b.game_id
      LEFT JOIN nhl.goalie_game_logs_raw gl
        ON gl.player_id = b.player_id
       AND gl.game_id   = b.game_id
      LEFT JOIN nhl.players pl
        ON pl.player_id = b.player_id
      LEFT JOIN nhl.teams t
        ON t.team_id = COALESCE(gl.team_id, pl.current_team_id)
      WHERE (%s::date IS NULL OR gm.game_date = %s::date)
    )
    SELECT
      player_id,
      player_name,
      game_id,
      game_date,
      team_id,
      team_abbr,
      full_team_name,
      MAX(p_over) FILTER (WHERE line = 18.5) AS p_over_18_5,
      MAX(p_over) FILTER (WHERE line = 19.5) AS p_over_19_5,
      MAX(p_over) FILTER (WHERE line = 20.5) AS p_over_20_5,
      MAX(p_over) FILTER (WHERE line = 21.5) AS p_over_21_5,
      MAX(p_over) FILTER (WHERE line = 22.5) AS p_over_22_5,
      MAX(p_over) FILTER (WHERE line = 23.5) AS p_over_23_5
    FROM joined
    GROUP BY player_id, player_name, game_id, game_date, team_id, team_abbr, full_team_name
    ORDER BY game_id, team_abbr NULLS LAST, player_name NULLS LAST
    LIMIT %s OFFSET %s;
    """
    try:
        return pg_fetchall(sql, (date, date, date, date, limit, offset))
    except Exception as e:
        return {"ok": False, "error": f"{type(e).__name__}: {e}"}


def fetch_projected_goalies(date: Optional[str], limit: int = 100) -> Dict[str, Any]:
    target_date, err = _resolve_target_date(date)
    if err:
        return {"ok": False, "error": err}

    sql = """
        WITH ranked AS (
            SELECT
                tf.game_id,
                tf.team_id,
                t.team AS team_abbr,
                COALESCE(p.full_name, tf.player_id::text) AS goalie_name,
                tf.start_prob,
                ROW_NUMBER() OVER (
                    PARTITION BY tf.game_id, tf.team_id
                    ORDER BY tf.start_prob DESC NULLS LAST, COALESCE(p.full_name, tf.player_id::text)
                ) AS rn
            FROM nhl.training_features_goalie_saves_v2 tf
            JOIN nhl.games g
              ON g.game_id = tf.game_id
            LEFT JOIN nhl.players p
              ON p.player_id = tf.player_id
            LEFT JOIN nhl.teams t
              ON t.team_id = tf.team_id
            WHERE g.game_date = %s::date
        )
        SELECT
            game_id,
            team_id,
            team_abbr,
            goalie_name,
            start_prob
        FROM ranked
        WHERE rn = 1
        ORDER BY game_id, team_abbr NULLS LAST
        LIMIT %s
    """
    try:
        rows = pg_fetchall(sql, (target_date, limit))
        return {"ok": True, "date": str(target_date), "count": len(rows), "rows": rows}
    except Exception as e:
        return {"ok": False, "error": f"{type(e).__name__}: {e}"}


def fetch_sog_streaks(
    date: Optional[str],
    lookback_days: int,
    window_games: int,
    min_streak: int,
    top_n: int,
) -> Dict[str, Any]:
    target_date, err = _resolve_target_date(date)
    if err:
        return {"ok": False, "error": err}

    from_date = target_date - timedelta(days=lookback_days)

    sql = """
        WITH pred_base AS (
            SELECT
                p.player_id,
                p.game_id,
                p.line::float8 AS line_value,
                p.p_over::float8 AS p_over
            FROM nhl.predictions p
            JOIN nhl.games g
              ON g.game_id = p.game_id
            WHERE p.prop = 'shots_on_goal'
              AND p.line IS NOT NULL
              AND p.p_over IS NOT NULL
              AND g.game_date >= %s::date
              AND g.game_date <= %s::date
        ),
        pred_ranked AS (
            SELECT
                pb.*,
                ROW_NUMBER() OVER (
                    PARTITION BY pb.player_id, pb.game_id
                    ORDER BY ABS(pb.p_over - 0.5) ASC, pb.line_value ASC
                ) AS line_rank
            FROM pred_base pb
        ),
        obs AS (
            SELECT
                pr.player_id,
                pr.game_id,
                g.game_date,
                COALESCE(pl.full_name, pr.player_id::text) AS player_name,
                COALESCE(ts.team, tp.team) AS team_abbr,
                pr.line_value,
                pr.p_over,
                s.shots_on_goal::float8 AS actual_value,
                CASE
                    WHEN s.shots_on_goal >= pr.line_value THEN 'win'
                    ELSE 'loss'
                END AS outcome
            FROM pred_ranked pr
            JOIN nhl.games g
              ON g.game_id = pr.game_id
            JOIN nhl.skater_game_logs_raw s
              ON s.player_id = pr.player_id
             AND s.game_id = pr.game_id
            LEFT JOIN nhl.players pl
              ON pl.player_id = pr.player_id
            LEFT JOIN nhl.teams ts
              ON ts.team_id = s.team_id
            LEFT JOIN nhl.teams tp
              ON tp.team_id = pl.current_team_id
            WHERE pr.line_rank = 1
              AND s.shots_on_goal IS NOT NULL
        ),
        ordered AS (
            SELECT
                o.*,
                ROW_NUMBER() OVER (
                    PARTITION BY o.player_id
                    ORDER BY o.game_date DESC, o.game_id DESC
                ) AS rn,
                FIRST_VALUE(o.outcome) OVER (
                    PARTITION BY o.player_id
                    ORDER BY o.game_date DESC, o.game_id DESC
                ) AS first_outcome
            FROM obs o
        ),
        recent AS (
            SELECT *
            FROM ordered
            WHERE rn <= %s
        ),
        streak_marks AS (
            SELECT
                r.*,
                SUM(CASE WHEN r.outcome <> r.first_outcome THEN 1 ELSE 0 END) OVER (
                    PARTITION BY r.player_id
                    ORDER BY r.rn
                    ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
                ) AS break_group
            FROM recent r
        ),
        agg AS (
            SELECT
                sm.player_id,
                MAX(sm.player_name) AS player_name,
                MAX(CASE WHEN sm.rn = 1 THEN sm.team_abbr END) AS team_abbr,
                MAX(CASE WHEN sm.rn = 1 THEN sm.line_value END) AS line_value,
                MAX(CASE WHEN sm.rn = 1 THEN sm.actual_value END) AS last_actual_value,
                MAX(CASE WHEN sm.rn = 1 THEN sm.p_over END) AS latest_p_over,
                MAX(CASE WHEN sm.rn = 1 THEN sm.game_date END) AS last_game_date,
                MAX(sm.first_outcome) AS streak_type,
                SUM(CASE WHEN sm.break_group = 0 THEN 1 ELSE 0 END) AS streak,
                COUNT(*) AS window_games,
                SUM(CASE WHEN sm.outcome = 'win' THEN 1 ELSE 0 END) AS window_wins,
                SUM(CASE WHEN sm.outcome = 'loss' THEN 1 ELSE 0 END) AS window_losses
            FROM streak_marks sm
            GROUP BY sm.player_id
        ),
        ranked_out AS (
            SELECT
                a.*,
                ROW_NUMBER() OVER (
                    PARTITION BY a.streak_type
                    ORDER BY
                        a.streak DESC,
                        CASE
                            WHEN a.streak_type = 'win' THEN a.window_wins
                            ELSE a.window_losses
                        END DESC,
                        a.player_name ASC
                ) AS bucket_rank
            FROM agg a
            WHERE a.streak_type IN ('win', 'loss')
              AND a.streak >= %s
        )
        SELECT
            player_id,
            player_name,
            team_abbr,
            line_value,
            last_actual_value,
            latest_p_over,
            last_game_date,
            streak_type,
            streak,
            window_games,
            window_wins,
            window_losses,
            bucket_rank
        FROM ranked_out
        WHERE bucket_rank <= %s
        ORDER BY streak_type ASC, bucket_rank ASC;
    """
    try:
        rows = pg_fetchall(
            sql,
            (from_date, target_date, window_games, min_streak, top_n),
        )
    except Exception as e:
        return {"ok": False, "error": f"{type(e).__name__}: {e}"}

    hot = []
    cold = []
    for row in rows:
        if row.get("streak_type") == "win":
            hot.append(row)
        elif row.get("streak_type") == "loss":
            cold.append(row)

    return {
        "ok": True,
        "date": str(target_date),
        "from_date": str(from_date),
        "window_games": int(window_games),
        "min_streak": int(min_streak),
        "top_n": int(top_n),
        "hot": hot,
        "cold": cold,
    }


def fetch_players_directory(limit: int, offset: int, include_inactive: bool = False):
    ensure_user_props_table()
    sql = """
    WITH latest_team AS (
      SELECT DISTINCT ON (rs.player_id)
        rs.player_id,
        rs.team_id
      FROM nhl.roster_status rs
      ORDER BY rs.player_id, rs.asof_ts DESC
    ),
    last_prop AS (
      SELECT
        pp.player_id,
        MAX(pp.game_date)::date AS last_prop_date
      FROM nhl.user_props pp
      GROUP BY pp.player_id
    )
    SELECT
      p.player_id,
      p.full_name AS player_name,
      COALESCE(t.team, 'Unknown') AS team_abbr,
      COALESCE(t.team, 'Unknown') AS team,
      p.position,
      p.status,
      lp.last_prop_date
    FROM nhl.players p
    LEFT JOIN latest_team lt
      ON lt.player_id = p.player_id
    LEFT JOIN nhl.teams t
      ON t.team_id = COALESCE(p.current_team_id, lt.team_id)
    LEFT JOIN last_prop lp
      ON lp.player_id = p.player_id
    WHERE (%s::boolean OR COALESCE(LOWER(p.status), 'active') = 'active')
    ORDER BY
      COALESCE(t.team, 'Unknown') ASC,
      p.full_name ASC NULLS LAST,
      p.player_id ASC
    LIMIT %s OFFSET %s
    """
    try:
        return pg_fetchall(sql, (include_inactive, limit, offset))
    except Exception as e:
        return {"ok": False, "error": f"{type(e).__name__}: {e}"}


def _isoish(value: Any) -> Optional[str]:
    if value is None:
        return None
    if hasattr(value, "isoformat"):
        try:
            return value.isoformat()
        except Exception:
            return str(value)
    return str(value)


def fetch_player_profile(player_id: int) -> Dict[str, Any]:
    info_sql = """
        WITH latest_team AS (
          SELECT DISTINCT ON (rs.player_id)
            rs.player_id,
            rs.team_id
          FROM nhl.roster_status rs
          WHERE rs.player_id = %s
          ORDER BY rs.player_id, rs.asof_ts DESC
        )
        SELECT
          p.player_id,
          p.full_name AS player_name,
          COALESCE(t.team, 'Unknown') AS team,
          COALESCE(p.current_team_id, lt.team_id) AS team_id
        FROM nhl.players p
        LEFT JOIN latest_team lt
          ON lt.player_id = p.player_id
        LEFT JOIN nhl.teams t
          ON t.team_id = COALESCE(p.current_team_id, lt.team_id)
        WHERE p.player_id = %s
        LIMIT 1
    """

    # NHL Backlog P2.72: current model version only, the latest pregame run, the site's lines
    # (frontend SITE_LINES), graded on the side the model favors. A player who did not play (or a
    # goalie who did not start, the Saves grading rule) is void; a game with no logs yet is pending.
    # Played games show Points only when the logs hold points (NULL in 2025-26 and 2026-27 regular season).
    recent_props_sql = f"""
        WITH current_version AS (
          SELECT v.prop, latest.model_version
          FROM (VALUES ('shots_on_goal'), ('player_points'), ('goalie_saves')) AS v(prop)
          CROSS JOIN LATERAL (
            SELECT x.model_version
            FROM nhl.predictions x
            WHERE x.prop = v.prop
            ORDER BY x.created_at DESC
            LIMIT 1
          ) latest
        ),
        pred AS (
          SELECT DISTINCT ON (p.game_id, p.prop, ({_LINE_SQL}))
            p.player_id,
            p.game_id,
            g.game_date,
            p.prop AS prop_type,
            ({_LINE_SQL})::float8 AS prop_value,
            p.p_over::float8 AS p_over
          FROM nhl.predictions p
          JOIN current_version cv
            ON cv.prop = p.prop
           AND cv.model_version = p.model_version
          JOIN nhl.games g
            ON g.game_id = p.game_id
          JOIN nhl.players pl
            ON pl.player_id = p.player_id
          WHERE p.player_id = %s
            AND p.line IS NOT NULL
            AND p.p_over IS NOT NULL
            AND (g.start_time_utc IS NULL OR p.created_at < g.start_time_utc)
            AND (p.prop <> 'shots_on_goal' OR p.line IN (1.5, 2.5))
            AND (p.prop <> 'player_points' OR (p.line = 0.5 AND pl.position IS DISTINCT FROM 'G'))
          ORDER BY p.game_id, p.prop, ({_LINE_SQL}), p.created_at DESC
        ),
        picked AS (
          SELECT DISTINCT ON (game_id, prop_type) *
          FROM pred
          ORDER BY game_id, prop_type, ABS(p_over - 0.5), prop_value
        ),
        ranked AS (
          SELECT picked.*,
            ROW_NUMBER() OVER (PARTITION BY prop_type ORDER BY game_date DESC, game_id DESC) AS rn
          FROM picked
        ),
        actual AS (
          SELECT
            r.*,
            CASE WHEN r.p_over >= 0.5 THEN 'over' ELSE 'under' END AS side,
            CASE
              WHEN r.prop_type = 'shots_on_goal' AND s.toi_minutes > 0 THEN s.shots_on_goal::float8
              WHEN r.prop_type = 'player_points' AND s.toi_minutes > 0 THEN s.points::float8
              WHEN r.prop_type = 'goalie_saves' AND k.start_flag THEN k.saves::float8
            END AS result,
            CASE
              WHEN r.prop_type = 'goalie_saves' THEN COALESCE(k.start_flag, FALSE)
              ELSE COALESCE(s.toi_minutes > 0, FALSE)
            END AS played,
            EXISTS (SELECT 1 FROM nhl.skater_game_logs_raw any_log WHERE any_log.game_id = r.game_id)
              AS game_logged,
            EXISTS (SELECT 1 FROM nhl.skater_game_logs_raw any_log
                    WHERE any_log.game_id = r.game_id AND any_log.points IS NOT NULL) AS points_logged
          FROM ranked r
          LEFT JOIN nhl.skater_game_logs_raw s
            ON s.player_id = r.player_id
           AND s.game_id = r.game_id
          LEFT JOIN nhl.goalie_game_logs_raw k
            ON k.player_id = r.player_id
           AND k.game_id = r.game_id
          WHERE r.rn <= 20
        )
        SELECT
          game_date,
          prop_type,
          result,
          CASE
            WHEN result IS NOT NULL AND result = prop_value THEN 'push'
            WHEN result IS NOT NULL AND (result > prop_value) = (side = 'over') THEN 'win'
            WHEN result IS NOT NULL THEN 'loss'
            WHEN game_logged AND NOT played THEN 'void'
          END AS outcome,
          side AS over_under,
          prop_value,
          GREATEST(p_over, 1 - p_over) AS confidence_score
        FROM actual
        WHERE prop_type <> 'player_points' OR points_logged OR NOT game_logged
        ORDER BY game_date DESC NULLS LAST, prop_type ASC
    """

    stat_derived_sql = """
        WITH actuals AS (
          SELECT
            l.game_date,
            'shots_on_goal'::text AS prop_type,
            l.shots_on_goal::float8 AS result,
            NULL::text AS outcome
          FROM nhl.skater_game_logs_raw l
          WHERE l.player_id = %s
          UNION ALL
          SELECT
            l.game_date,
            'goalie_saves'::text AS prop_type,
            l.saves::float8 AS result,
            NULL::text AS outcome
          FROM nhl.goalie_game_logs_raw l
          WHERE l.player_id = %s
            AND l.toi_minutes > 0
        )
        SELECT game_date, prop_type, result, outcome
        FROM actuals
        ORDER BY game_date DESC NULLS LAST, prop_type ASC
        LIMIT 20
    """

    # Games with a stored prediction this season, not training rows (NHL Backlog P2.72).
    training_summary_sql = """
        SELECT
          p.prop AS prop_type,
          COUNT(DISTINCT p.game_id)::int AS count
        FROM nhl.predictions p
        JOIN nhl.games g
          ON g.game_id = p.game_id
        JOIN nhl.players pl
          ON pl.player_id = p.player_id
        WHERE p.player_id = %s
          AND p.prop IN ('shots_on_goal', 'player_points', 'goalie_saves')
          AND (p.prop <> 'player_points' OR pl.position IS DISTINCT FROM 'G')
          AND g.season = (SELECT MAX(season) FROM nhl.games WHERE game_date <= CURRENT_DATE + 1)
        GROUP BY p.prop
        ORDER BY count DESC, p.prop ASC
    """

    try:
      info = pg_fetchone(info_sql, (player_id, player_id)) or {"player_id": player_id}
    except Exception:
      info = {"player_id": player_id}

    def run_or_empty(sql: str, params: tuple[Any, ...]) -> list[dict[str, Any]]:
        try:
            return pg_fetchall(sql, params)
        except Exception:
            return []

    recent_rows = run_or_empty(recent_props_sql, (player_id,))
    stat_rows = run_or_empty(stat_derived_sql, (player_id, player_id))
    training_rows = run_or_empty(training_summary_sql, (player_id,))

    recent_props: list[dict[str, Any]] = []
    for row in recent_rows:
        recent_props.append(
            {
                "game_date": _isoish(row.get("game_date")),
                "prop_type": row.get("prop_type"),
                "result": row.get("result"),
                "outcome": row.get("outcome"),
                "over_under": row.get("over_under"),
                "prop_value": row.get("prop_value"),
                "confidence_score": row.get("confidence_score"),
            }
        )

    stat_derived: list[dict[str, Any]] = []
    for row in stat_rows:
        stat_derived.append(
            {
                "game_date": _isoish(row.get("game_date")),
                "prop_type": row.get("prop_type"),
                "result": row.get("result"),
                "outcome": row.get("outcome"),
            }
        )

    streaks: list[dict[str, Any]] = []
    recent_by_prop: dict[str, list[dict[str, Any]]] = {}
    for row in recent_props:
        prop_type = str(row.get("prop_type") or "").strip()
        outcome = str(row.get("outcome") or "").strip().lower()
        if not prop_type or outcome not in {"win", "loss"}:
            continue
        recent_by_prop.setdefault(prop_type, []).append(row)

    for prop_type, rows in recent_by_prop.items():
        first = str(rows[0].get("outcome") or "").lower()
        count = 0
        for row in rows:
            if str(row.get("outcome") or "").lower() != first:
                break
            count += 1
        if count > 0:
            streaks.append(
                {
                    "prop_type": prop_type,
                    "streak_type": first,
                    "streak_count": count,
                }
            )

    streaks.sort(key=lambda row: int(row.get("streak_count") or 0), reverse=True)

    return {
        "player_info": {
            "player_id": info.get("player_id"),
            "player_name": info.get("player_name"),
            "team": info.get("team"),
            "team_id": info.get("team_id"),
        },
        "streaks": streaks,
        "recent_props": recent_props[:20],
        "stat_derived": stat_derived,
        "training_summary": training_rows,
        "season_stats": {},
        "career_stats": {},
    }
