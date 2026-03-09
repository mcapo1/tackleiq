"""
Materialized analytics views -- flat, denormalized tables for analysis and plotting.

Usage:
    from tackleiq.views import player_stats_view, team_stats_view, refresh_views

    # Player-level stats (one row per player per game)
    df = player_stats_view()
    df = player_stats_view(season=2024, team="Collingwood")
    df = player_stats_view(player="Nick Daicos")

    # Team-level stats (one row per team per game, aggregated from players)
    df = team_stats_view()
    df = team_stats_view(season=2024)
    df = team_stats_view(season=2024, team="Collingwood")

    # Refresh all materialized tables (run after each ingest)
    refresh_views()
"""

from sqlmodel import Session, text

import pandas as pd

from tackleiq.db import engine, create_db, is_postgres


# ---------------------------------------------------------------------------
#  SQL view: joins Player + Game + PlayerGameStats into one flat row
# ---------------------------------------------------------------------------

PLAYER_STATS_VIEW_SQL = """
SELECT
    -- player identity
    p.id                        AS player_id,
    p.first_name,
    p.last_name,
    p.first_name || ' ' || p.last_name AS player_name,
    p.dob,

    -- match context
    g.id                        AS game_id,
    g.season,
    g.round,
    g.match_date,
    g.venue,
    g.attendance,
    g.home_team,
    g.away_team,
    g.home_score,
    g.away_score,

    -- player context
    s.playing_for               AS team,
    s.jumper_number,
    s.home_away,
    s.age,
    s.career_games,

    -- derived: opponent, margin, result
    CASE WHEN s.playing_for = g.home_team
         THEN g.away_team ELSE g.home_team
    END                         AS opponent,
    CASE WHEN s.playing_for = g.home_team
         THEN g.home_score ELSE g.away_score
    END                         AS team_score,
    CASE WHEN s.playing_for = g.home_team
         THEN g.away_score ELSE g.home_score
    END                         AS opponent_score,
    CASE WHEN s.playing_for = g.home_team
         THEN g.home_score - g.away_score
         ELSE g.away_score - g.home_score
    END                         AS margin,
    CASE
        WHEN s.playing_for = g.home_team AND g.home_score > g.away_score THEN 'W'
        WHEN s.playing_for = g.away_team AND g.away_score > g.home_score THEN 'W'
        WHEN g.home_score = g.away_score THEN 'D'
        ELSE 'L'
    END                         AS result,

    -- core stats
    s.kicks,
    s.marks,
    s.handballs,
    s.disposals,
    s.goals,
    s.behinds,
    s.hit_outs,
    s.tackles,
    s.rebounds,
    s.inside_fifties,
    s.clearances,
    s.clangers,
    s.frees_for,
    s.frees_against,
    s.brownlow_votes,

    -- advanced stats
    s.contested_possessions,
    s.uncontested_possessions,
    s.contested_marks,
    s.marks_inside_fifty,
    s.one_percenters,
    s.bounces,
    s.goal_assists,
    s.time_on_ground,

    -- scoring
    s.goals * 6 + s.behinds     AS score_contribution,

    -- AFL Fantasy points (official formula)
    COALESCE(s.kicks, 0) * 3
    + COALESCE(s.handballs, 0) * 2
    + COALESCE(s.marks, 0) * 3
    + COALESCE(s.tackles, 0) * 4
    + COALESCE(s.frees_for, 0) * 1
    + COALESCE(s.frees_against, 0) * -3
    + COALESCE(s.hit_outs, 0) * 1
    + COALESCE(s.goals, 0) * 6
    + COALESCE(s.behinds, 0) * 1
                                AS fantasy_points,

    -- SuperCoach points (scraped from FootyWire, stored on PlayerGameStats)
    s.supercoach_points

FROM playergamestats s
JOIN player p ON p.id = s.player_id
JOIN game   g ON g.id = s.game_id
"""


# ---------------------------------------------------------------------------
#  SQL view: team-level aggregated stats per game (summed from player stats)
# ---------------------------------------------------------------------------

TEAM_STATS_VIEW_SQL = """
SELECT
    -- match context
    g.id                        AS game_id,
    g.season,
    g.round,
    g.match_date,
    g.venue,
    g.attendance,
    g.home_team,
    g.away_team,
    g.home_score,
    g.away_score,

    -- team identity
    s.playing_for               AS team,
    CASE WHEN s.playing_for = g.home_team
         THEN 'Home' ELSE 'Away'
    END                         AS home_away,
    CASE WHEN s.playing_for = g.home_team
         THEN g.away_team ELSE g.home_team
    END                         AS opponent,

    -- scores & result
    CASE WHEN s.playing_for = g.home_team
         THEN g.home_score ELSE g.away_score
    END                         AS team_score,
    CASE WHEN s.playing_for = g.home_team
         THEN g.away_score ELSE g.home_score
    END                         AS opponent_score,
    CASE WHEN s.playing_for = g.home_team
         THEN g.home_score - g.away_score
         ELSE g.away_score - g.home_score
    END                         AS margin,
    CASE
        WHEN s.playing_for = g.home_team AND g.home_score > g.away_score THEN 'W'
        WHEN s.playing_for = g.away_team AND g.away_score > g.home_score THEN 'W'
        WHEN g.home_score = g.away_score THEN 'D'
        ELSE 'L'
    END                         AS result,

    -- player count
    COUNT(*)                    AS players_used,

    -- aggregated core stats
    SUM(s.kicks)                AS kicks,
    SUM(s.marks)                AS marks,
    SUM(s.handballs)            AS handballs,
    SUM(s.disposals)            AS disposals,
    SUM(s.goals)                AS goals,
    SUM(s.behinds)              AS behinds,
    SUM(s.hit_outs)             AS hit_outs,
    SUM(s.tackles)              AS tackles,
    SUM(s.rebounds)             AS rebounds,
    SUM(s.inside_fifties)       AS inside_fifties,
    SUM(s.clearances)           AS clearances,
    SUM(s.clangers)             AS clangers,
    SUM(s.frees_for)            AS frees_for,
    SUM(s.frees_against)        AS frees_against,

    -- aggregated advanced stats
    SUM(s.contested_possessions)   AS contested_possessions,
    SUM(s.uncontested_possessions) AS uncontested_possessions,
    SUM(s.contested_marks)         AS contested_marks,
    SUM(s.marks_inside_fifty)      AS marks_inside_fifty,
    SUM(s.one_percenters)          AS one_percenters,
    SUM(s.bounces)                 AS bounces,
    SUM(s.goal_assists)            AS goal_assists,

    -- derived totals
    SUM(s.goals) * 6 + SUM(s.behinds) AS score_from_stats,
    ROUND(CAST(SUM(s.kicks) AS NUMERIC) / NULLIF(SUM(s.disposals), 0) * 100, 1)
                                AS kick_percentage,
    ROUND(CAST(SUM(s.contested_possessions) AS NUMERIC) /
          NULLIF(SUM(s.contested_possessions) + SUM(s.uncontested_possessions), 0) * 100, 1)
                                AS contested_percentage,

    -- fantasy totals
    SUM(
        COALESCE(s.kicks, 0) * 3
        + COALESCE(s.handballs, 0) * 2
        + COALESCE(s.marks, 0) * 3
        + COALESCE(s.tackles, 0) * 4
        + COALESCE(s.frees_for, 0) * 1
        + COALESCE(s.frees_against, 0) * -3
        + COALESCE(s.hit_outs, 0) * 1
        + COALESCE(s.goals, 0) * 6
        + COALESCE(s.behinds, 0) * 1
    )                           AS fantasy_points,
    SUM(s.supercoach_points)    AS supercoach_points

FROM playergamestats s
JOIN game g ON g.id = s.game_id
GROUP BY g.id, s.playing_for
"""


# ---------------------------------------------------------------------------
#  SQL view: team differential -- +/- and % diff for every stat per game
#  Self-joins mv_team_stats: t = team row, o = opponent row for same game
# ---------------------------------------------------------------------------

TEAM_DIFFERENTIAL_VIEW_SQL = """
SELECT
    -- match context
    t.game_id,
    t.season,
    t.round,
    t.match_date,
    t.venue,
    t.attendance,
    t.team,
    t.opponent,
    t.home_away,
    t.result,

    -- scores
    t.team_score,
    t.opponent_score,
    t.margin,

    -- team totals (for reference)
    t.kicks              AS kicks,
    t.marks              AS marks,
    t.handballs          AS handballs,
    t.disposals          AS disposals,
    t.goals              AS goals,
    t.behinds            AS behinds,
    t.hit_outs           AS hit_outs,
    t.tackles            AS tackles,
    t.rebounds           AS rebounds,
    t.inside_fifties     AS inside_fifties,
    t.clearances         AS clearances,
    t.clangers           AS clangers,
    t.frees_for          AS frees_for,
    t.frees_against      AS frees_against,
    t.contested_possessions   AS contested_possessions,
    t.uncontested_possessions AS uncontested_possessions,
    t.contested_marks    AS contested_marks,
    t.marks_inside_fifty AS marks_inside_fifty,
    t.one_percenters     AS one_percenters,
    t.bounces            AS bounces,
    t.goal_assists       AS goal_assists,

    -- opponent totals (for reference)
    o.kicks              AS opp_kicks,
    o.marks              AS opp_marks,
    o.handballs          AS opp_handballs,
    o.disposals          AS opp_disposals,
    o.goals              AS opp_goals,
    o.behinds            AS opp_behinds,
    o.hit_outs           AS opp_hit_outs,
    o.tackles            AS opp_tackles,
    o.rebounds           AS opp_rebounds,
    o.inside_fifties     AS opp_inside_fifties,
    o.clearances         AS opp_clearances,
    o.clangers           AS opp_clangers,
    o.frees_for          AS opp_frees_for,
    o.frees_against      AS opp_frees_against,
    o.contested_possessions   AS opp_contested_possessions,
    o.uncontested_possessions AS opp_uncontested_possessions,
    o.contested_marks    AS opp_contested_marks,
    o.marks_inside_fifty AS opp_marks_inside_fifty,
    o.one_percenters     AS opp_one_percenters,
    o.bounces            AS opp_bounces,
    o.goal_assists       AS opp_goal_assists,

    -- plus/minus (absolute difference: positive = team ahead)
    t.kicks - o.kicks                       AS pm_kicks,
    t.marks - o.marks                       AS pm_marks,
    t.handballs - o.handballs               AS pm_handballs,
    t.disposals - o.disposals               AS pm_disposals,
    t.goals - o.goals                       AS pm_goals,
    t.behinds - o.behinds                   AS pm_behinds,
    t.hit_outs - o.hit_outs                 AS pm_hit_outs,
    t.tackles - o.tackles                   AS pm_tackles,
    t.rebounds - o.rebounds                  AS pm_rebounds,
    t.inside_fifties - o.inside_fifties     AS pm_inside_fifties,
    t.clearances - o.clearances             AS pm_clearances,
    t.clangers - o.clangers                 AS pm_clangers,
    t.frees_for - o.frees_for              AS pm_frees_for,
    t.frees_against - o.frees_against      AS pm_frees_against,
    t.contested_possessions - o.contested_possessions     AS pm_contested_possessions,
    t.uncontested_possessions - o.uncontested_possessions AS pm_uncontested_possessions,
    t.contested_marks - o.contested_marks                 AS pm_contested_marks,
    t.marks_inside_fifty - o.marks_inside_fifty           AS pm_marks_inside_fifty,
    t.one_percenters - o.one_percenters                   AS pm_one_percenters,
    t.bounces - o.bounces                                 AS pm_bounces,
    t.goal_assists - o.goal_assists                       AS pm_goal_assists,

    -- percentage difference: (team - opp) / avg(team, opp) * 100
    -- positive = team % advantage, null-safe
    ROUND(CAST(t.kicks - o.kicks AS NUMERIC) / NULLIF((t.kicks + o.kicks), 0) * 200, 1)
        AS pct_kicks,
    ROUND(CAST(t.marks - o.marks AS NUMERIC) / NULLIF((t.marks + o.marks), 0) * 200, 1)
        AS pct_marks,
    ROUND(CAST(t.handballs - o.handballs AS NUMERIC) / NULLIF((t.handballs + o.handballs), 0) * 200, 1)
        AS pct_handballs,
    ROUND(CAST(t.disposals - o.disposals AS NUMERIC) / NULLIF((t.disposals + o.disposals), 0) * 200, 1)
        AS pct_disposals,
    ROUND(CAST(t.goals - o.goals AS NUMERIC) / NULLIF((t.goals + o.goals), 0) * 200, 1)
        AS pct_goals,
    ROUND(CAST(t.behinds - o.behinds AS NUMERIC) / NULLIF((t.behinds + o.behinds), 0) * 200, 1)
        AS pct_behinds,
    ROUND(CAST(t.hit_outs - o.hit_outs AS NUMERIC) / NULLIF((t.hit_outs + o.hit_outs), 0) * 200, 1)
        AS pct_hit_outs,
    ROUND(CAST(t.tackles - o.tackles AS NUMERIC) / NULLIF((t.tackles + o.tackles), 0) * 200, 1)
        AS pct_tackles,
    ROUND(CAST(t.rebounds - o.rebounds AS NUMERIC) / NULLIF((t.rebounds + o.rebounds), 0) * 200, 1)
        AS pct_rebounds,
    ROUND(CAST(t.inside_fifties - o.inside_fifties AS NUMERIC) / NULLIF((t.inside_fifties + o.inside_fifties), 0) * 200, 1)
        AS pct_inside_fifties,
    ROUND(CAST(t.clearances - o.clearances AS NUMERIC) / NULLIF((t.clearances + o.clearances), 0) * 200, 1)
        AS pct_clearances,
    ROUND(CAST(t.clangers - o.clangers AS NUMERIC) / NULLIF((t.clangers + o.clangers), 0) * 200, 1)
        AS pct_clangers,
    ROUND(CAST(t.frees_for - o.frees_for AS NUMERIC) / NULLIF((t.frees_for + o.frees_for), 0) * 200, 1)
        AS pct_frees_for,
    ROUND(CAST(t.frees_against - o.frees_against AS NUMERIC) / NULLIF((t.frees_against + o.frees_against), 0) * 200, 1)
        AS pct_frees_against,
    ROUND(CAST(t.contested_possessions - o.contested_possessions AS NUMERIC) / NULLIF((t.contested_possessions + o.contested_possessions), 0) * 200, 1)
        AS pct_contested_possessions,
    ROUND(CAST(t.uncontested_possessions - o.uncontested_possessions AS NUMERIC) / NULLIF((t.uncontested_possessions + o.uncontested_possessions), 0) * 200, 1)
        AS pct_uncontested_possessions,
    ROUND(CAST(t.contested_marks - o.contested_marks AS NUMERIC) / NULLIF((t.contested_marks + o.contested_marks), 0) * 200, 1)
        AS pct_contested_marks,
    ROUND(CAST(t.marks_inside_fifty - o.marks_inside_fifty AS NUMERIC) / NULLIF((t.marks_inside_fifty + o.marks_inside_fifty), 0) * 200, 1)
        AS pct_marks_inside_fifty,
    ROUND(CAST(t.one_percenters - o.one_percenters AS NUMERIC) / NULLIF((t.one_percenters + o.one_percenters), 0) * 200, 1)
        AS pct_one_percenters,
    ROUND(CAST(t.bounces - o.bounces AS NUMERIC) / NULLIF((t.bounces + o.bounces), 0) * 200, 1)
        AS pct_bounces,
    ROUND(CAST(t.goal_assists - o.goal_assists AS NUMERIC) / NULLIF((t.goal_assists + o.goal_assists), 0) * 200, 1)
        AS pct_goal_assists,

    -- fantasy +/-
    t.fantasy_points             AS fantasy_points,
    o.fantasy_points             AS opp_fantasy_points,
    t.fantasy_points - o.fantasy_points AS pm_fantasy_points,
    ROUND(CAST(t.fantasy_points - o.fantasy_points AS NUMERIC) / NULLIF((t.fantasy_points + o.fantasy_points), 0) * 200, 1)
        AS pct_fantasy_points,
    t.supercoach_points          AS supercoach_points,
    o.supercoach_points          AS opp_supercoach_points,
    t.supercoach_points - o.supercoach_points AS pm_supercoach_points,
    ROUND(CAST(t.supercoach_points - o.supercoach_points AS NUMERIC) / NULLIF((t.supercoach_points + o.supercoach_points), 0) * 200, 1)
        AS pct_supercoach_points

FROM mv_team_stats t
JOIN mv_team_stats o ON o.game_id = t.game_id AND o.team = t.opponent
"""


def _create_views_sqlite(session):
    """Create SQL views and materialized tables in SQLite."""
    # --- Player stats ---
    session.exec(text("DROP VIEW IF EXISTS v_player_stats"))
    session.exec(text(f"CREATE VIEW v_player_stats AS {PLAYER_STATS_VIEW_SQL}"))

    session.exec(text("DROP TABLE IF EXISTS mv_player_stats"))
    session.exec(text(
        f"CREATE TABLE mv_player_stats AS {PLAYER_STATS_VIEW_SQL}"
    ))

    session.exec(text("CREATE INDEX IF NOT EXISTS idx_mv_season ON mv_player_stats(season)"))
    session.exec(text("CREATE INDEX IF NOT EXISTS idx_mv_player ON mv_player_stats(player_id)"))
    session.exec(text("CREATE INDEX IF NOT EXISTS idx_mv_team ON mv_player_stats(team)"))
    session.exec(text("CREATE INDEX IF NOT EXISTS idx_mv_player_name ON mv_player_stats(player_name)"))

    p_count = session.exec(text("SELECT COUNT(*) FROM mv_player_stats")).one()[0]
    print(f"  mv_player_stats: {p_count:,} rows")

    # --- Team stats ---
    session.exec(text("DROP VIEW IF EXISTS v_team_stats"))
    session.exec(text(f"CREATE VIEW v_team_stats AS {TEAM_STATS_VIEW_SQL}"))

    session.exec(text("DROP TABLE IF EXISTS mv_team_stats"))
    session.exec(text(
        f"CREATE TABLE mv_team_stats AS {TEAM_STATS_VIEW_SQL}"
    ))

    session.exec(text("CREATE INDEX IF NOT EXISTS idx_mvt_season ON mv_team_stats(season)"))
    session.exec(text("CREATE INDEX IF NOT EXISTS idx_mvt_team ON mv_team_stats(team)"))
    session.exec(text("CREATE INDEX IF NOT EXISTS idx_mvt_game ON mv_team_stats(game_id)"))
    session.exec(text("CREATE INDEX IF NOT EXISTS idx_mvt_round ON mv_team_stats(season, round)"))
    session.exec(text("CREATE INDEX IF NOT EXISTS idx_mvt_opponent ON mv_team_stats(opponent)"))

    t_count = session.exec(text("SELECT COUNT(*) FROM mv_team_stats")).one()[0]
    print(f"  mv_team_stats:   {t_count:,} rows")

    # --- Team differential (plus/minus) ---
    session.exec(text("DROP VIEW IF EXISTS v_team_differential"))
    session.exec(text(f"CREATE VIEW v_team_differential AS {TEAM_DIFFERENTIAL_VIEW_SQL}"))

    session.exec(text("DROP TABLE IF EXISTS mv_team_differential"))
    session.exec(text(
        f"CREATE TABLE mv_team_differential AS {TEAM_DIFFERENTIAL_VIEW_SQL}"
    ))

    session.exec(text("CREATE INDEX IF NOT EXISTS idx_mvd_season ON mv_team_differential(season)"))
    session.exec(text("CREATE INDEX IF NOT EXISTS idx_mvd_team ON mv_team_differential(team)"))
    session.exec(text("CREATE INDEX IF NOT EXISTS idx_mvd_game ON mv_team_differential(game_id)"))
    session.exec(text("CREATE INDEX IF NOT EXISTS idx_mvd_round ON mv_team_differential(season, round)"))
    session.exec(text("CREATE INDEX IF NOT EXISTS idx_mvd_opponent ON mv_team_differential(opponent)"))
    session.exec(text("CREATE INDEX IF NOT EXISTS idx_mvd_result ON mv_team_differential(result)"))

    d_count = session.exec(text("SELECT COUNT(*) FROM mv_team_differential")).one()[0]
    print(f"  mv_team_differential: {d_count:,} rows")

    session.commit()


def _create_views_postgres(session):
    """Create proper PostgreSQL MATERIALIZED VIEWs with indexes."""
    # --- Player stats ---
    session.exec(text("DROP MATERIALIZED VIEW IF EXISTS mv_team_differential CASCADE"))
    session.exec(text("DROP MATERIALIZED VIEW IF EXISTS mv_team_stats CASCADE"))
    session.exec(text("DROP MATERIALIZED VIEW IF EXISTS mv_player_stats CASCADE"))

    session.exec(text(
        f"CREATE MATERIALIZED VIEW mv_player_stats AS {PLAYER_STATS_VIEW_SQL}"
    ))

    # Unique index enables REFRESH MATERIALIZED VIEW CONCURRENTLY
    session.exec(text(
        "CREATE UNIQUE INDEX idx_mv_pk ON mv_player_stats(player_id, game_id)"
    ))
    session.exec(text("CREATE INDEX idx_mv_season ON mv_player_stats(season)"))
    session.exec(text("CREATE INDEX idx_mv_player ON mv_player_stats(player_id)"))
    session.exec(text("CREATE INDEX idx_mv_team ON mv_player_stats(team)"))
    session.exec(text("CREATE INDEX idx_mv_player_name ON mv_player_stats(player_name)"))
    session.exec(text("CREATE INDEX idx_mv_round ON mv_player_stats(season, round)"))
    session.exec(text("CREATE INDEX idx_mv_opponent ON mv_player_stats(opponent)"))

    p_count = session.exec(text("SELECT COUNT(*) FROM mv_player_stats")).one()[0]
    print(f"  mv_player_stats: {p_count:,} rows")

    # --- Team stats ---
    session.exec(text(
        f"CREATE MATERIALIZED VIEW mv_team_stats AS {TEAM_STATS_VIEW_SQL}"
    ))

    session.exec(text(
        "CREATE UNIQUE INDEX idx_mvt_pk ON mv_team_stats(game_id, team)"
    ))
    session.exec(text("CREATE INDEX idx_mvt_season ON mv_team_stats(season)"))
    session.exec(text("CREATE INDEX idx_mvt_team ON mv_team_stats(team)"))
    session.exec(text("CREATE INDEX idx_mvt_game ON mv_team_stats(game_id)"))
    session.exec(text("CREATE INDEX idx_mvt_round ON mv_team_stats(season, round)"))
    session.exec(text("CREATE INDEX idx_mvt_opponent ON mv_team_stats(opponent)"))

    t_count = session.exec(text("SELECT COUNT(*) FROM mv_team_stats")).one()[0]
    print(f"  mv_team_stats:   {t_count:,} rows")

    # --- Team differential (self-joins mv_team_stats materialized view) ---
    session.exec(text(
        f"CREATE MATERIALIZED VIEW mv_team_differential AS {TEAM_DIFFERENTIAL_VIEW_SQL}"
    ))

    session.exec(text(
        "CREATE UNIQUE INDEX idx_mvd_pk ON mv_team_differential(game_id, team)"
    ))
    session.exec(text("CREATE INDEX idx_mvd_season ON mv_team_differential(season)"))
    session.exec(text("CREATE INDEX idx_mvd_team ON mv_team_differential(team)"))
    session.exec(text("CREATE INDEX idx_mvd_game ON mv_team_differential(game_id)"))
    session.exec(text("CREATE INDEX idx_mvd_round ON mv_team_differential(season, round)"))
    session.exec(text("CREATE INDEX idx_mvd_opponent ON mv_team_differential(opponent)"))
    session.exec(text("CREATE INDEX idx_mvd_result ON mv_team_differential(result)"))

    d_count = session.exec(text("SELECT COUNT(*) FROM mv_team_differential")).one()[0]
    print(f"  mv_team_differential: {d_count:,} rows")

    session.commit()


def _refresh_views_postgres(session):
    """Refresh PostgreSQL materialized views (fast -- no drop/recreate)."""
    # Order matters: team_stats must refresh before differential (which depends on it)
    session.exec(text("REFRESH MATERIALIZED VIEW CONCURRENTLY mv_player_stats"))
    p_count = session.exec(text("SELECT COUNT(*) FROM mv_player_stats")).one()[0]
    print(f"  mv_player_stats: {p_count:,} rows")

    session.exec(text("REFRESH MATERIALIZED VIEW CONCURRENTLY mv_team_stats"))
    t_count = session.exec(text("SELECT COUNT(*) FROM mv_team_stats")).one()[0]
    print(f"  mv_team_stats:   {t_count:,} rows")

    session.exec(text("REFRESH MATERIALIZED VIEW CONCURRENTLY mv_team_differential"))
    d_count = session.exec(text("SELECT COUNT(*) FROM mv_team_differential")).one()[0]
    print(f"  mv_team_differential: {d_count:,} rows")

    session.commit()


def _mv_exists(session, mv_name: str) -> bool:
    """Check if a PostgreSQL materialized view exists."""
    result = session.exec(text(
        "SELECT EXISTS ("
        "  SELECT 1 FROM pg_matviews WHERE matviewname = :name"
        ")"
    ), params={"name": mv_name}).one()[0]
    return bool(result)


def create_views():
    """Create SQL views and materialized tables (SQLite or PostgreSQL)."""
    create_db()
    with Session(engine) as session:
        if is_postgres():
            _create_views_postgres(session)
        else:
            _create_views_sqlite(session)


def refresh_views():
    """
    Refresh all materialized views after data changes.

    On PostgreSQL: uses REFRESH MATERIALIZED VIEW CONCURRENTLY (fast, no downtime).
    On SQLite: drops and recreates the tables (no native MV support).
    """
    if is_postgres():
        with Session(engine) as session:
            # Check if MVs exist; if not, create them first
            if not _mv_exists(session, "mv_player_stats"):
                print("  Materialized views don't exist yet, creating...")
                _create_views_postgres(session)
            else:
                _refresh_views_postgres(session)
    else:
        create_views()


def player_stats_view(
    season: int = None,
    team: str = None,
    player: str = None,
    round: str = None,
) -> pd.DataFrame:
    """
    Return the materialized player stats as a pandas DataFrame.

    Args:
        season : filter by season (e.g. 2024)
        team   : filter by team name (e.g. "Collingwood")
        player : filter by player name, partial match (e.g. "Daicos")
        round  : filter by round (e.g. "1" or "Grand Final")

    Returns:
        pd.DataFrame -- one row per player per game, flat and analytics-ready
    """
    query = "SELECT * FROM mv_player_stats WHERE 1=1"
    params = {}

    if season is not None:
        query += " AND season = :season"
        params["season"] = season
    if team is not None:
        query += " AND team = :team"
        params["team"] = team
    if player is not None:
        query += " AND player_name LIKE :player"
        params["player"] = f"%{player}%"
    if round is not None:
        query += " AND round = :round"
        params["round"] = str(round)

    query += " ORDER BY season, round, game_id, team, player_name"

    with engine.connect() as conn:
        df = pd.read_sql(text(query), conn, params=params)

    return df


def team_stats_view(
    season: int = None,
    team: str = None,
    round: str = None,
    opponent: str = None,
) -> pd.DataFrame:
    """
    Return team-level aggregated stats as a pandas DataFrame.

    Each row = one team in one game, with all player stats summed.

    Args:
        season   : filter by season (e.g. 2024)
        team     : filter by team name (e.g. "Collingwood")
        round    : filter by round (e.g. "1")
        opponent : filter by opponent name (e.g. "Carlton")

    Returns:
        pd.DataFrame -- one row per team per game
    """
    query = "SELECT * FROM mv_team_stats WHERE 1=1"
    params = {}

    if season is not None:
        query += " AND season = :season"
        params["season"] = season
    if team is not None:
        query += " AND team = :team"
        params["team"] = team
    if round is not None:
        query += " AND round = :round"
        params["round"] = str(round)
    if opponent is not None:
        query += " AND opponent = :opponent"
        params["opponent"] = opponent

    query += " ORDER BY season, round, game_id, team"

    with engine.connect() as conn:
        df = pd.read_sql(text(query), conn, params=params)

    return df


def team_differential_view(
    season: int = None,
    team: str = None,
    round: str = None,
    opponent: str = None,
    result: str = None,
) -> pd.DataFrame:
    """
    Return team +/- differential stats as a pandas DataFrame.

    Each row = one team in one game, with absolute (+/-) and percentage
    differences vs the opponent for every stat category.

    Args:
        season   : filter by season (e.g. 2024)
        team     : filter by team name (e.g. "Collingwood")
        round    : filter by round (e.g. "1")
        opponent : filter by opponent name (e.g. "Carlton")
        result   : filter by result ("W", "L", "D")

    Returns:
        pd.DataFrame
    """
    query = "SELECT * FROM mv_team_differential WHERE 1=1"
    params = {}

    if season is not None:
        query += " AND season = :season"
        params["season"] = season
    if team is not None:
        query += " AND team = :team"
        params["team"] = team
    if round is not None:
        query += " AND round = :round"
        params["round"] = str(round)
    if opponent is not None:
        query += " AND opponent = :opponent"
        params["opponent"] = opponent
    if result is not None:
        query += " AND result = :result"
        params["result"] = result.upper()

    query += " ORDER BY season, round, game_id, team"

    with engine.connect() as conn:
        df = pd.read_sql(text(query), conn, params=params)

    return df


if __name__ == "__main__":
    print("Creating materialized views...")
    create_views()

    print("\nSample queries:\n")

    # Top disposals 2024
    df = player_stats_view(season=2024)
    top = (
        df.groupby("player_name")
        .agg(games=("disposals", "count"), avg_disposals=("disposals", "mean"))
        .query("games >= 15")
        .sort_values("avg_disposals", ascending=False)
        .head(10)
    )
    print("Top 10 avg disposals 2024 (min 15 games):")
    print(top.to_string())

    print(f"\nTotal rows: {len(df):,}")
    print(f"Columns: {list(df.columns)}")
