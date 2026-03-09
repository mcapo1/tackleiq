"""
Reusable Prefect tasks -- thin wrappers around existing TackleIQ functions.

Each task is a small, retryable unit of work visible in the Prefect UI.
"""

import os
from datetime import datetime

import pandas as pd
from prefect import task, get_run_logger

from prefect_flows.config import (
    DATA_DIR, CSV_DIR, REQUEST_DELAY, FINALS_ROUND_NAMES,
)


# ---------------------------------------------------------------------------
#  Database tasks
# ---------------------------------------------------------------------------

@task(name="create-database", tags=["db"])
def create_database():
    """Ensure all database tables exist."""
    from tackleiq.db import create_db

    logger = get_run_logger()
    create_db()
    logger.info("Database tables verified")


@task(name="get-db-last-round", tags=["db"])
def get_db_last_round(season: int) -> int:
    """Return the highest round number in the DB for a season."""
    from sqlmodel import select
    from tackleiq.db import create_db, get_session
    from tackleiq.models import Game

    logger = get_run_logger()
    create_db()

    with get_session() as session:
        results = session.exec(
            select(Game.round).where(Game.season == season)
        ).all()

    if not results:
        logger.info(f"Season {season}: no data in database")
        return 0

    has_finals = any(
        str(r).strip().upper() in FINALS_ROUND_NAMES for r in results
    )

    max_round = 0
    for r in results:
        try:
            max_round = max(max_round, int(str(r).strip()))
        except ValueError:
            continue

    if has_finals:
        result = max(max_round, 99)
        logger.info(f"Season {season}: finals detected, reporting round {result}")
        return result

    logger.info(f"Season {season}: last round in DB = {max_round}")
    return max_round


@task(
    name="get-db-row-counts",
    tags=["db"],
)
def get_db_row_counts() -> dict:
    """Return current row counts for all tables."""
    from sqlmodel import select, func
    from tackleiq.db import get_session
    from tackleiq.models import Player, Game, PlayerGameStats

    with get_session() as session:
        counts = {
            "players": session.exec(select(func.count(Player.id))).one(),
            "games": session.exec(select(func.count(Game.id))).one(),
            "player_game_stats": session.exec(
                select(func.count(PlayerGameStats.id))
            ).one(),
        }

    logger = get_run_logger()
    logger.info(
        f"DB counts: {counts['players']:,} players, "
        f"{counts['games']:,} games, "
        f"{counts['player_game_stats']:,} stats"
    )
    return counts


# ---------------------------------------------------------------------------
#  Fetch tasks
# ---------------------------------------------------------------------------

@task(
    name="get-latest-round-online",
    tags=["fetch"],
    retries=2,
    retry_delay_seconds=10,
)
def get_latest_round_online(season: int) -> int:
    """Check Squiggle for the latest completed round."""
    from afldata.fitzroy_python import FitzRoyPython

    logger = get_run_logger()
    fr = FitzRoyPython(data_dir=DATA_DIR, request_delay=REQUEST_DELAY)
    latest = fr._get_latest_round(season)
    logger.info(f"Season {season}: latest completed round online = {latest}")
    return latest


@task(
    name="fetch-afl-api-round",
    tags=["fetch", "afl-api"],
    retries=2,
    retry_delay_seconds=15,
)
def fetch_afl_api_round(season: int, round_number: int) -> pd.DataFrame:
    """Fetch a single round from the official AFL API."""
    from afldata.fitzroy_python import FitzRoyPython

    logger = get_run_logger()
    fr = FitzRoyPython(data_dir=DATA_DIR, request_delay=REQUEST_DELAY)
    df = fr.fetch_afl_api_round(season, round_number)
    logger.info(
        f"AFL API: season {season} round {round_number} -> "
        f"{len(df)} rows"
    )
    return df


@task(
    name="fetch-afltables-season",
    tags=["fetch", "afltables"],
    retries=2,
    retry_delay_seconds=30,
)
def fetch_afltables_season(season: int) -> pd.DataFrame:
    """Fetch an entire season from AFLTables .rda (fallback source)."""
    from afldata.fitzroy_python import FitzRoyPython

    logger = get_run_logger()
    fr = FitzRoyPython(data_dir=DATA_DIR, request_delay=REQUEST_DELAY)
    df = fr.fetch_afltables(season=season)
    logger.info(f"AFLTables: season {season} -> {len(df)} rows")
    return df


@task(
    name="filter-afltables-rounds",
    tags=["fetch"],
)
def filter_afltables_rounds(
    df: pd.DataFrame, rounds: list[int]
) -> pd.DataFrame:
    """Filter an AFLTables DataFrame to specific rounds."""
    logger = get_run_logger()

    if df.empty:
        return df

    round_col = next((c for c in df.columns if c == "Round"), None)
    if not round_col:
        logger.warning("No Round column found in AFLTables data")
        return pd.DataFrame()

    df["_rnd_num"] = (
        df[round_col]
        .astype(str)
        .str.extract(r"(\d+)")[0]
        .pipe(pd.to_numeric, errors="coerce")
    )
    df_new = df[df["_rnd_num"].isin(rounds)].drop(columns=["_rnd_num"])
    logger.info(f"AFLTables filtered: {len(df_new)} rows for rounds {rounds}")
    return df_new


# ---------------------------------------------------------------------------
#  Ingest tasks
# ---------------------------------------------------------------------------

@task(
    name="save-csv-backup",
    tags=["ingest"],
)
def save_csv_backup(
    df: pd.DataFrame, season: int, rounds: list[int]
) -> str:
    """Save a CSV backup of fetched data before ingestion."""
    logger = get_run_logger()
    os.makedirs(CSV_DIR, exist_ok=True)
    csv_path = os.path.join(
        CSV_DIR, f"afl_{season}_update_r{rounds[0]}-{rounds[-1]}.csv"
    )
    df.to_csv(csv_path, index=False)
    logger.info(f"Saved backup: {csv_path} ({len(df):,} rows)")
    return csv_path


@task(
    name="ingest-dataframe",
    tags=["ingest", "db"],
    retries=1,
    retry_delay_seconds=5,
)
def ingest_dataframe_task(df: pd.DataFrame) -> int:
    """Ingest a DataFrame into the database. Returns row count."""
    from tackleiq.ingest import ingest_dataframe

    logger = get_run_logger()
    row_count = len(df)
    logger.info(f"Ingesting {row_count:,} rows...")
    ingest_dataframe(df)
    logger.info(f"Ingestion complete: {row_count:,} rows")
    return row_count


# ---------------------------------------------------------------------------
#  View refresh tasks
# ---------------------------------------------------------------------------

@task(
    name="fetch-footywire-fantasy",
    tags=["fetch", "footywire"],
    retries=2,
    retry_delay_seconds=15,
)
def fetch_footywire_fantasy(season: int, round_number: int | None = None) -> pd.DataFrame:
    """Fetch AFL Fantasy + SuperCoach scores from FootyWire match pages."""
    from afldata.fitzroy_python import FitzRoyPython

    logger = get_run_logger()
    fr = FitzRoyPython(data_dir=DATA_DIR, request_delay=REQUEST_DELAY)
    df = fr.fetch_footywire_fantasy(season=season, round_number=round_number)
    logger.info(
        f"FootyWire Fantasy: season {season} round {round_number} -> "
        f"{len(df)} rows"
    )
    return df


@task(
    name="update-supercoach-scores",
    tags=["db", "fantasy"],
)
def update_supercoach_scores(df_fantasy: pd.DataFrame, season: int) -> int:
    """
    Update SuperCoach scores in PlayerGameStats from FootyWire data.

    Matches players by name + team + round and updates the supercoach_points field.
    Returns number of rows updated.
    """
    from sqlmodel import select
    from tackleiq.db import get_session
    from tackleiq.models import Player, Game, PlayerGameStats

    logger = get_run_logger()

    if df_fantasy.empty or "SC" not in df_fantasy.columns:
        logger.info("No SuperCoach data to update")
        return 0

    updated = 0
    with get_session() as session:
        for _, row in df_fantasy.iterrows():
            sc_score = row.get("SC")
            if pd.isna(sc_score):
                continue

            player_name = str(row.get("Player", "")).strip()
            team = str(row.get("Team", "")).strip()
            rnd = str(row.get("Round", "")).strip()

            if not player_name or not rnd:
                continue

            # Split player name into first/last
            parts = player_name.split()
            if len(parts) < 2:
                continue
            first = parts[0]
            last = " ".join(parts[1:])

            # Find matching PlayerGameStats by name + season + round
            stmt = (
                select(PlayerGameStats)
                .join(Player, Player.id == PlayerGameStats.player_id)
                .join(Game, Game.id == PlayerGameStats.game_id)
                .where(Player.first_name == first)
                .where(Player.last_name == last)
                .where(Game.season == season)
                .where(Game.round == rnd)
            )
            results = session.exec(stmt).all()

            # Fallback: try last name only with first initial match
            if not results and len(first) >= 1:
                stmt2 = (
                    select(PlayerGameStats)
                    .join(Player, Player.id == PlayerGameStats.player_id)
                    .join(Game, Game.id == PlayerGameStats.game_id)
                    .where(Player.last_name == last)
                    .where(Game.season == season)
                    .where(Game.round == rnd)
                )
                candidates = session.exec(stmt2).all()
                results = [
                    c for c in candidates
                    if c.player and c.player.first_name
                    and c.player.first_name[0] == first[0]
                ]

            if len(results) == 1:
                results[0].supercoach_points = int(sc_score)
                updated += 1
            elif len(results) > 1:
                # Multiple matches -- try to narrow by team
                for r in results:
                    if r.playing_for == team:
                        r.supercoach_points = int(sc_score)
                        updated += 1
                        break

        session.commit()

    logger.info(f"Updated {updated:,} SuperCoach scores for season {season}")
    return updated


@task(
    name="refresh-materialized-views",
    tags=["db", "views"],
)
def refresh_materialized_views() -> dict:
    """Refresh all materialized views (player stats, team stats, differential)."""
    from sqlmodel import Session, text
    from tackleiq.db import engine
    from tackleiq.views import refresh_views

    logger = get_run_logger()
    logger.info("Refreshing materialized views...")
    refresh_views()

    # Return row counts for visibility
    with Session(engine) as session:
        counts = {}
        for table in ("mv_player_stats", "mv_team_stats", "mv_team_differential"):
            try:
                count = session.exec(text(f"SELECT COUNT(*) FROM {table}")).one()[0]
                counts[table] = count
            except Exception:
                counts[table] = 0

    logger.info(
        f"Views refreshed: "
        f"player={counts.get('mv_player_stats', 0):,}, "
        f"team={counts.get('mv_team_stats', 0):,}, "
        f"diff={counts.get('mv_team_differential', 0):,}"
    )
    return counts
