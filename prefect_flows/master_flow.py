"""
Master flow -- orchestrates the full TackleIQ data pipeline.

Pipeline steps:
  1. Check for new rounds (Squiggle API)
  2. Fetch new data (AFL API -> AFLTables fallback)
  3. Backup and ingest into database
  4. Fetch SuperCoach scores from FootyWire
  5. Refresh materialized views

Usage:
    # Run directly
    python prefect_flows/master_flow.py

    # Import and call
    from prefect_flows.master_flow import afl_daily_update
    afl_daily_update(season=2025)
"""

from datetime import datetime

from prefect import flow, get_run_logger

from prefect_flows.config import ROOT  # noqa: F401 (ensures sys.path is set)
from prefect_flows.fetch_flow import fetch_new_rounds_flow
from prefect_flows.ingest_flow import ingest_new_data_flow
from prefect_flows.fantasy_flow import update_fantasy_scores_flow
from prefect_flows.refresh_flow import refresh_views_flow
from prefect_flows.tasks import create_database, get_db_row_counts


@flow(
    name="afl-daily-update",
    log_prints=True,
    description=(
        "Master pipeline: fetch new AFL round data, ingest into database, "
        "and refresh materialized views. Runs daily via cron."
    ),
)
def afl_daily_update(season: int = None):
    """
    Full TackleIQ update pipeline.

    Args:
        season: AFL season year. Defaults to current year.
    """
    season = season or datetime.now().year
    logger = get_run_logger()

    logger.info(f"{'='*60}")
    logger.info(f"  AFL Daily Update -- {datetime.now().strftime('%A %d %b %Y %H:%M')}")
    logger.info(f"  Season: {season}")
    logger.info(f"{'='*60}")

    # Step 1: Ensure database exists
    create_database()

    # Step 2: Fetch new rounds
    fetch_result = fetch_new_rounds_flow(season)

    df = fetch_result["df"]
    new_rounds = fetch_result["new_rounds"]

    if df.empty:
        logger.info("Database is up to date -- nothing to ingest.")
        counts = get_db_row_counts()
        return {
            "status": "up_to_date",
            "season": season,
            "latest_online": fetch_result["latest_online"],
            "db_last_round": fetch_result["db_last_round"],
            "db_counts": counts,
        }

    logger.info(f"Fetched {len(df):,} new rows for rounds {new_rounds}")

    # Step 3: Ingest
    ingest_result = ingest_new_data_flow(df, season, new_rounds)

    # Step 4: Fetch SuperCoach scores from FootyWire
    fantasy_result = update_fantasy_scores_flow(season=season)

    # Step 5: Refresh views
    view_counts = refresh_views_flow()

    # Summary
    logger.info(f"{'='*60}")
    logger.info(f"  Update complete!")
    logger.info(f"  Season {season}: rounds {new_rounds}")
    logger.info(f"  Rows ingested: {ingest_result['rows_ingested']:,}")
    logger.info(f"  SuperCoach scores updated: {fantasy_result['rows_updated']:,}")
    logger.info(f"  Views: {view_counts}")
    logger.info(f"{'='*60}")

    return {
        "status": "updated",
        "season": season,
        "new_rounds": new_rounds,
        "rows_ingested": ingest_result["rows_ingested"],
        "csv_backup": ingest_result["csv_path"],
        "db_counts": ingest_result["db_counts"],
        "fantasy": fantasy_result,
        "view_counts": view_counts,
    }


@flow(
    name="afl-multi-season-backfill",
    log_prints=True,
    description="Backfill multiple seasons. Useful for initial setup or recovery.",
)
def afl_multi_season_backfill(
    start_season: int = 2012,
    end_season: int = None,
):
    """
    Run the update pipeline for multiple seasons sequentially.

    Args:
        start_season: First season to backfill (default: 2012)
        end_season:   Last season (default: current year)
    """
    end_season = end_season or datetime.now().year
    logger = get_run_logger()

    logger.info(f"Backfilling seasons {start_season} to {end_season}")
    create_database()

    results = {}
    for season in range(start_season, end_season + 1):
        logger.info(f"\n--- Season {season} ---")
        result = afl_daily_update(season=season)
        results[season] = result

    logger.info(f"\nBackfill complete: {len(results)} seasons processed")
    return results


if __name__ == "__main__":
    afl_daily_update()
