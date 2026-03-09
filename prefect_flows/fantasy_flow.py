"""
Fantasy flow -- fetch and update AFL Fantasy + SuperCoach scores.

Scrapes FootyWire match pages for per-player fantasy scores and
updates the database with SuperCoach points (AFL Fantasy is calculated
from existing stats in the SQL view).
"""

from typing import Optional

import pandas as pd
from prefect import flow, get_run_logger

from prefect_flows.tasks import (
    fetch_footywire_fantasy,
    update_supercoach_scores,
)


@flow(name="update-fantasy-scores", log_prints=True)
def update_fantasy_scores_flow(
    season: int,
    round_number: Optional[int] = None,
) -> dict:
    """
    Fetch fantasy scores from FootyWire and update SuperCoach points in DB.

    AFL Fantasy points are calculated from existing stats in the SQL view,
    so only SuperCoach points need to be scraped and stored.

    Args:
        season       : AFL season year
        round_number : specific round, or None for all rounds

    Returns:
        dict with "rows_fetched" and "rows_updated"
    """
    logger = get_run_logger()

    logger.info(
        f"Fetching fantasy scores: season={season}, round={round_number}"
    )

    # Step 1: Scrape FootyWire
    df = fetch_footywire_fantasy(season, round_number)

    if df.empty:
        logger.info("No fantasy data available from FootyWire")
        return {"rows_fetched": 0, "rows_updated": 0}

    logger.info(f"Fetched {len(df):,} rows with fantasy scores")

    # Step 2: Update SuperCoach scores in DB
    updated = update_supercoach_scores(df, season)

    return {"rows_fetched": len(df), "rows_updated": updated}


@flow(name="backfill-fantasy-scores", log_prints=True)
def backfill_fantasy_scores_flow(
    start_season: int = 2012,
    end_season: int = None,
) -> dict:
    """
    Backfill SuperCoach scores for multiple seasons from FootyWire.

    Args:
        start_season: First season (default: 2012)
        end_season:   Last season (default: current year)

    Returns:
        dict of season -> rows_updated
    """
    from datetime import datetime

    end_season = end_season or datetime.now().year
    logger = get_run_logger()

    logger.info(f"Backfilling fantasy scores: {start_season} to {end_season}")

    results = {}
    for season in range(start_season, end_season + 1):
        logger.info(f"\n--- Season {season} ---")
        result = update_fantasy_scores_flow(season=season)
        results[season] = result

    total = sum(r["rows_updated"] for r in results.values())
    logger.info(f"\nBackfill complete: {total:,} SuperCoach scores updated")
    return results
