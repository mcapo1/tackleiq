"""
Refresh flow -- rebuilds all materialized views after data ingestion.
"""

from prefect import flow, get_run_logger

from prefect_flows.tasks import refresh_materialized_views


@flow(name="refresh-views", log_prints=True)
def refresh_views_flow() -> dict:
    """
    Refresh all materialized views (player stats, team stats, differential).

    Should be run after every successful ingest to keep the analytics
    tables current.

    Returns:
        dict of table name -> row count
    """
    logger = get_run_logger()
    logger.info("Starting materialized view refresh...")
    counts = refresh_materialized_views()
    logger.info(f"All views refreshed: {counts}")
    return counts
