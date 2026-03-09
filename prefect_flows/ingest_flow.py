"""
Ingest flow -- saves a CSV backup and ingests new data into the database.
"""

import pandas as pd
from prefect import flow, get_run_logger

from prefect_flows.tasks import (
    save_csv_backup,
    ingest_dataframe_task,
    get_db_row_counts,
)


@flow(name="ingest-new-data", log_prints=True)
def ingest_new_data_flow(
    df: pd.DataFrame,
    season: int,
    new_rounds: list[int],
) -> dict:
    """
    Save a CSV backup and ingest new round data into the database.

    Args:
        df         : DataFrame of new round data to ingest
        season     : AFL season year
        new_rounds : list of round numbers being ingested

    Returns:
        dict with keys:
            - "rows_ingested": int
            - "csv_path": str (backup file)
            - "db_counts": dict of table row counts after ingest
    """
    logger = get_run_logger()

    if df.empty:
        logger.info("No data to ingest -- skipping")
        return {"rows_ingested": 0, "csv_path": None, "db_counts": {}}

    # Step 1: CSV backup
    csv_path = save_csv_backup(df, season, new_rounds)

    # Step 2: Ingest into database
    rows = ingest_dataframe_task(df)

    # Step 3: Verify counts
    counts = get_db_row_counts()

    logger.info(
        f"Ingestion complete: {rows:,} rows ingested for "
        f"season {season} rounds {new_rounds}"
    )

    return {
        "rows_ingested": rows,
        "csv_path": csv_path,
        "db_counts": counts,
    }
