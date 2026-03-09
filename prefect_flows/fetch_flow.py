"""
Fetch flow -- retrieves new AFL round data from available sources.

Data source priority:
  1. Official AFL API (most reliable, same-day updates)
  2. AFLTables .rda (fallback, may lag by days/weeks)

Returns a combined DataFrame of all new rounds, or empty if up to date.
"""

import pandas as pd
from prefect import flow, get_run_logger

from prefect_flows.tasks import (
    get_latest_round_online,
    get_db_last_round,
    fetch_afl_api_round,
    fetch_afltables_season,
    filter_afltables_rounds,
)


@flow(name="fetch-new-rounds", log_prints=True)
def fetch_new_rounds_flow(season: int) -> dict:
    """
    Fetch any new rounds not yet in the database.

    Returns:
        dict with keys:
            - "df": pd.DataFrame of new data (may be empty)
            - "new_rounds": list[int] of round numbers fetched
            - "latest_online": int, latest round available online
            - "db_last_round": int, last round in database
    """
    logger = get_run_logger()

    # Step 1: What's available online vs what we have
    latest_online = get_latest_round_online(season)
    db_last = get_db_last_round(season)

    if latest_online <= db_last:
        logger.info(
            f"Season {season}: database is up to date "
            f"(online={latest_online}, db={db_last})"
        )
        return {
            "df": pd.DataFrame(),
            "new_rounds": [],
            "latest_online": latest_online,
            "db_last_round": db_last,
        }

    new_rounds = list(range(db_last + 1, latest_online + 1))
    logger.info(f"Season {season}: new rounds to fetch: {new_rounds}")

    # Step 2: Try AFL API first (per-round, most reliable)
    df = _try_afl_api(season, new_rounds)

    # Step 3: Fall back to AFLTables if AFL API returned nothing
    if df.empty:
        df = _try_afltables(season, new_rounds)

    if df.empty:
        logger.warning(
            f"Season {season}: no data from any source for rounds {new_rounds}"
        )

    return {
        "df": df,
        "new_rounds": new_rounds,
        "latest_online": latest_online,
        "db_last_round": db_last,
    }


@flow(name="fetch-afl-api", log_prints=True)
def _try_afl_api(season: int, new_rounds: list[int]) -> pd.DataFrame:
    """Try fetching each round from the official AFL API."""
    logger = get_run_logger()
    logger.info(f"Trying source 1: Official AFL API...")

    frames = []
    for rnd in new_rounds:
        try:
            df_rnd = fetch_afl_api_round(season, rnd)
            if not df_rnd.empty:
                frames.append(df_rnd)
                logger.info(
                    f"  Round {rnd}: {len(df_rnd)} rows from AFL API"
                )
            else:
                logger.info(
                    f"  Round {rnd}: no data (match may not be concluded)"
                )
        except Exception as e:
            logger.warning(f"  Round {rnd}: AFL API failed -- {e}")

    if frames:
        result = pd.concat(frames, ignore_index=True)
        logger.info(f"AFL API total: {len(result):,} rows")
        return result

    return pd.DataFrame()


@flow(name="fetch-afltables-fallback", log_prints=True)
def _try_afltables(season: int, new_rounds: list[int]) -> pd.DataFrame:
    """Fallback: fetch from AFLTables .rda and filter to needed rounds."""
    logger = get_run_logger()
    logger.info(f"AFL API unavailable. Trying source 2: AFLTables .rda...")

    try:
        df_all = fetch_afltables_season(season)
        if not df_all.empty:
            df_new = filter_afltables_rounds(df_all, new_rounds)
            if not df_new.empty:
                logger.info(f"AFLTables: {len(df_new):,} rows")
                return df_new
            else:
                logger.info("AFLTables: no data for requested rounds yet")
    except Exception as e:
        logger.warning(f"AFLTables failed: {e}")

    return pd.DataFrame()
