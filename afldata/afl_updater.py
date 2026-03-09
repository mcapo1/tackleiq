"""
================================================================================
  AFL Weekly Updater -- keeps TackleIQ database current after every round.

  Data sources (tried in order, no dependency on pre-processed files):
    1. Fryzigg API   -- direct API, fastest updates, 81 columns (2012+)
    2. AFLTables .rda -- pre-built file, may lag behind by days/weeks
    3. AFLTables live -- scrape afltables.com directly as last resort

  Usage:
    python afldata/afl_updater.py                  # run once, current season
    python afldata/afl_updater.py --season 2025    # specific season
    python afldata/afl_updater.py --schedule       # auto-run every Tuesday 9am
================================================================================
"""

import os
import sys
import time
import logging
from datetime import datetime

# Ensure project root is on the path
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
os.chdir(ROOT)

import pandas as pd
from sqlmodel import select

from afldata.fitzroy_python import FitzRoyPython
from tackleiq.db import create_db, get_session
from tackleiq.models import Game
from tackleiq.ingest import ingest_dataframe

log = logging.getLogger(__name__)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)

# --- Configuration ---
SEASON = datetime.now().year
DATA_DIR = "fitzroy_data"
CSV_DIR = os.path.join(DATA_DIR, "season_csvs")
REQUEST_DELAY = 1.5


# Finals round labels used by AFLTables (these map to Squiggle's numeric rounds)
FINALS_ROUND_NAMES = {"EF", "QF", "SF", "PF", "GF"}


def get_db_last_round(season: int) -> int:
    """Return the highest round number in the DB for a season.

    Counts finals rounds (EF, QF, SF, PF, GF) as higher than any
    numeric round so the updater doesn't re-fetch them.
    """
    create_db()
    with get_session() as session:
        results = session.exec(
            select(Game.round).where(Game.season == season)
        ).all()

    if not results:
        return 0

    has_finals = any(str(r).strip().upper() in FINALS_ROUND_NAMES for r in results)

    max_round = 0
    for r in results:
        try:
            max_round = max(max_round, int(str(r).strip()))
        except ValueError:
            continue

    # If we have finals data, report as having everything
    # (Squiggle numbers finals as rounds 25+, so report max as 99)
    if has_finals:
        return max(max_round, 99)

    return max_round


def fetch_new_rounds(fr: FitzRoyPython, season: int, new_rounds: list[int]) -> pd.DataFrame:
    """
    Try each source in order until we get data for the requested rounds.
    Returns a DataFrame (may be empty if no source has the data yet).
    """
    # --- Source 1: Official AFL API (direct, most reliable, rich stats) ---
    log.info("Trying source 1: Official AFL API...")
    try:
        frames = []
        for rnd in new_rounds:
            df_rnd = fr.fetch_afl_api_round(season, rnd)
            if not df_rnd.empty:
                frames.append(df_rnd)
                log.info(f"  Round {rnd}: {len(df_rnd)} rows from AFL API")
            else:
                log.info(f"  Round {rnd}: no data from AFL API (match may not be concluded)")
        if frames:
            return pd.concat(frames, ignore_index=True)
    except Exception as e:
        log.warning(f"  AFL API failed -- {e}")

    # --- Source 2: AFLTables .rda (pre-built, may lag behind) ---
    log.info("AFL API unavailable. Trying source 2: AFLTables .rda...")
    try:
        df_all = fr.fetch_afltables(season=season)
        if not df_all.empty:
            round_col = next((c for c in df_all.columns if c == "Round"), None)
            if round_col:
                df_all["_rnd_num"] = (
                    df_all[round_col].astype(str)
                    .str.extract(r"(\d+)")[0]
                    .pipe(pd.to_numeric, errors="coerce")
                )
                df_new = df_all[df_all["_rnd_num"].isin(new_rounds)].drop(columns=["_rnd_num"])
                if not df_new.empty:
                    log.info(f"  AFLTables .rda: {len(df_new)} rows for rounds {new_rounds}")
                    return df_new
                else:
                    log.info("  AFLTables .rda: no data for the requested rounds yet")
    except Exception as e:
        log.warning(f"  AFLTables .rda failed -- {e}")

    log.warning("No source returned data for the requested rounds.")
    return pd.DataFrame()


def run_update(season: int = None):
    """Fetch new rounds and ingest into the database."""
    season = season or SEASON

    print(f"\n{'='*60}")
    print(f"  AFL Update -- {datetime.now().strftime('%A %d %b %Y %H:%M')}")
    print(f"  Season: {season}")
    print(f"{'='*60}")

    fr = FitzRoyPython(data_dir=DATA_DIR, request_delay=REQUEST_DELAY)

    # Step 1: What's the latest round available online?
    latest_online = fr._get_latest_round(season)
    log.info(f"Latest completed round (Squiggle): {latest_online}")

    # Step 2: What do we already have in the DB?
    db_last_round = get_db_last_round(season)
    log.info(f"Last round in database: {db_last_round}")

    if latest_online <= db_last_round:
        log.info("Database is already up to date -- nothing to do.")
        return

    new_rounds = list(range(db_last_round + 1, latest_online + 1))
    log.info(f"New rounds to fetch: {new_rounds}")

    # Step 3: Fetch from available sources
    df_new = fetch_new_rounds(fr, season, new_rounds)

    if df_new.empty:
        log.info("No new data available from any source. Try again later.")
        return

    log.info(f"Fetched {len(df_new):,} new rows")

    # Step 4: Save CSV backup
    os.makedirs(CSV_DIR, exist_ok=True)
    csv_path = os.path.join(CSV_DIR, f"afl_{season}_update_r{new_rounds[0]}-{new_rounds[-1]}.csv")
    df_new.to_csv(csv_path, index=False)
    log.info(f"Saved backup to {csv_path}")

    # Step 5: Ingest into database
    log.info("Ingesting into database...")
    ingest_dataframe(df_new)

    # Step 6: Summary
    new_db_round = get_db_last_round(season)
    print(f"\n{'='*60}")
    print(f"  Update complete!")
    print(f"  Season {season}: database now has rounds 1-{new_db_round}")
    print(f"  New rows ingested: {len(df_new):,}")
    print(f"{'='*60}\n")


if __name__ == "__main__":
    if "--schedule" in sys.argv:
        import schedule

        print("Scheduling AFL updates every Tuesday at 09:00 ...")
        schedule.every().tuesday.at("09:00").do(run_update)

        # Also run immediately on startup
        run_update()

        while True:
            schedule.run_pending()
            time.sleep(60)
    else:
        # Parse optional --season flag
        season = SEASON
        if "--season" in sys.argv:
            idx = sys.argv.index("--season")
            if idx + 1 < len(sys.argv):
                season = int(sys.argv[idx + 1])

        run_update(season=season)
