"""
Bulk fetch AFL data from 2012–2025 and ingest into the TackleIQ database.

Steps:
  1. Download the AFLTables pre-built .rda file (all seasons, one file)
  2. Split into per-year CSVs (2012–2024) — 2025 already exists as afl_2025.csv
  3. Drop and recreate the database
  4. Ingest all CSVs (2012–2025) in chronological order

Usage:
    python afldata/bulk_fetch_and_ingest.py
"""

import os
import sys
import logging

# Ensure project root is on the path
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
os.chdir(ROOT)

import pandas as pd

from afldata.fitzroy_python import FitzRoyPython
from tackleiq.db import engine, create_db
from tackleiq.models import SQLModel
from tackleiq.ingest import ingest_csv

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger(__name__)

START_YEAR = 2012
END_YEAR = 2025
CSV_DIR = os.path.join(ROOT, "fitzroy_data", "season_csvs")


def fetch_all_seasons():
    """Download AFLTables .rda and save per-year CSVs for 2012–2024."""
    os.makedirs(CSV_DIR, exist_ok=True)

    fr = FitzRoyPython(data_dir=os.path.join(ROOT, "fitzroy_data"), request_delay=1.0)

    log.info("Downloading AFLTables .rda (all seasons)...")
    df_all = fr.fetch_afltables()  # no season filter = entire dataset

    if df_all.empty:
        log.error("Failed to fetch AFLTables data. Check rdata install: pip install rdata")
        sys.exit(1)

    log.info(f"Total rows in .rda: {len(df_all):,}")
    log.info(f"Columns: {list(df_all.columns)}")

    # Identify the season column
    season_col = next((c for c in df_all.columns if c.lower() == "season"), None)
    if season_col is None:
        log.error(f"No 'Season' column found. Columns: {list(df_all.columns)}")
        sys.exit(1)

    # Save per-year CSVs for 2012–2024 (2025 already exists separately)
    for year in range(START_YEAR, END_YEAR):
        df_year = df_all[df_all[season_col] == year].copy()
        if df_year.empty:
            log.warning(f"  {year}: no data found, skipping")
            continue

        csv_path = os.path.join(CSV_DIR, f"afl_{year}.csv")
        df_year.to_csv(csv_path, index=False)
        log.info(f"  {year}: {len(df_year):,} rows -> {csv_path}")

    log.info("All season CSVs saved.")


def reset_database():
    """Drop all tables and recreate the schema."""
    log.info("Dropping all tables...")
    SQLModel.metadata.drop_all(engine)
    log.info("Recreating tables...")
    create_db()
    log.info("Database reset complete.")


def ingest_all():
    """Ingest CSVs from 2012–2025 in chronological order."""
    csv_files = []

    # 2012–2024 from fetched CSVs
    for year in range(START_YEAR, END_YEAR):
        path = os.path.join(CSV_DIR, f"afl_{year}.csv")
        if os.path.exists(path):
            csv_files.append(path)
        else:
            log.warning(f"Missing CSV for {year}: {path}")

    # 2025 from existing file
    path_2025 = os.path.join(ROOT, "afl_2025.csv")
    if os.path.exists(path_2025):
        csv_files.append(path_2025)
    else:
        log.warning(f"Missing 2025 CSV: {path_2025}")

    log.info(f"Ingesting {len(csv_files)} CSV files...")
    for csv_path in csv_files:
        log.info(f"\n{'='*60}")
        ingest_csv(csv_path)

    log.info(f"\n{'='*60}")
    log.info("ALL DONE — database fully populated with 2012–2025 data.")


def print_summary():
    """Print row counts for each table."""
    from sqlmodel import Session, select, func
    from tackleiq.models import Player, Game, PlayerGameStats

    with Session(engine) as session:
        n_players = session.exec(select(func.count(Player.id))).one()
        n_games = session.exec(select(func.count(Game.id))).one()
        n_stats = session.exec(select(func.count(PlayerGameStats.id))).one()

        print(f"\n{'='*60}")
        print(f"  DATABASE SUMMARY")
        print(f"{'='*60}")
        print(f"  Players:          {n_players:,}")
        print(f"  Games:            {n_games:,}")
        print(f"  PlayerGameStats:  {n_stats:,}")
        print(f"{'='*60}")

        # Games per season
        results = session.exec(
            select(Game.season, func.count(Game.id))
            .group_by(Game.season)
            .order_by(Game.season)
        ).all()
        print(f"\n  Games per season:")
        for season, count in results:
            print(f"    {season}: {count} games")
        print()


if __name__ == "__main__":
    print("=" * 60)
    print("  TackleIQ Bulk Data Loader — 2012 to 2025")
    print("=" * 60)

    # Step 1: Fetch all season CSVs
    fetch_all_seasons()

    # Step 2: Reset database
    reset_database()

    # Step 3: Ingest everything
    ingest_all()

    # Step 4: Summary
    print_summary()
