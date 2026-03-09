"""
Seed the TackleIQ PostgreSQL database with all available data.

Steps:
  1. Create all tables (Player, Game, PlayerGameStats, odds tables)
  2. Ingest AFL match data (2012-2025) from AFLTables .rda / cached CSVs
  3. Ingest Betfair exchange odds (Hub CSV data)
  4. Ingest Squiggle model predictions
  5. Ingest AusSportsBetting historical bookmaker odds
  6. Create materialized views
  7. Print summary

Usage:
    # Use TACKLEIQ_DB_URL env var (recommended)
    set TACKLEIQ_DB_URL=postgresql://postgres:Python123@localhost:5432/aflalpha
    python seed_db.py

    # Or pass --db flag
    python seed_db.py --db postgresql://postgres:Python123@localhost:5432/aflalpha

    # Skip specific steps
    python seed_db.py --skip-matches     # skip AFL match data
    python seed_db.py --skip-odds        # skip all odds data
    python seed_db.py --odds-only        # only ingest odds (assumes matches exist)
"""

import os
import sys
import time
import logging
import argparse
from datetime import datetime

# Ensure project root is on path
ROOT = os.path.dirname(os.path.abspath(__file__))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)
os.chdir(ROOT)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
#  Step 1: Create tables
# ---------------------------------------------------------------------------

def create_tables(eng):
    """Create all database tables."""
    from tackleiq.models import Player, Game, PlayerGameStats, SQLModel
    from afl_odds.models import ALL_ODDS_TABLES

    print("\n[1/6] Creating tables...")
    SQLModel.metadata.create_all(eng, tables=[
        Player.__table__,
        Game.__table__,
        PlayerGameStats.__table__,
        *ALL_ODDS_TABLES,
    ])
    print("  All tables created.")


# ---------------------------------------------------------------------------
#  Step 2: Ingest AFL match data (2012-2025)
# ---------------------------------------------------------------------------

def ingest_matches(eng):
    """Ingest AFL match data from AFLTables .rda and cached CSVs."""
    from sqlmodel import Session, select, func
    from tackleiq.models import Game
    from tackleiq.ingest import ingest_csv, ingest_dataframe

    print("\n[2/6] Ingesting AFL match data (2012-2025)...")

    # Check what we already have
    with Session(eng) as session:
        n_games = session.exec(select(func.count(Game.id))).one()

    if n_games > 0:
        print(f"  Database already has {n_games:,} games. Skipping match ingest.")
        print("  (Drop tables first if you want a fresh load)")
        return

    csv_dir = os.path.join(ROOT, "fitzroy_data", "season_csvs")
    start_year, end_year = 2012, 2025

    # Check for cached CSVs first
    csv_files = []
    for year in range(start_year, end_year):
        path = os.path.join(csv_dir, f"afl_{year}.csv")
        if os.path.exists(path):
            csv_files.append(path)

    # Also check for 2025 CSV in project root
    path_2025 = os.path.join(ROOT, "afl_2025.csv")
    if os.path.exists(path_2025):
        csv_files.append(path_2025)

    if csv_files:
        print(f"  Found {len(csv_files)} cached CSV files.")
        for csv_path in csv_files:
            year = os.path.basename(csv_path)
            log.info(f"  Ingesting {year}...")
            ingest_csv(csv_path)
    else:
        # Download from AFLTables
        print("  No cached CSVs found. Downloading from AFLTables...")
        from afldata.fitzroy_python import FitzRoyPython
        import pandas as pd

        fr = FitzRoyPython(data_dir=os.path.join(ROOT, "fitzroy_data"), request_delay=1.0)
        df_all = fr.fetch_afltables()

        if df_all.empty:
            print("  ERROR: Failed to fetch AFLTables data.")
            print("  Install rdata: pip install rdata")
            return

        print(f"  Downloaded {len(df_all):,} rows from AFLTables.")

        # Save per-year CSVs for future use
        os.makedirs(csv_dir, exist_ok=True)
        season_col = next((c for c in df_all.columns if c.lower() == "season"), None)
        if season_col:
            for year in range(start_year, end_year):
                df_year = df_all[df_all[season_col] == year].copy()
                if not df_year.empty:
                    csv_path = os.path.join(csv_dir, f"afl_{year}.csv")
                    df_year.to_csv(csv_path, index=False)

        # Ingest all
        ingest_dataframe(df_all)

    # Summary
    with Session(eng) as session:
        n_games = session.exec(select(func.count(Game.id))).one()
    print(f"  Match data: {n_games:,} games loaded.")


# ---------------------------------------------------------------------------
#  Step 3: Ingest Betfair exchange odds
# ---------------------------------------------------------------------------

def ingest_betfair(eng):
    """Ingest Betfair Hub CSV data into betfair_odds table."""
    from sqlmodel import Session, select, func
    from afl_odds.models import BetfairOdds

    print("\n[3/6] Ingesting Betfair exchange odds...")

    with Session(eng) as session:
        existing = session.exec(select(func.count(BetfairOdds.id))).one()
    if existing > 0:
        print(f"  Already have {existing:,} BetfairOdds records. Skipping.")
        return

    from afl_odds.betfair_client import BetfairFetcher
    fetcher = BetfairFetcher()

    count = fetcher.ingest(include_all_markets=True, link_games=True)
    print(f"  BetfairOdds: {count:,} records ingested.")


# ---------------------------------------------------------------------------
#  Step 4: Ingest Squiggle model predictions
# ---------------------------------------------------------------------------

def ingest_squiggle(eng):
    """Ingest Squiggle model predictions for all available seasons."""
    from sqlmodel import Session, select, func
    from afl_odds.models import ModelPrediction

    print("\n[4/6] Ingesting Squiggle model predictions...")

    with Session(eng) as session:
        existing = session.exec(select(func.count(ModelPrediction.id))).one()
    if existing > 0:
        print(f"  Already have {existing:,} ModelPrediction records. Skipping.")
        return

    from afl_odds.squiggle_tips import SquiggleTipsFetcher
    fetcher = SquiggleTipsFetcher()

    total = 0
    current_year = datetime.now().year
    for season in range(2021, current_year + 1):
        try:
            log.info(f"  Fetching Squiggle tips for {season}...")
            tips = fetcher.fetch_tips(season=season)
            if tips:
                count = fetcher.ingest(tips=tips, link_games=True)
                total += count
                log.info(f"  {season}: {count:,} records")
        except Exception as e:
            log.warning(f"  {season}: failed -- {e}")

    print(f"  ModelPredictions: {total:,} records ingested.")


# ---------------------------------------------------------------------------
#  Step 5: Ingest AusSportsBetting historical odds
# ---------------------------------------------------------------------------

def ingest_aussportsbetting(eng):
    """Ingest AusSportsBetting historical bookmaker odds."""
    from sqlmodel import Session, select, func
    from afl_odds.models import BookmakerOdds

    print("\n[5/6] Ingesting AusSportsBetting historical odds...")

    with Session(eng) as session:
        existing = session.exec(
            select(func.count(BookmakerOdds.id))
            .where(BookmakerOdds.source == "aussportsbetting")
        ).one()
    if existing > 0:
        print(f"  Already have {existing:,} AusSportsBetting records. Skipping.")
        return

    from afl_odds.aussportsbetting import AusSportsBettingFetcher
    fetcher = AusSportsBettingFetcher()

    try:
        count = fetcher.ingest(link_games=True)
        print(f"  BookmakerOdds (AusSportsBetting): {count:,} records ingested.")
    except Exception as e:
        print(f"  AusSportsBetting: failed -- {e}")
        print("  Download manually from https://www.aussportsbetting.com/data/")
        print("  and place at afl_odds_data/aussportsbetting_afl.xlsx")


# ---------------------------------------------------------------------------
#  Step 6: Create materialized views
# ---------------------------------------------------------------------------

def create_materialized_views(eng):
    """Create materialized views for analytics."""
    from tackleiq.db import is_postgres
    from tackleiq.views import create_views

    pg = is_postgres(eng)
    backend = "PostgreSQL MATERIALIZED VIEW" if pg else "SQLite TABLE AS SELECT"
    print(f"\n[6/6] Creating materialized views ({backend})...")
    create_views()


# ---------------------------------------------------------------------------
#  Summary
# ---------------------------------------------------------------------------

def print_summary(eng):
    """Print final database summary."""
    from sqlmodel import Session, select, func
    from tackleiq.models import Player, Game, PlayerGameStats
    from afl_odds.models import BetfairOdds, BookmakerOdds, ModelPrediction

    with Session(eng) as session:
        n_players = session.exec(select(func.count(Player.id))).one()
        n_games = session.exec(select(func.count(Game.id))).one()
        n_stats = session.exec(select(func.count(PlayerGameStats.id))).one()
        n_betfair = session.exec(select(func.count(BetfairOdds.id))).one()
        n_bookmaker = session.exec(select(func.count(BookmakerOdds.id))).one()
        n_models = session.exec(select(func.count(ModelPrediction.id))).one()

    total_odds = n_betfair + n_bookmaker + n_models

    print(f"\n{'='*60}")
    print(f"  DATABASE SEED COMPLETE")
    print(f"{'='*60}")
    print(f"  Engine: {eng.url}")
    print(f"")
    print(f"  Core Tables:")
    print(f"    player              {n_players:>10,}")
    print(f"    game                {n_games:>10,}")
    print(f"    playergamestats     {n_stats:>10,}")
    print(f"")
    print(f"  Odds Tables:")
    print(f"    betfair_odds        {n_betfair:>10,}")
    print(f"    bookmaker_odds      {n_bookmaker:>10,}")
    print(f"    model_prediction    {n_models:>10,}")
    print(f"    {'-'*28}")
    print(f"    total odds records  {total_odds:>10,}")
    print(f"")
    print(f"  Materialized Views:")
    print(f"    mv_player_stats, mv_team_stats, mv_team_differential")
    print(f"{'='*60}")

    # Games per season
    with Session(eng) as session:
        results = session.exec(
            select(Game.season, func.count(Game.id))
            .group_by(Game.season)
            .order_by(Game.season)
        ).all()
    if results:
        print(f"\n  Games per season:")
        for season, count in results:
            print(f"    {season}: {count} games")
    print()


# ---------------------------------------------------------------------------
#  Main
# ---------------------------------------------------------------------------

def seed(db_url: str = None, skip_matches: bool = False, skip_odds: bool = False,
         odds_only: bool = False):
    """Run the full database seed."""
    # Set env var BEFORE importing tackleiq modules so the module-level
    # engine in tackleiq.db picks up the correct URL.
    if db_url:
        os.environ["TACKLEIQ_DB_URL"] = db_url

    # Import after env var is set
    from tackleiq.db import engine as default_engine, is_postgres
    eng = default_engine

    pg = is_postgres(eng)
    backend = "PostgreSQL" if pg else "SQLite"

    print(f"{'='*60}")
    print(f"  TackleIQ Database Seed")
    print(f"  Backend: {backend}")
    print(f"  URL: {eng.url}")
    print(f"  Started: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print(f"{'='*60}")

    t0 = time.time()

    # Step 1: Create tables
    create_tables(eng)

    if not odds_only:
        # Step 2: Match data
        if not skip_matches:
            ingest_matches(eng)
        else:
            print("\n[2/6] Skipping match data (--skip-matches)")

    if not skip_odds:
        # Step 3: Betfair
        ingest_betfair(eng)

        # Step 4: Squiggle
        ingest_squiggle(eng)

        # Step 5: AusSportsBetting
        ingest_aussportsbetting(eng)
    else:
        print("\n[3-5/6] Skipping odds data (--skip-odds)")

    if not odds_only:
        # Step 6: Materialized views
        create_materialized_views(eng)
    else:
        print("\n[6/6] Skipping MVs (--odds-only)")

    elapsed = time.time() - t0
    print(f"\n  Completed in {elapsed:.1f}s")

    print_summary(eng)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Seed the TackleIQ database")
    parser.add_argument(
        "--db", type=str, default=None,
        help="Database URL (or set TACKLEIQ_DB_URL env var)",
    )
    parser.add_argument(
        "--skip-matches", action="store_true",
        help="Skip AFL match data ingestion",
    )
    parser.add_argument(
        "--skip-odds", action="store_true",
        help="Skip all odds data ingestion",
    )
    parser.add_argument(
        "--odds-only", action="store_true",
        help="Only ingest odds data (skip matches and MVs)",
    )
    args = parser.parse_args()

    seed(
        db_url=args.db,
        skip_matches=args.skip_matches,
        skip_odds=args.skip_odds,
        odds_only=args.odds_only,
    )
