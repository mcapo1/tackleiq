"""
TackleIQ database setup -- creates tables, materialized views, and verifies data.

Usage:
    # Default: set up tackleiq.db in the current directory
    python -m tackleiq.setup_db

    # Custom database URL
    python -m tackleiq.setup_db --db sqlite:///path/to/my.db

    # PostgreSQL
    python -m tackleiq.setup_db --db postgresql://user:pass@host/tackleiq

    # Programmatic
    from tackleiq.setup_db import setup
    setup()                                         # default
    setup(db_url="sqlite:///other.db")              # custom path
    setup(db_url="postgresql://user:pass@host/db")  # postgres
"""

import sys
import argparse

from sqlmodel import Session, text, func, select

from tackleiq.db import engine as default_engine, create_db, is_postgres
from tackleiq.models import (
    SQLModel, Player, Game, PlayerGameStats,
    MVPlayerStats, MVTeamStats, MVTeamDifferential,
)
from afl_odds.models import BetfairOdds, BookmakerOdds, ModelPrediction, ALL_ODDS_TABLES
from tackleiq.views import create_views


def setup(db_url: str = None):
    """
    Set up the TackleIQ database: create tables, views, and indexes.

    Automatically detects SQLite vs PostgreSQL and uses the appropriate
    strategy for materialized views:
      - SQLite:     CREATE TABLE AS SELECT (fake MVs)
      - PostgreSQL: CREATE MATERIALIZED VIEW with CONCURRENTLY-ready indexes

    Args:
        db_url: SQLAlchemy database URL. None = use default (sqlite:///tackleiq.db)
    """
    if db_url:
        from sqlmodel import create_engine
        eng = create_engine(db_url, echo=False)
    else:
        eng = default_engine

    pg = is_postgres(eng)
    backend = "PostgreSQL" if pg else "SQLite"
    print(f"Setting up TackleIQ database ({backend})...")

    # Step 1: Create core tables + odds tables
    print("\nCreating tables...")
    SQLModel.metadata.create_all(eng, tables=[
        Player.__table__,
        Game.__table__,
        PlayerGameStats.__table__,
        *ALL_ODDS_TABLES,
    ])

    with Session(eng) as session:
        n_players = session.exec(select(func.count(Player.id))).one()
        n_games = session.exec(select(func.count(Game.id))).one()
        n_stats = session.exec(select(func.count(PlayerGameStats.id))).one()
        n_betfair = session.exec(select(func.count(BetfairOdds.id))).one()
        n_bookmaker = session.exec(select(func.count(BookmakerOdds.id))).one()
        n_models = session.exec(select(func.count(ModelPrediction.id))).one()

        print(f"  Players:          {n_players:,}")
        print(f"  Games:            {n_games:,}")
        print(f"  PlayerGameStats:  {n_stats:,}")
        print(f"  BetfairOdds:      {n_betfair:,}")
        print(f"  BookmakerOdds:    {n_bookmaker:,}")
        print(f"  ModelPredictions: {n_models:,}")

    # Step 2: Create materialized views (delegates to views.py backend-aware logic)
    print(f"\nCreating materialized views ({backend})...")
    create_views()

    # Step 3: Summary
    print(f"\nDatabase ready.")
    print(f"  Engine: {eng.url}")
    mv_type = "MATERIALIZED VIEW" if pg else "TABLE AS SELECT"
    print(f"  MV strategy: {mv_type}")
    print(f"""
Tables:
  player              -- {n_players:,} unique players
  game                -- {n_games:,} matches (2012-2025)
  playergamestats     -- {n_stats:,} per-player per-game stat rows
  betfair_odds        -- {n_betfair:,} Betfair exchange odds
  bookmaker_odds      -- {n_bookmaker:,} traditional bookmaker odds
  model_prediction    -- {n_models:,} model predictions (Squiggle)

Materialized Views:
  mv_player_stats     -- player-level per-game stats (flat join)
  mv_team_stats       -- team-level aggregated stats per game
  mv_team_differential -- +/- and % diff vs opponent per game

Usage in code:
  from tackleiq.models import MVPlayerStats, MVTeamStats, MVTeamDifferential
  from tackleiq.views import player_stats_view, team_stats_view, team_differential_view

  df = player_stats_view(season=2024, team="Collingwood")
  df = team_stats_view(season=2024, team="Collingwood")
  df = team_differential_view(season=2024, team="Collingwood")

  # After ingesting new data, refresh all MVs:
  from tackleiq.views import refresh_views
  refresh_views()
""")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Set up TackleIQ database")
    parser.add_argument("--db", type=str, default=None, help="Database URL")
    args = parser.parse_args()
    setup(db_url=args.db)
