"""
Database engine and session factory.

Supports SQLite (default) and PostgreSQL.
Set the TACKLEIQ_DB_URL environment variable to override:

    export TACKLEIQ_DB_URL="postgresql://user:pass@localhost/tackleiq"
"""

import os

from sqlmodel import SQLModel, Session, create_engine

DATABASE_URL = os.environ.get("TACKLEIQ_DB_URL", "sqlite:///tackleiq.db")

engine = create_engine(DATABASE_URL, echo=False)


def is_postgres(eng=None) -> bool:
    """Check if the engine is PostgreSQL."""
    eng = eng or engine
    return str(eng.url).startswith("postgresql")


def create_db(eng=None):
    eng = eng or engine
    # Import here to avoid circular imports; only create core data tables.
    # MV tables (mv_player_stats, mv_team_stats, mv_team_differential)
    # are created separately via tackleiq.views.create_views().
    from tackleiq.models import Player, Game, PlayerGameStats
    from afl_odds.models import ALL_ODDS_TABLES
    SQLModel.metadata.create_all(eng, tables=[
        Player.__table__,
        Game.__table__,
        PlayerGameStats.__table__,
        *ALL_ODDS_TABLES,
    ])


def get_session(eng=None):
    eng = eng or engine
    return Session(eng)
