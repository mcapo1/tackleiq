"""
SQLModel schema for AFL betting odds data.

Three source-specific tables capture full fidelity per source:
    BetfairOdds      — exchange back/lay prices + volume at time snapshots
    BookmakerOdds    — traditional bookmaker prices (Odds API, AusSportsBetting, OddsPortal)
    ModelPrediction  — computer model tips/predictions (Squiggle)

One aggregate view combines all sources:
    MVOddsConsensus  — per-game consensus odds, spreads, totals across all sources

Legacy table (kept for backward compatibility during migration):
    OddsRecord       — flat single-table format (deprecated)
"""

import datetime as dt
from typing import Optional

from sqlmodel import Field, SQLModel, Session, select, col

from tackleiq.db import engine


# ---------------------------------------------------------------------------
#  BetfairOdds — exchange prices at multiple time snapshots
#
#  One row per game × snapshot time. Captures back/lay depth and volume.
#  Snapshots: opening (first bounce), quarter, half, three-quarter, close.
# ---------------------------------------------------------------------------

class BetfairOdds(SQLModel, table=True):
    __tablename__ = "betfair_odds"

    id: Optional[int] = Field(default=None, primary_key=True)

    # game identification
    game_id: Optional[int] = Field(default=None, foreign_key="game.id", index=True)
    season: int = Field(index=True)
    round: str = ""
    match_date: Optional[dt.date] = None
    home_team: str = Field(index=True)
    away_team: str = Field(index=True)

    # market type: h2h, spread, total
    market: str = Field(default="h2h", index=True)

    # snapshot timing
    snapshot: str = Field(index=True)  # opening, quarter, half, three_quarter, close, pre_60m, pre_30m, pre_1m
    is_opening: bool = Field(default=False)
    is_closing: bool = Field(default=False)

    # h2h / spread prices
    home_back: Optional[float] = None
    home_lay: Optional[float] = None
    away_back: Optional[float] = None
    away_lay: Optional[float] = None

    # total (over/under) prices
    over_back: Optional[float] = None
    over_lay: Optional[float] = None
    under_back: Optional[float] = None
    under_lay: Optional[float] = None

    # line (for spread and total markets)
    line: Optional[float] = None

    # volume
    matched_volume: Optional[float] = None
    total_matched_volume: Optional[float] = None

    # implied probabilities (from back price)
    home_implied_prob: Optional[float] = None
    away_implied_prob: Optional[float] = None

    # result (populated post-game)
    home_score: Optional[int] = None
    away_score: Optional[int] = None
    home_margin: Optional[int] = None
    is_winner_home: Optional[bool] = None

    @classmethod
    def query(
        cls,
        season: int = None,
        round: str = None,
        team: str = None,
        market: str = None,
        snapshot: str = None,
        is_closing: bool = None,
    ) -> list["BetfairOdds"]:
        stmt = select(cls)
        if season:
            stmt = stmt.where(cls.season == season)
        if round:
            stmt = stmt.where(cls.round == str(round))
        if team:
            stmt = stmt.where((cls.home_team == team) | (cls.away_team == team))
        if market:
            stmt = stmt.where(cls.market == market)
        if snapshot:
            stmt = stmt.where(cls.snapshot == snapshot)
        if is_closing is not None:
            stmt = stmt.where(cls.is_closing == is_closing)
        stmt = stmt.order_by(cls.season, cls.match_date, cls.home_team)
        with Session(engine) as session:
            return list(session.exec(stmt).all())


# ---------------------------------------------------------------------------
#  BookmakerOdds — traditional bookmaker prices
#
#  One row per game × bookmaker × market. Sources: Odds API, AusSportsBetting,
#  OddsPortal. Each row is a complete market from one bookmaker.
# ---------------------------------------------------------------------------

class BookmakerOdds(SQLModel, table=True):
    __tablename__ = "bookmaker_odds"

    id: Optional[int] = Field(default=None, primary_key=True)

    # game identification
    game_id: Optional[int] = Field(default=None, foreign_key="game.id", index=True)
    season: int = Field(index=True)
    round: str = ""
    match_date: Optional[dt.date] = None
    home_team: str = Field(index=True)
    away_team: str = Field(index=True)

    # source and bookmaker
    source: str = Field(index=True)      # odds_api, aussportsbetting, oddsportal
    bookmaker: str = Field(index=True)   # sportsbet, tab, ladbrokes, etc.

    # market type
    market: str = Field(index=True)      # h2h, spread, total

    # h2h prices (decimal odds)
    home_price: Optional[float] = None
    away_price: Optional[float] = None
    draw_price: Optional[float] = None

    # spread/handicap
    line: Optional[float] = None         # home team line (negative = favourite)
    home_line_price: Optional[float] = None
    away_line_price: Optional[float] = None

    # total (over/under)
    total_line: Optional[float] = None   # e.g., 170.5
    over_price: Optional[float] = None
    under_price: Optional[float] = None

    # implied probabilities
    home_implied_prob: Optional[float] = None
    away_implied_prob: Optional[float] = None

    # timing
    captured_at: Optional[dt.datetime] = None
    is_opening: bool = Field(default=False)
    is_closing: bool = Field(default=False)

    @classmethod
    def query(
        cls,
        season: int = None,
        round: str = None,
        team: str = None,
        source: str = None,
        bookmaker: str = None,
        market: str = None,
        is_closing: bool = None,
    ) -> list["BookmakerOdds"]:
        stmt = select(cls)
        if season:
            stmt = stmt.where(cls.season == season)
        if round:
            stmt = stmt.where(cls.round == str(round))
        if team:
            stmt = stmt.where((cls.home_team == team) | (cls.away_team == team))
        if source:
            stmt = stmt.where(cls.source == source)
        if bookmaker:
            stmt = stmt.where(cls.bookmaker == bookmaker)
        if market:
            stmt = stmt.where(cls.market == market)
        if is_closing is not None:
            stmt = stmt.where(cls.is_closing == is_closing)
        stmt = stmt.order_by(cls.season, cls.match_date, cls.bookmaker)
        with Session(engine) as session:
            return list(session.exec(stmt).all())

    @classmethod
    def bookmakers(cls, source: str = None) -> list[str]:
        stmt = select(cls.bookmaker).distinct().order_by(cls.bookmaker)
        if source:
            stmt = stmt.where(cls.source == source)
        with Session(engine) as session:
            return list(session.exec(stmt).all())

    @classmethod
    def best_price(cls, season: int, home_team: str, away_team: str, market: str = "h2h") -> dict:
        """Find the best available price across all bookmakers for a game."""
        stmt = (
            select(cls)
            .where(cls.season == season)
            .where(cls.home_team == home_team)
            .where(cls.away_team == away_team)
            .where(cls.market == market)
        )
        with Session(engine) as session:
            rows = list(session.exec(stmt).all())

        if not rows:
            return {}

        if market == "h2h":
            best_home = max((r for r in rows if r.home_price), key=lambda r: r.home_price, default=None)
            best_away = max((r for r in rows if r.away_price), key=lambda r: r.away_price, default=None)
            return {
                "best_home_price": best_home.home_price if best_home else None,
                "best_home_bookmaker": best_home.bookmaker if best_home else None,
                "best_away_price": best_away.away_price if best_away else None,
                "best_away_bookmaker": best_away.bookmaker if best_away else None,
                "bookmakers_count": len(set(r.bookmaker for r in rows)),
            }
        return {}


# ---------------------------------------------------------------------------
#  ModelPrediction — computer model predictions (Squiggle, etc.)
#
#  One row per game × model. Not real odds -- model-generated probabilities.
# ---------------------------------------------------------------------------

class ModelPrediction(SQLModel, table=True):
    __tablename__ = "model_prediction"

    id: Optional[int] = Field(default=None, primary_key=True)

    # game identification
    game_id: Optional[int] = Field(default=None, foreign_key="game.id", index=True)
    season: int = Field(index=True)
    round: str = ""
    match_date: Optional[dt.date] = None
    home_team: str = Field(index=True)
    away_team: str = Field(index=True)

    # model identification
    source: str = Field(default="squiggle", index=True)   # squiggle, ...
    model_name: str = Field(index=True)                     # model display name
    model_id: Optional[str] = None                          # source-specific model ID

    # prediction
    predicted_winner: Optional[str] = None    # team name
    confidence: Optional[float] = None        # 0-100 percentage
    predicted_margin: Optional[float] = None  # positive = home win predicted

    # implied odds (derived from confidence)
    home_implied_prob: Optional[float] = None
    away_implied_prob: Optional[float] = None
    home_implied_price: Optional[float] = None  # 1 / home_implied_prob
    away_implied_price: Optional[float] = None  # 1 / away_implied_prob

    # post-game accuracy (populated after game)
    was_correct: Optional[bool] = None
    actual_margin: Optional[int] = None
    margin_error: Optional[float] = None      # abs(predicted - actual)
    bits: Optional[float] = None              # information gain metric

    @classmethod
    def query(
        cls,
        season: int = None,
        round: str = None,
        team: str = None,
        model_name: str = None,
        source: str = None,
    ) -> list["ModelPrediction"]:
        stmt = select(cls)
        if season:
            stmt = stmt.where(cls.season == season)
        if round:
            stmt = stmt.where(cls.round == str(round))
        if team:
            stmt = stmt.where((cls.home_team == team) | (cls.away_team == team))
        if model_name:
            stmt = stmt.where(cls.model_name == model_name)
        if source:
            stmt = stmt.where(cls.source == source)
        stmt = stmt.order_by(cls.season, cls.match_date, cls.model_name)
        with Session(engine) as session:
            return list(session.exec(stmt).all())

    @classmethod
    def models(cls, source: str = None) -> list[str]:
        stmt = select(cls.model_name).distinct().order_by(cls.model_name)
        if source:
            stmt = stmt.where(cls.source == source)
        with Session(engine) as session:
            return list(session.exec(stmt).all())

    @classmethod
    def consensus(cls, season: int, home_team: str, away_team: str) -> dict:
        """Average prediction across all models for a game."""
        stmt = (
            select(cls)
            .where(cls.season == season)
            .where(cls.home_team == home_team)
            .where(cls.away_team == away_team)
        )
        with Session(engine) as session:
            rows = list(session.exec(stmt).all())

        if not rows:
            return {}

        probs = [r.home_implied_prob for r in rows if r.home_implied_prob]
        margins = [r.predicted_margin for r in rows if r.predicted_margin is not None]
        correct = [r.was_correct for r in rows if r.was_correct is not None]

        return {
            "models_count": len(rows),
            "avg_home_prob": round(sum(probs) / len(probs), 4) if probs else None,
            "avg_predicted_margin": round(sum(margins) / len(margins), 1) if margins else None,
            "accuracy": round(sum(correct) / len(correct) * 100, 1) if correct else None,
        }


# ---------------------------------------------------------------------------
#  Legacy OddsRecord — flat single-table format (deprecated)
#  Kept for backward compatibility. New code should use the source-specific
#  models above.
# ---------------------------------------------------------------------------

class OddsRecord(SQLModel, table=True):
    __tablename__ = "odds_record"

    id: Optional[int] = Field(default=None, primary_key=True)

    game_id: Optional[int] = Field(default=None, foreign_key="game.id", index=True)
    season: int = Field(index=True)
    round: str
    match_date: Optional[dt.date] = None
    home_team: str = Field(index=True)
    away_team: str = Field(index=True)
    venue: Optional[str] = None

    source: str = Field(index=True)
    bookmaker: str = Field(index=True)
    market: str = Field(index=True)

    home_price: Optional[float] = None
    away_price: Optional[float] = None
    draw_price: Optional[float] = None
    over_price: Optional[float] = None
    under_price: Optional[float] = None
    line: Optional[float] = None

    home_back: Optional[float] = None
    home_lay: Optional[float] = None
    away_back: Optional[float] = None
    away_lay: Optional[float] = None
    matched_volume: Optional[float] = None

    home_implied_prob: Optional[float] = None
    away_implied_prob: Optional[float] = None

    captured_at: Optional[dt.datetime] = None
    is_opening: bool = Field(default=False)
    is_closing: bool = Field(default=False)

    @classmethod
    def query(cls, **kwargs) -> list["OddsRecord"]:
        stmt = select(cls)
        for key, val in kwargs.items():
            if val is not None and hasattr(cls, key):
                stmt = stmt.where(getattr(cls, key) == val)
        stmt = stmt.order_by(cls.season, cls.match_date, cls.bookmaker)
        with Session(engine) as session:
            return list(session.exec(stmt).all())

    @classmethod
    def sources(cls) -> list[str]:
        with Session(engine) as session:
            return list(session.exec(
                select(cls.source).distinct().order_by(cls.source)
            ).all())

    @classmethod
    def bookmakers(cls, source: str = None) -> list[str]:
        stmt = select(cls.bookmaker).distinct().order_by(cls.bookmaker)
        if source:
            stmt = stmt.where(cls.source == source)
        with Session(engine) as session:
            return list(session.exec(stmt).all())


# ---------------------------------------------------------------------------
#  All source-specific tables for easy import
# ---------------------------------------------------------------------------

ALL_ODDS_TABLES = [
    BetfairOdds.__table__,
    BookmakerOdds.__table__,
    ModelPrediction.__table__,
    OddsRecord.__table__,  # legacy
]
