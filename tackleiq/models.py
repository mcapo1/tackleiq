"""
TackleIQ SQLModel schema — AFL data split into Player, Game, and PlayerGameStats.

Tables:
    Player          — one row per unique player (bio/identity)
    Game            — one row per match (venue, teams, scores, quarter-by-quarter)
    PlayerGameStats — one row per player per game (all on-field stats)

Materialized Views:
    MVPlayerStats   — flat, denormalized join of all three tables for analytics
    MVTeamStats     — team-level aggregated stats per game
"""

import datetime as dt
from typing import Optional, List

from sqlmodel import Field, Relationship, SQLModel, Session, select, col

from tackleiq.db import engine


# ---------------------------------------------------------------------------
#  Player — identity / bio
# ---------------------------------------------------------------------------

class Player(SQLModel, table=True):
    id: Optional[int] = Field(default=None, primary_key=True)
    afltables_id: Optional[str] = Field(default=None, unique=True, index=True)
    first_name: str
    last_name: str
    dob: Optional[dt.date] = None
    url: Optional[str] = None

    game_stats: List["PlayerGameStats"] = Relationship(back_populates="player")


# ---------------------------------------------------------------------------
#  Game — one row per match
# ---------------------------------------------------------------------------

class Game(SQLModel, table=True):
    id: Optional[int] = Field(default=None, primary_key=True)
    season: int = Field(index=True)
    round: str = Field(index=True)
    match_date: Optional[dt.date] = None
    local_start_time: Optional[int] = None
    venue: Optional[str] = None
    attendance: Optional[int] = None

    home_team: str = Field(index=True)
    away_team: str = Field(index=True)
    home_coach: Optional[str] = None
    away_coach: Optional[str] = None

    home_score: Optional[int] = None
    away_score: Optional[int] = None

    # quarter-by-quarter — home
    hq1_goals: Optional[int] = None
    hq1_behinds: Optional[int] = None
    hq1_points: Optional[int] = None
    hq2_goals: Optional[int] = None
    hq2_behinds: Optional[int] = None
    hq2_points: Optional[int] = None
    hq3_goals: Optional[int] = None
    hq3_behinds: Optional[int] = None
    hq3_points: Optional[int] = None
    hq4_goals: Optional[int] = None
    hq4_behinds: Optional[int] = None
    hq4_points: Optional[int] = None
    hqet_goals: Optional[int] = None
    hqet_behinds: Optional[int] = None
    hqet_points: Optional[int] = None

    # quarter-by-quarter — away
    aq1_goals: Optional[int] = None
    aq1_behinds: Optional[int] = None
    aq1_points: Optional[int] = None
    aq2_goals: Optional[int] = None
    aq2_behinds: Optional[int] = None
    aq2_points: Optional[int] = None
    aq3_goals: Optional[int] = None
    aq3_behinds: Optional[int] = None
    aq3_points: Optional[int] = None
    aq4_goals: Optional[int] = None
    aq4_behinds: Optional[int] = None
    aq4_points: Optional[int] = None
    aqet_goals: Optional[int] = None
    aqet_behinds: Optional[int] = None
    aqet_points: Optional[int] = None

    # umpires
    umpire_1: Optional[str] = None
    umpire_2: Optional[str] = None
    umpire_3: Optional[str] = None
    umpire_4: Optional[str] = None

    player_stats: List["PlayerGameStats"] = Relationship(back_populates="game")


# ---------------------------------------------------------------------------
#  PlayerGameStats — per-player per-game on-field stats
# ---------------------------------------------------------------------------

class PlayerGameStats(SQLModel, table=True):
    id: Optional[int] = Field(default=None, primary_key=True)

    player_id: int = Field(foreign_key="player.id", index=True)
    game_id: int = Field(foreign_key="game.id", index=True)

    playing_for: str
    jumper_number: Optional[int] = None
    home_away: Optional[str] = None
    substitute: Optional[str] = None
    age: Optional[float] = None
    career_games: Optional[int] = None

    # core stats
    kicks: Optional[int] = None
    marks: Optional[int] = None
    handballs: Optional[int] = None
    disposals: Optional[int] = None
    goals: Optional[int] = None
    behinds: Optional[int] = None
    hit_outs: Optional[int] = None
    tackles: Optional[int] = None
    rebounds: Optional[int] = None
    inside_fifties: Optional[int] = None
    clearances: Optional[int] = None
    clangers: Optional[int] = None
    frees_for: Optional[int] = None
    frees_against: Optional[int] = None
    brownlow_votes: Optional[int] = None

    # advanced
    contested_possessions: Optional[int] = None
    uncontested_possessions: Optional[int] = None
    contested_marks: Optional[int] = None
    marks_inside_fifty: Optional[int] = None
    one_percenters: Optional[int] = None
    bounces: Optional[int] = None
    goal_assists: Optional[int] = None
    time_on_ground: Optional[int] = None

    # fantasy scores (SuperCoach is scraped; AFL Fantasy is calculated in views)
    supercoach_points: Optional[int] = None

    player: Optional["Player"] = Relationship(back_populates="game_stats")
    game: Optional["Game"] = Relationship(back_populates="player_stats")


# ---------------------------------------------------------------------------
#  MVPlayerStats — materialized view (read-only, flat analytics table)
#
#  This maps to the mv_player_stats table created by tackleiq.views.
#  Use it for SQLModel queries, GUI bindings, and type-safe access.
#  Refresh with: from tackleiq.views import refresh_views; refresh_views()
# ---------------------------------------------------------------------------

class MVPlayerStats(SQLModel, table=True):
    __tablename__ = "mv_player_stats"

    # Use a composite-ish rowid. SQLite tables always have a rowid.
    # We use player_id + game_id as a logical key but need a PK for SQLModel.
    player_id: int = Field(primary_key=True)
    game_id: int = Field(primary_key=True)

    # player identity
    first_name: str
    last_name: str
    player_name: str
    dob: Optional[dt.date] = None

    # match context
    season: int
    round: str
    match_date: Optional[dt.date] = None
    venue: Optional[str] = None
    attendance: Optional[int] = None
    home_team: str
    away_team: str
    home_score: Optional[int] = None
    away_score: Optional[int] = None

    # player context
    team: str
    jumper_number: Optional[int] = None
    home_away: Optional[str] = None
    age: Optional[float] = None
    career_games: Optional[int] = None

    # derived
    opponent: Optional[str] = None
    team_score: Optional[int] = None
    opponent_score: Optional[int] = None
    margin: Optional[int] = None
    result: Optional[str] = None  # W / L / D

    # core stats
    kicks: Optional[int] = None
    marks: Optional[int] = None
    handballs: Optional[int] = None
    disposals: Optional[int] = None
    goals: Optional[int] = None
    behinds: Optional[int] = None
    hit_outs: Optional[int] = None
    tackles: Optional[int] = None
    rebounds: Optional[int] = None
    inside_fifties: Optional[int] = None
    clearances: Optional[int] = None
    clangers: Optional[int] = None
    frees_for: Optional[int] = None
    frees_against: Optional[int] = None
    brownlow_votes: Optional[int] = None

    # advanced
    contested_possessions: Optional[int] = None
    uncontested_possessions: Optional[int] = None
    contested_marks: Optional[int] = None
    marks_inside_fifty: Optional[int] = None
    one_percenters: Optional[int] = None
    bounces: Optional[int] = None
    goal_assists: Optional[int] = None
    time_on_ground: Optional[int] = None

    # scoring
    score_contribution: Optional[int] = None
    fantasy_points: Optional[int] = None
    supercoach_points: Optional[int] = None

    @classmethod
    def query(
        cls,
        team: str = None,
        season: int = None,
        round: str = None,
        player: str = None,
        opponent: str = None,
        date_from: dt.date = None,
        date_to: dt.date = None,
    ) -> list["MVPlayerStats"]:
        """
        Query player stats with flexible filters.

        Args:
            team      : exact team name (e.g. "Collingwood")
            season    : filter by season year
            round     : filter by round (e.g. "1", "QF")
            player    : partial match on player_name (e.g. "Daicos")
            opponent  : filter by opponent team
            date_from : earliest match_date (inclusive)
            date_to   : latest match_date (inclusive)

        Returns:
            list[MVPlayerStats]
        """
        stmt = select(cls)
        if team:
            stmt = stmt.where(cls.team == team)
        if season:
            stmt = stmt.where(cls.season == season)
        if round:
            stmt = stmt.where(cls.round == str(round))
        if player:
            stmt = stmt.where(col(cls.player_name).contains(player))
        if opponent:
            stmt = stmt.where(cls.opponent == opponent)
        if date_from:
            stmt = stmt.where(cls.match_date >= date_from)
        if date_to:
            stmt = stmt.where(cls.match_date <= date_to)
        stmt = stmt.order_by(cls.season, cls.round, cls.game_id, cls.team, cls.player_name)

        with Session(engine) as session:
            return list(session.exec(stmt).all())


# ---------------------------------------------------------------------------
#  MVTeamStats — materialized view (read-only, team-level aggregated stats)
#
#  One row per team per game. All player stats summed to team totals.
#  Maps to mv_team_stats table created by tackleiq.views.
#  Refresh with: from tackleiq.views import refresh_views; refresh_views()
# ---------------------------------------------------------------------------

class MVTeamStats(SQLModel, table=True):
    __tablename__ = "mv_team_stats"

    game_id: int = Field(primary_key=True)
    team: str = Field(primary_key=True)

    # match context
    season: int
    round: str
    match_date: Optional[dt.date] = None
    venue: Optional[str] = None
    attendance: Optional[int] = None
    home_team: str
    away_team: str
    home_score: Optional[int] = None
    away_score: Optional[int] = None

    # team context
    home_away: str
    opponent: str
    team_score: Optional[int] = None
    opponent_score: Optional[int] = None
    margin: Optional[int] = None
    result: Optional[str] = None  # W / L / D

    players_used: int

    # aggregated core stats
    kicks: Optional[int] = None
    marks: Optional[int] = None
    handballs: Optional[int] = None
    disposals: Optional[int] = None
    goals: Optional[int] = None
    behinds: Optional[int] = None
    hit_outs: Optional[int] = None
    tackles: Optional[int] = None
    rebounds: Optional[int] = None
    inside_fifties: Optional[int] = None
    clearances: Optional[int] = None
    clangers: Optional[int] = None
    frees_for: Optional[int] = None
    frees_against: Optional[int] = None

    # aggregated advanced stats
    contested_possessions: Optional[int] = None
    uncontested_possessions: Optional[int] = None
    contested_marks: Optional[int] = None
    marks_inside_fifty: Optional[int] = None
    one_percenters: Optional[int] = None
    bounces: Optional[int] = None
    goal_assists: Optional[int] = None

    # derived
    score_from_stats: Optional[int] = None
    kick_percentage: Optional[float] = None
    contested_percentage: Optional[float] = None

    # fantasy totals
    fantasy_points: Optional[int] = None
    supercoach_points: Optional[int] = None

    @classmethod
    def query(
        cls,
        team: str = None,
        season: int = None,
        round: str = None,
        opponent: str = None,
        date_from: dt.date = None,
        date_to: dt.date = None,
        result: str = None,
    ) -> list["MVTeamStats"]:
        """
        Query team stats with flexible filters.

        Args:
            team      : exact team name (e.g. "Collingwood")
            season    : filter by season year
            round     : filter by round (e.g. "1", "QF")
            opponent  : filter by opponent team
            date_from : earliest match_date (inclusive)
            date_to   : latest match_date (inclusive)
            result    : filter by result ("W", "L", "D")

        Returns:
            list[MVTeamStats]

        Examples:
            # Collingwood's 2024 season
            MVTeamStats.query(team="Collingwood", season=2024)

            # All games in a date range
            MVTeamStats.query(date_from=date(2024,4,1), date_to=date(2024,6,30))

            # Head-to-head
            MVTeamStats.query(team="Carlton", opponent="Collingwood")

            # All wins for a team
            MVTeamStats.query(team="Sydney", season=2024, result="W")
        """
        stmt = select(cls)
        if team:
            stmt = stmt.where(cls.team == team)
        if season:
            stmt = stmt.where(cls.season == season)
        if round:
            stmt = stmt.where(cls.round == str(round))
        if opponent:
            stmt = stmt.where(cls.opponent == opponent)
        if date_from:
            stmt = stmt.where(cls.match_date >= date_from)
        if date_to:
            stmt = stmt.where(cls.match_date <= date_to)
        if result:
            stmt = stmt.where(cls.result == result.upper())
        stmt = stmt.order_by(cls.season, cls.round, cls.game_id, cls.team)

        with Session(engine) as session:
            return list(session.exec(stmt).all())

    @classmethod
    def for_team(cls, team: str, season: int = None) -> list["MVTeamStats"]:
        """Shorthand: get all games for a team, optionally filtered by season."""
        return cls.query(team=team, season=season)

    @classmethod
    def head_to_head(cls, team1: str, team2: str, season: int = None) -> list["MVTeamStats"]:
        """Get all matchups between two teams (returns both sides)."""
        stmt = select(cls).where(
            ((cls.team == team1) & (cls.opponent == team2)) |
            ((cls.team == team2) & (cls.opponent == team1))
        )
        if season:
            stmt = stmt.where(cls.season == season)
        stmt = stmt.order_by(cls.season, cls.round, cls.game_id, cls.team)

        with Session(engine) as session:
            return list(session.exec(stmt).all())

    @classmethod
    def season_summary(cls, team: str, season: int) -> dict:
        """
        Get a summary dict of a team's season: W/L/D record, avg stats.

        Returns:
            dict with keys: team, season, played, wins, losses, draws,
                  avg_disposals, avg_kicks, avg_marks, avg_tackles, avg_inside_fifties,
                  total_goals, total_behinds, avg_margin
        """
        games = cls.query(team=team, season=season)
        if not games:
            return {}

        wins = sum(1 for g in games if g.result == "W")
        losses = sum(1 for g in games if g.result == "L")
        draws = sum(1 for g in games if g.result == "D")
        n = len(games)

        def avg(attr):
            vals = [getattr(g, attr) for g in games if getattr(g, attr) is not None]
            return round(sum(vals) / len(vals), 1) if vals else 0

        def total(attr):
            return sum(getattr(g, attr) or 0 for g in games)

        return {
            "team": team,
            "season": season,
            "played": n,
            "wins": wins,
            "losses": losses,
            "draws": draws,
            "win_pct": round(wins / n * 100, 1) if n else 0,
            "avg_disposals": avg("disposals"),
            "avg_kicks": avg("kicks"),
            "avg_marks": avg("marks"),
            "avg_tackles": avg("tackles"),
            "avg_inside_fifties": avg("inside_fifties"),
            "avg_clearances": avg("clearances"),
            "total_goals": total("goals"),
            "total_behinds": total("behinds"),
            "avg_margin": avg("margin"),
        }


# ---------------------------------------------------------------------------
#  MVTeamDifferential — plus/minus and % diff for every stat per game
#
#  One row per team per game. Shows how the team compared to the opponent
#  in absolute terms (pm_*) and percentage terms (pct_*).
#  Maps to mv_team_differential table created by tackleiq.views.
# ---------------------------------------------------------------------------

class MVTeamDifferential(SQLModel, table=True):
    __tablename__ = "mv_team_differential"

    game_id: int = Field(primary_key=True)
    team: str = Field(primary_key=True)

    # match context
    season: int
    round: str
    match_date: Optional[dt.date] = None
    venue: Optional[str] = None
    attendance: Optional[int] = None
    opponent: str
    home_away: str
    result: Optional[str] = None

    # scores
    team_score: Optional[int] = None
    opponent_score: Optional[int] = None
    margin: Optional[int] = None

    # team totals
    kicks: Optional[int] = None
    marks: Optional[int] = None
    handballs: Optional[int] = None
    disposals: Optional[int] = None
    goals: Optional[int] = None
    behinds: Optional[int] = None
    hit_outs: Optional[int] = None
    tackles: Optional[int] = None
    rebounds: Optional[int] = None
    inside_fifties: Optional[int] = None
    clearances: Optional[int] = None
    clangers: Optional[int] = None
    frees_for: Optional[int] = None
    frees_against: Optional[int] = None
    contested_possessions: Optional[int] = None
    uncontested_possessions: Optional[int] = None
    contested_marks: Optional[int] = None
    marks_inside_fifty: Optional[int] = None
    one_percenters: Optional[int] = None
    bounces: Optional[int] = None
    goal_assists: Optional[int] = None

    # opponent totals
    opp_kicks: Optional[int] = None
    opp_marks: Optional[int] = None
    opp_handballs: Optional[int] = None
    opp_disposals: Optional[int] = None
    opp_goals: Optional[int] = None
    opp_behinds: Optional[int] = None
    opp_hit_outs: Optional[int] = None
    opp_tackles: Optional[int] = None
    opp_rebounds: Optional[int] = None
    opp_inside_fifties: Optional[int] = None
    opp_clearances: Optional[int] = None
    opp_clangers: Optional[int] = None
    opp_frees_for: Optional[int] = None
    opp_frees_against: Optional[int] = None
    opp_contested_possessions: Optional[int] = None
    opp_uncontested_possessions: Optional[int] = None
    opp_contested_marks: Optional[int] = None
    opp_marks_inside_fifty: Optional[int] = None
    opp_one_percenters: Optional[int] = None
    opp_bounces: Optional[int] = None
    opp_goal_assists: Optional[int] = None

    # plus/minus (absolute: team - opponent)
    pm_kicks: Optional[int] = None
    pm_marks: Optional[int] = None
    pm_handballs: Optional[int] = None
    pm_disposals: Optional[int] = None
    pm_goals: Optional[int] = None
    pm_behinds: Optional[int] = None
    pm_hit_outs: Optional[int] = None
    pm_tackles: Optional[int] = None
    pm_rebounds: Optional[int] = None
    pm_inside_fifties: Optional[int] = None
    pm_clearances: Optional[int] = None
    pm_clangers: Optional[int] = None
    pm_frees_for: Optional[int] = None
    pm_frees_against: Optional[int] = None
    pm_contested_possessions: Optional[int] = None
    pm_uncontested_possessions: Optional[int] = None
    pm_contested_marks: Optional[int] = None
    pm_marks_inside_fifty: Optional[int] = None
    pm_one_percenters: Optional[int] = None
    pm_bounces: Optional[int] = None
    pm_goal_assists: Optional[int] = None

    # percentage difference (positive = team % advantage)
    pct_kicks: Optional[float] = None
    pct_marks: Optional[float] = None
    pct_handballs: Optional[float] = None
    pct_disposals: Optional[float] = None
    pct_goals: Optional[float] = None
    pct_behinds: Optional[float] = None
    pct_hit_outs: Optional[float] = None
    pct_tackles: Optional[float] = None
    pct_rebounds: Optional[float] = None
    pct_inside_fifties: Optional[float] = None
    pct_clearances: Optional[float] = None
    pct_clangers: Optional[float] = None
    pct_frees_for: Optional[float] = None
    pct_frees_against: Optional[float] = None
    pct_contested_possessions: Optional[float] = None
    pct_uncontested_possessions: Optional[float] = None
    pct_contested_marks: Optional[float] = None
    pct_marks_inside_fifty: Optional[float] = None
    pct_one_percenters: Optional[float] = None
    pct_bounces: Optional[float] = None
    pct_goal_assists: Optional[float] = None

    # fantasy +/-
    fantasy_points: Optional[int] = None
    opp_fantasy_points: Optional[int] = None
    pm_fantasy_points: Optional[int] = None
    pct_fantasy_points: Optional[float] = None
    supercoach_points: Optional[int] = None
    opp_supercoach_points: Optional[int] = None
    pm_supercoach_points: Optional[int] = None
    pct_supercoach_points: Optional[float] = None

    @classmethod
    def stat_columns(cls) -> list[str]:
        """Return the list of base stat names (without pm_/pct_ prefix)."""
        return [
            "kicks", "marks", "handballs", "disposals", "goals", "behinds",
            "hit_outs", "tackles", "rebounds", "inside_fifties", "clearances",
            "clangers", "frees_for", "frees_against", "contested_possessions",
            "uncontested_possessions", "contested_marks", "marks_inside_fifty",
            "one_percenters", "bounces", "goal_assists",
        ]

    @classmethod
    def query(
        cls,
        team: str = None,
        season: int = None,
        round: str = None,
        opponent: str = None,
        date_from: dt.date = None,
        date_to: dt.date = None,
        result: str = None,
    ) -> list["MVTeamDifferential"]:
        """
        Query team differential stats with flexible filters.

        Examples:
            # Where did Collingwood dominate in 2024?
            MVTeamDifferential.query(team="Collingwood", season=2024, result="W")

            # How did Carlton fare against Collingwood?
            MVTeamDifferential.query(team="Carlton", opponent="Collingwood")
        """
        stmt = select(cls)
        if team:
            stmt = stmt.where(cls.team == team)
        if season:
            stmt = stmt.where(cls.season == season)
        if round:
            stmt = stmt.where(cls.round == str(round))
        if opponent:
            stmt = stmt.where(cls.opponent == opponent)
        if date_from:
            stmt = stmt.where(cls.match_date >= date_from)
        if date_to:
            stmt = stmt.where(cls.match_date <= date_to)
        if result:
            stmt = stmt.where(cls.result == result.upper())
        stmt = stmt.order_by(cls.season, cls.round, cls.game_id, cls.team)

        with Session(engine) as session:
            return list(session.exec(stmt).all())

    @classmethod
    def season_avg_differential(cls, team: str, season: int) -> dict:
        """
        Average +/- and % diff across all games in a season.

        Returns dict with avg_pm_* and avg_pct_* for each stat.
        """
        games = cls.query(team=team, season=season)
        if not games:
            return {}

        n = len(games)
        result = {"team": team, "season": season, "games": n}

        for stat in cls.stat_columns():
            pm_vals = [getattr(g, f"pm_{stat}") for g in games if getattr(g, f"pm_{stat}") is not None]
            pct_vals = [getattr(g, f"pct_{stat}") for g in games if getattr(g, f"pct_{stat}") is not None]
            result[f"avg_pm_{stat}"] = round(sum(pm_vals) / len(pm_vals), 1) if pm_vals else 0
            result[f"avg_pct_{stat}"] = round(sum(pct_vals) / len(pct_vals), 1) if pct_vals else 0

        return result
