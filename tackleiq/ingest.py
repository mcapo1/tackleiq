"""
Ingest AFL player/game data into the normalized Player / Game / PlayerGameStats schema.

Accepts data from any source (AFLTables, Fryzigg, Footywire) -- column names
are auto-detected and normalized before ingestion.

Usage:
    python -m tackleiq.ingest afl_2025.csv
    python -m tackleiq.ingest afl_2025.csv afl_2026.csv

Programmatic:
    from tackleiq.ingest import ingest_dataframe
    ingest_dataframe(df)   # accepts any pandas DataFrame
"""

import sys
import math
from datetime import date, timedelta, datetime

import pandas as pd
from sqlmodel import select

from tackleiq.db import create_db, get_session
from tackleiq.models import Player, Game, PlayerGameStats


# ---------------------------------------------------------------------------
#  Column mapping: Fryzigg snake_case -> internal canonical names
#  AFLTables dot-notation is used as the canonical format.
# ---------------------------------------------------------------------------

FRYZIGG_TO_CANONICAL = {
    # identity
    "player_first_name": "First.name",
    "player_last_name": "Surname",
    "player_id": "ID",
    "player_team": "Playing.for",
    "guernsey_number": "Jumper.No.",
    "player_dob": "DOB",
    "player_position": "Position",
    # match context
    "season": "Season",
    "round": "Round",
    "match_date": "Date",
    "match_local_time": "Local.start.time",
    "venue_name": "Venue",
    "match_attendance": "Attendance",
    "match_home_team": "Home.team",
    "match_away_team": "Away.team",
    "match_home_team_score": "Home.score",
    "match_away_team_score": "Away.score",
    "match_home_team_goals": "Home.goals",
    "match_home_team_behinds": "Home.behinds",
    "match_away_team_goals": "Away.goals",
    "match_away_team_behinds": "Away.behinds",
    # core stats
    "kicks": "Kicks",
    "marks": "Marks",
    "handballs": "Handballs",
    "disposals": "Disposals",
    "goals": "Goals",
    "behinds": "Behinds",
    "hitouts": "Hit.Outs",
    "tackles": "Tackles",
    "rebounds": "Rebounds",
    "inside_fifties": "Inside.50s",
    "clearances": "Clearances",
    "clangers": "Clangers",
    "free_kicks_for": "Frees.For",
    "free_kicks_against": "Frees.Against",
    "brownlow_votes": "Brownlow.Votes",
    # advanced
    "contested_possessions": "Contested.Possessions",
    "uncontested_possessions": "Uncontested.Possessions",
    "contested_marks": "Contested.Marks",
    "marks_inside_fifty": "Marks.Inside.50",
    "one_percenters": "One.Percenters",
    "bounces": "Bounces",
    "goal_assists": "Goal.Assists",
    "time_on_ground_percentage": "Time.on.Ground",
    # fantasy scores
    "supercoach_score": "SC",
    "supercoach_points": "SC",
}


# ---------------------------------------------------------------------------
#  Team name normalization: all sources -> canonical AFLTables names
# ---------------------------------------------------------------------------

TEAM_NAME_MAP = {
    # AFL API -> AFLTables canonical
    "Adelaide Crows": "Adelaide",
    "Brisbane Lions": "Brisbane Lions",
    "Carlton": "Carlton",
    "Collingwood": "Collingwood",
    "Essendon": "Essendon",
    "Fremantle": "Fremantle",
    "GWS GIANTS": "Greater Western Sydney",
    "GWS Giants": "Greater Western Sydney",
    "Geelong Cats": "Geelong",
    "Gold Coast SUNS": "Gold Coast",
    "Gold Coast Suns": "Gold Coast",
    "Hawthorn": "Hawthorn",
    "Melbourne": "Melbourne",
    "North Melbourne": "North Melbourne",
    "Port Adelaide": "Port Adelaide",
    "Richmond": "Richmond",
    "St Kilda": "St Kilda",
    "Sydney Swans": "Sydney",
    "West Coast Eagles": "West Coast",
    "Western Bulldogs": "Western Bulldogs",
    # Indigenous round names
    "Kuwarna": "Adelaide",
    "Yartapuulti": "Port Adelaide",
    "Narrm": "Melbourne",
    "Euro-Yroke": "St Kilda",
    "Walyalup": "Fremantle",
    "Waalitj Marawar": "West Coast",
}


def _normalize_team(name: str) -> str:
    """Map team name to canonical AFLTables format."""
    if not name or not isinstance(name, str):
        return name
    return TEAM_NAME_MAP.get(name.strip(), name.strip())


def _detect_source(columns: list[str]) -> str:
    """Detect whether a DataFrame uses AFLTables or Fryzigg column names."""
    col_set = set(columns)
    if "First.name" in col_set or "Surname" in col_set:
        return "afltables"
    if "player_first_name" in col_set or "player_last_name" in col_set:
        return "fryzigg"
    # Check for other fryzigg-style names
    if "venue_name" in col_set or "match_home_team" in col_set:
        return "fryzigg"
    return "afltables"  # default


def normalize_columns(df: pd.DataFrame) -> pd.DataFrame:
    """Normalize column names and team names to canonical format."""
    source = _detect_source(list(df.columns))

    if source == "fryzigg":
        rename_map = {k: v for k, v in FRYZIGG_TO_CANONICAL.items() if k in df.columns}
        df = df.rename(columns=rename_map)
        print(f"  Source detected: Fryzigg ({len(rename_map)} columns mapped)")

        # Fryzigg date is ISO string, not R numeric -- normalize for _parse_date
        if "Date" in df.columns:
            df["_date_is_iso"] = True
    else:
        print(f"  Source detected: AFLTables")

    # Normalize team names across all sources
    for col in ("Home.team", "Away.team", "Playing.for", "Team"):
        if col in df.columns:
            df[col] = df[col].apply(lambda x: _normalize_team(x) if isinstance(x, str) else x)

    # Detect ISO dates (AFL API sends ISO timestamps, not R numeric)
    if "Date" in df.columns and not df["Date"].empty:
        sample = str(df["Date"].iloc[0])
        if "T" in sample or (len(sample) >= 10 and "-" in sample[:5]):
            df["_date_is_iso"] = True

    return df


# ---------------------------------------------------------------------------
#  Safe type helpers
# ---------------------------------------------------------------------------

def _safe_int(val) -> int | None:
    if val is None or (isinstance(val, float) and math.isnan(val)):
        return None
    try:
        return int(val)
    except (ValueError, TypeError):
        return None


def _safe_float(val) -> float | None:
    if val is None or (isinstance(val, float) and math.isnan(val)):
        return None
    try:
        return float(val)
    except (ValueError, TypeError):
        return None


def _safe_str(val) -> str | None:
    if val is None or (isinstance(val, float) and math.isnan(val)):
        return None
    s = str(val).strip()
    return s if s and s.lower() != "nan" else None


def _parse_date(val, is_iso: bool = False) -> date | None:
    """Parse a date from either R numeric (days since 1970-01-01) or ISO string."""
    if is_iso:
        s = _safe_str(val)
        if not s:
            return None
        try:
            return datetime.fromisoformat(s.replace("Z", "+00:00")).date()
        except (ValueError, TypeError):
            # Try other common formats
            for fmt in ("%Y-%m-%d", "%d/%m/%Y", "%Y-%m-%d %H:%M:%S"):
                try:
                    return datetime.strptime(s[:19], fmt).date()
                except ValueError:
                    continue
            return None

    num = _safe_float(val)
    if num is None:
        return None
    try:
        return date(1970, 1, 1) + timedelta(days=int(num))
    except (ValueError, OverflowError):
        return None


def _parse_dob(val) -> date | None:
    s = _safe_str(val)
    if not s:
        return None
    # Try AFLTables format: "20-Sep-1993"
    try:
        return datetime.strptime(s, "%d-%b-%Y").date()
    except ValueError:
        pass
    # Try ISO format (Fryzigg): "1993-09-20" or "1993-09-20T00:00:00"
    try:
        return datetime.fromisoformat(s.replace("Z", "+00:00")).date()
    except (ValueError, TypeError):
        pass
    # Try other common formats
    for fmt in ("%Y-%m-%d", "%d/%m/%Y"):
        try:
            return datetime.strptime(s[:10], fmt).date()
        except ValueError:
            continue
    return None


def _normalize_name(name: str) -> str:
    """Normalize a player name for matching across sources.

    Handles: apostrophes (O'Brien vs OBrien), hyphens, accents.
    """
    import unicodedata
    s = name.strip().lower()
    # Remove apostrophes, hyphens, periods
    s = s.replace("'", "").replace("\u2019", "").replace("-", "").replace(".", "")
    # Normalize unicode (accented chars)
    s = unicodedata.normalize("NFKD", s).encode("ascii", "ignore").decode("ascii")
    return s


def _game_key(row) -> tuple:
    """Unique key for a game: (season, round, home_team, away_team)."""
    return (int(row["Season"]), str(row["Round"]), str(row["Home.team"]), str(row["Away.team"]))


# ---------------------------------------------------------------------------
#  Main ingestion
# ---------------------------------------------------------------------------

def ingest_dataframe(df: pd.DataFrame):
    """Ingest a DataFrame (from any source) into the database."""
    df = normalize_columns(df)

    is_iso = "_date_is_iso" in df.columns

    create_db()

    with get_session() as session:
        # -- build lookup caches for upsert --
        id_cache: dict[str, Player] = {}      # afltables_id (str) -> Player
        name_cache: dict[tuple, Player] = {}   # (first_lower, last_lower) -> Player
        game_cache: dict[tuple, Game] = {}     # (season, round, home, away) -> Game
        stats_cache: set[tuple] = set()        # (player_id, game_id) for dedup

        # load existing players into both caches
        for p in session.exec(select(Player)):
            if p.afltables_id is not None:
                id_cache[str(p.afltables_id)] = p
            name_key = (_normalize_name(p.first_name), _normalize_name(p.last_name))
            name_cache[name_key] = p

        # load existing games
        for g in session.exec(select(Game)):
            key = (g.season, g.round, g.home_team, g.away_team)
            game_cache[key] = g

        # load existing stats keys for dedup
        for s in session.exec(select(PlayerGameStats.player_id, PlayerGameStats.game_id)):
            stats_cache.add((s[0], s[1]))

        new_players = 0
        new_games = 0
        new_stats = 0
        skipped_stats = 0

        for _, row in df.iterrows():
            # ── Player ──
            raw_id = _safe_str(row.get("ID"))
            first_name = str(row.get("First.name", "")).strip()
            last_name = str(row.get("Surname", "")).strip()
            name_key = (_normalize_name(first_name), _normalize_name(last_name))

            player = None

            # Try 1: match by source ID
            if raw_id and raw_id in id_cache:
                player = id_cache[raw_id]

            # Try 2: match by normalized name (handles O'Brien vs OBrien)
            if player is None and name_key in name_cache:
                player = name_cache[name_key]
                # If this player didn't have an ID from this source, add it
                if raw_id and player.afltables_id is None:
                    player.afltables_id = raw_id
                    id_cache[raw_id] = player

            # Try 3: fuzzy first name match (Mitch vs Mitchell, Tom vs Thomas)
            #   Match by last_name + first 4 chars of first_name
            if player is None and len(name_key[0]) >= 4:
                prefix = name_key[0][:4]
                for (fn, ln), p in name_cache.items():
                    if ln == name_key[1] and fn[:4] == prefix:
                        player = p
                        name_cache[name_key] = p  # cache this variant
                        break

            # Try 4: new player
            if player is None:
                player = Player(
                    afltables_id=raw_id,
                    first_name=first_name,
                    last_name=last_name,
                    dob=_parse_dob(row.get("DOB")),
                    url=_safe_str(row.get("url")),
                )
                session.add(player)
                session.flush()  # get the id
                if raw_id:
                    id_cache[raw_id] = player
                name_cache[name_key] = player
                new_players += 1

            # ── Game ──
            gkey = _game_key(row)
            if gkey in game_cache:
                game = game_cache[gkey]
            else:
                game = Game(
                    season=int(row["Season"]),
                    round=str(row["Round"]),
                    match_date=_parse_date(row.get("Date"), is_iso=is_iso),
                    local_start_time=_safe_int(row.get("Local.start.time")),
                    venue=_safe_str(row.get("Venue")),
                    attendance=_safe_int(row.get("Attendance")),
                    home_team=str(row["Home.team"]),
                    away_team=str(row["Away.team"]),
                    home_score=_safe_int(row.get("Home.score")),
                    away_score=_safe_int(row.get("Away.score")),
                    # Quarter-by-quarter (only in AFLTables data)
                    hq1_goals=_safe_int(row.get("HQ1G")),
                    hq1_behinds=_safe_int(row.get("HQ1B")),
                    hq1_points=_safe_int(row.get("HQ1P")),
                    hq2_goals=_safe_int(row.get("HQ2G")),
                    hq2_behinds=_safe_int(row.get("HQ2B")),
                    hq2_points=_safe_int(row.get("HQ2P")),
                    hq3_goals=_safe_int(row.get("HQ3G")),
                    hq3_behinds=_safe_int(row.get("HQ3B")),
                    hq3_points=_safe_int(row.get("HQ3P")),
                    hq4_goals=_safe_int(row.get("HQ4G")),
                    hq4_behinds=_safe_int(row.get("HQ4B")),
                    hq4_points=_safe_int(row.get("HQ4P")),
                    hqet_goals=_safe_int(row.get("HQETG")),
                    hqet_behinds=_safe_int(row.get("HQETB")),
                    hqet_points=_safe_int(row.get("HQETP")),
                    aq1_goals=_safe_int(row.get("AQ1G")),
                    aq1_behinds=_safe_int(row.get("AQ1B")),
                    aq1_points=_safe_int(row.get("AQ1P")),
                    aq2_goals=_safe_int(row.get("AQ2G")),
                    aq2_behinds=_safe_int(row.get("AQ2B")),
                    aq2_points=_safe_int(row.get("AQ2P")),
                    aq3_goals=_safe_int(row.get("AQ3G")),
                    aq3_behinds=_safe_int(row.get("AQ3B")),
                    aq3_points=_safe_int(row.get("AQ3P")),
                    aq4_goals=_safe_int(row.get("AQ4G")),
                    aq4_behinds=_safe_int(row.get("AQ4B")),
                    aq4_points=_safe_int(row.get("AQ4P")),
                    aqet_goals=_safe_int(row.get("AQETG")),
                    aqet_behinds=_safe_int(row.get("AQETB")),
                    aqet_points=_safe_int(row.get("AQETP")),
                    umpire_1=_safe_str(row.get("Umpire.1")),
                    umpire_2=_safe_str(row.get("Umpire.2")),
                    umpire_3=_safe_str(row.get("Umpire.3")),
                    umpire_4=_safe_str(row.get("Umpire.4")),
                )
                session.add(game)
                session.flush()
                game_cache[gkey] = game
                new_games += 1

            # ── PlayerGameStats ──
            stats_key = (player.id, game.id)
            if stats_key in stats_cache:
                skipped_stats += 1
                continue

            stats = PlayerGameStats(
                player_id=player.id,
                game_id=game.id,
                playing_for=str(row.get("Playing.for", row.get("Team", ""))),
                jumper_number=_safe_int(row.get("Jumper.No.")),
                home_away=_safe_str(row.get("Home.Away")),
                substitute=_safe_str(row.get("Substitute")),
                age=_safe_float(row.get("Age")),
                career_games=_safe_int(row.get("Career.Games")),
                kicks=_safe_int(row.get("Kicks")),
                marks=_safe_int(row.get("Marks")),
                handballs=_safe_int(row.get("Handballs")),
                disposals=_safe_int(row.get("Disposals")),
                goals=_safe_int(row.get("Goals")),
                behinds=_safe_int(row.get("Behinds")),
                hit_outs=_safe_int(row.get("Hit.Outs")),
                tackles=_safe_int(row.get("Tackles")),
                rebounds=_safe_int(row.get("Rebounds")),
                inside_fifties=_safe_int(row.get("Inside.50s")),
                clearances=_safe_int(row.get("Clearances")),
                clangers=_safe_int(row.get("Clangers")),
                frees_for=_safe_int(row.get("Frees.For")),
                frees_against=_safe_int(row.get("Frees.Against")),
                brownlow_votes=_safe_int(row.get("Brownlow.Votes")),
                contested_possessions=_safe_int(row.get("Contested.Possessions")),
                uncontested_possessions=_safe_int(row.get("Uncontested.Possessions")),
                contested_marks=_safe_int(row.get("Contested.Marks")),
                marks_inside_fifty=_safe_int(row.get("Marks.Inside.50")),
                one_percenters=_safe_int(row.get("One.Percenters")),
                bounces=_safe_int(row.get("Bounces")),
                goal_assists=_safe_int(row.get("Goal.Assists")),
                time_on_ground=_safe_int(row.get("Time.on.Ground")),
                supercoach_points=_safe_int(row.get("SC")),
            )
            session.add(stats)
            stats_cache.add(stats_key)
            new_stats += 1

        session.commit()
        print(f"  Inserted: {new_players} players, {new_games} games, {new_stats:,} stat lines")
        if skipped_stats:
            print(f"  Skipped:  {skipped_stats:,} duplicate stat lines")


def ingest_csv(path: str):
    """Read a CSV file and ingest it."""
    print(f"Reading {path}...")
    df = pd.read_csv(path, low_memory=False)
    print(f"  {len(df):,} rows, {len(df.columns)} columns")
    ingest_dataframe(df)


if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("Usage: python -m tackleiq.ingest <csv_file> [csv_file ...]")
        sys.exit(1)

    for csv_path in sys.argv[1:]:
        ingest_csv(csv_path)

    print("\nDone.")
