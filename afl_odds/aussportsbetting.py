"""
AusSportsBetting -- download and parse historical AFL closing odds.

Source: https://www.aussportsbetting.com/data/historical-afl-results-and-odds-data/
Format: Excel (.xlsx) with one row per game, closing odds from multiple bookmakers.

Data includes:
    - Head-to-head closing odds (home/away) from multiple bookmakers
    - Line/spread with bookmaker prices
    - Over/under total with prices
    - Match results and scores

Usage:
    from afl_odds.aussportsbetting import AusSportsBettingFetcher

    fetcher = AusSportsBettingFetcher()
    df = fetcher.download()                    # download and parse Excel
    records = fetcher.to_odds_records(df)       # convert to OddsRecord list
    fetcher.ingest(df)                          # ingest into database
"""

import os
import logging
from datetime import datetime
from pathlib import Path

import pandas as pd
import requests

from afl_odds.team_mapping import normalise_team

logger = logging.getLogger(__name__)

DOWNLOAD_URL = "https://www.aussportsbetting.com/historical_data/afl.xlsx"
ALT_DOWNLOAD_URL = "https://www.aussportsbetting.com/historical_data/afl.csv"

# AusSportsBetting column mapping
# The Excel has columns like: Date, Kick Off, Home Team, Away Team,
# Home Score, Away Score, Home Odds, Away Odds, Home Line, Away Line, etc.
# Bookmaker columns vary but typically include market aggregates.


class AusSportsBettingFetcher:
    """Fetch and parse AusSportsBetting historical AFL odds data."""

    def __init__(self, data_dir: str = "afl_odds_data"):
        self.data_dir = Path(data_dir)
        self.data_dir.mkdir(parents=True, exist_ok=True)

    def download(self, force: bool = False) -> pd.DataFrame:
        """
        Download the AusSportsBetting Excel file and return as DataFrame.

        Args:
            force: re-download even if cached file exists

        Returns:
            pd.DataFrame with raw data from the spreadsheet
        """
        xlsx_path = self.data_dir / "aussportsbetting_afl.xlsx"
        csv_path = self.data_dir / "aussportsbetting_afl.csv"

        if not force and xlsx_path.exists():
            logger.info(f"Using cached file: {xlsx_path}")
            return pd.read_excel(xlsx_path, header=1)

        if not force and csv_path.exists():
            logger.info(f"Using cached file: {csv_path}")
            return pd.read_csv(csv_path)

        # Use a session with browser-like headers to avoid blocks
        session = requests.Session()
        session.headers.update({
            "User-Agent": (
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                "AppleWebKit/537.36 (KHTML, like Gecko) "
                "Chrome/120.0.0.0 Safari/537.36"
            ),
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
            "Accept-Language": "en-US,en;q=0.5",
            "Referer": "https://www.aussportsbetting.com/data/historical-afl-results-and-odds-data/",
        })

        # Try Excel first, fall back to CSV
        for url, path in [(DOWNLOAD_URL, xlsx_path), (ALT_DOWNLOAD_URL, csv_path)]:
            try:
                logger.info(f"Downloading from {url}...")
                resp = session.get(url, timeout=60)
                resp.raise_for_status()

                path.write_bytes(resp.content)
                logger.info(f"Saved to {path} ({len(resp.content):,} bytes)")

                if path.suffix == ".xlsx":
                    return pd.read_excel(path)
                else:
                    return pd.read_csv(path)

            except Exception as e:
                logger.warning(f"Failed to download from {url}: {e}")
                continue

        raise RuntimeError(
            "Could not download AusSportsBetting data. "
            "Download manually from https://www.aussportsbetting.com/"
            "data/historical-afl-results-and-odds-data/ "
            f"and place the file at {xlsx_path} or {csv_path}"
        )

    def parse(self, df: pd.DataFrame) -> list[dict]:
        """
        Parse AusSportsBetting DataFrame into normalised odds records.

        The Excel file has varying column names across versions. This method
        auto-detects the column layout and extracts:
            - H2H odds (home/away)
            - Line/spread odds
            - Over/under total odds

        Returns:
            list of dicts ready for OddsRecord creation
        """
        # Normalise column names
        df.columns = [str(c).strip() for c in df.columns]

        # Auto-detect columns by matching known patterns
        cols = {c.lower(): c for c in df.columns}
        logger.info(f"Columns found: {list(df.columns)}")

        records = []
        for _, row in df.iterrows():
            try:
                base = self._parse_match_info(row, cols)
                if base is None:
                    continue

                # H2H odds
                h2h = self._parse_h2h(row, cols, base)
                if h2h:
                    records.extend(h2h)

                # Spread/line odds
                spread = self._parse_spread(row, cols, base)
                if spread:
                    records.extend(spread)

                # Total (over/under) odds
                total = self._parse_total(row, cols, base)
                if total:
                    records.extend(total)

            except Exception as e:
                logger.debug(f"Skipping row: {e}")
                continue

        logger.info(f"Parsed {len(records):,} odds records from {len(df):,} games")
        return records

    def _parse_match_info(self, row, cols: dict) -> dict | None:
        """Extract common match info from a row."""
        # Find date column
        date_col = self._find_col(cols, ["date", "kick off", "kickoff", "match date"])
        if date_col is None:
            return None

        # Find team columns
        home_col = self._find_col(cols, ["home team", "home_team", "hometeam", "home"])
        away_col = self._find_col(cols, ["away team", "away_team", "awayteam", "away"])
        if home_col is None or away_col is None:
            return None

        raw_home = str(row[home_col]).strip()
        raw_away = str(row[away_col]).strip()
        if not raw_home or not raw_away or raw_home == "nan":
            return None

        try:
            home_team = normalise_team(raw_home)
            away_team = normalise_team(raw_away)
        except ValueError as e:
            logger.debug(f"Team mapping failed: {e}")
            return None

        # Parse date
        match_date = None
        try:
            date_val = row[date_col]
            if isinstance(date_val, datetime):
                match_date = date_val.date()
            elif isinstance(date_val, str):
                for fmt in ("%d-%m-%Y", "%Y-%m-%d", "%d/%m/%Y", "%d-%b-%Y"):
                    try:
                        match_date = datetime.strptime(date_val.strip(), fmt).date()
                        break
                    except ValueError:
                        continue
        except Exception:
            pass

        # Season from date
        season = match_date.year if match_date else None
        if season is None:
            season_col = self._find_col(cols, ["season", "year"])
            if season_col:
                try:
                    season = int(row[season_col])
                except (ValueError, TypeError):
                    return None

        if season is None:
            return None

        # Round
        round_val = None
        round_col = self._find_col(cols, ["round number", "round_number", "round", "rnd"])
        if round_col:
            round_val = str(row[round_col]).strip()

        # Scores
        home_score_col = self._find_col(cols, ["home score", "home_score", "homescore"])
        away_score_col = self._find_col(cols, ["away score", "away_score", "awayscore"])

        # Venue
        venue_col = self._find_col(cols, ["venue", "ground", "stadium"])

        return {
            "season": season,
            "round": round_val or "",
            "match_date": match_date,
            "home_team": home_team,
            "away_team": away_team,
            "venue": str(row[venue_col]).strip() if venue_col and pd.notna(row.get(venue_col)) else None,
            "source": "aussportsbetting",
            "is_closing": True,
            "is_opening": False,
        }

    def _parse_h2h(self, row, cols: dict, base: dict) -> list[dict]:
        """Extract head-to-head odds from a row."""
        records = []

        # Look for named bookmaker H2H columns (e.g., "Bet365 Home", "Sportsbet Away")
        bookmaker_h2h = self._find_bookmaker_pairs(cols, "home", "away")
        for bookie, home_col, away_col in bookmaker_h2h:
            home_price = self._safe_float(row.get(home_col))
            away_price = self._safe_float(row.get(away_col))
            if home_price and away_price:
                rec = {
                    **base,
                    "bookmaker": bookie,
                    "market": "h2h",
                    "home_price": home_price,
                    "away_price": away_price,
                    "home_implied_prob": round(1 / home_price, 4) if home_price > 0 else None,
                    "away_implied_prob": round(1 / away_price, 4) if away_price > 0 else None,
                }
                records.append(rec)

        # Generic H2H columns (e.g., "Home Odds", "Away Odds")
        home_odds_col = self._find_col(cols, ["home odds", "home_odds", "home line close"])
        away_odds_col = self._find_col(cols, ["away odds", "away_odds", "away line close"])
        if home_odds_col and away_odds_col:
            home_price = self._safe_float(row.get(home_odds_col))
            away_price = self._safe_float(row.get(away_odds_col))
            if home_price and away_price:
                rec = {
                    **base,
                    "bookmaker": "market_average",
                    "market": "h2h",
                    "home_price": home_price,
                    "away_price": away_price,
                    "home_implied_prob": round(1 / home_price, 4) if home_price > 0 else None,
                    "away_implied_prob": round(1 / away_price, 4) if away_price > 0 else None,
                }
                records.append(rec)

        return records

    def _parse_spread(self, row, cols: dict, base: dict) -> list[dict]:
        """Extract spread/line odds from a row."""
        records = []

        # Look for line columns
        line_col = self._find_col(cols, [
            "home line", "home_line", "line", "home line close",
            "home spread", "spread",
        ])
        home_line_odds = self._find_col(cols, [
            "home line odds", "home_line_odds", "home line close odds",
            "home spread odds",
        ])
        away_line_odds = self._find_col(cols, [
            "away line odds", "away_line_odds", "away line close odds",
            "away spread odds",
        ])

        if line_col:
            line_val = self._safe_float(row.get(line_col))
            if line_val is not None:
                rec = {
                    **base,
                    "bookmaker": "market_average",
                    "market": "spread",
                    "line": line_val,
                    "home_line_price": self._safe_float(row.get(home_line_odds)) if home_line_odds else None,
                    "away_line_price": self._safe_float(row.get(away_line_odds)) if away_line_odds else None,
                }
                records.append(rec)

        return records

    def _parse_total(self, row, cols: dict, base: dict) -> list[dict]:
        """Extract over/under total odds from a row."""
        records = []

        total_col = self._find_col(cols, [
            "total score", "total_score", "total score close",
            "over under", "over_under", "total", "total line",
        ])
        over_odds = self._find_col(cols, [
            "over odds", "over_odds", "over close odds",
            "total over odds",
        ])
        under_odds = self._find_col(cols, [
            "under odds", "under_odds", "under close odds",
            "total under odds",
        ])

        if total_col:
            total_val = self._safe_float(row.get(total_col))
            if total_val is not None and total_val > 10:  # sanity check
                rec = {
                    **base,
                    "bookmaker": "market_average",
                    "market": "total",
                    "total_line": total_val,
                    "over_price": self._safe_float(row.get(over_odds)) if over_odds else None,
                    "under_price": self._safe_float(row.get(under_odds)) if under_odds else None,
                }
                records.append(rec)

        return records

    def _find_col(self, cols: dict, candidates: list[str]) -> str | None:
        """Find a column by trying multiple name variants (case-insensitive)."""
        for candidate in candidates:
            if candidate.lower() in cols:
                return cols[candidate.lower()]
        return None

    def _find_bookmaker_pairs(
        self, cols: dict, home_suffix: str, away_suffix: str
    ) -> list[tuple[str, str, str]]:
        """
        Find bookmaker-specific column pairs like "Bet365 Home", "Bet365 Away".

        Returns list of (bookmaker_name, home_col, away_col) tuples.
        """
        known_bookmakers = [
            "bet365", "sportsbet", "tab", "unibet", "ladbrokes",
            "neds", "pointsbet", "betfair", "crownbet", "luxbet",
            "centrebet", "pinnacle", "bookmaker",
        ]
        pairs = []

        for bookie in known_bookmakers:
            home_key = f"{bookie} {home_suffix}".lower()
            away_key = f"{bookie} {away_suffix}".lower()
            if home_key in cols and away_key in cols:
                pairs.append((bookie, cols[home_key], cols[away_key]))

        return pairs

    @staticmethod
    def _safe_float(val) -> float | None:
        """Convert a value to float, returning None for invalid/missing."""
        if val is None or (isinstance(val, float) and pd.isna(val)):
            return None
        try:
            f = float(val)
            return f if f > 0 else None
        except (ValueError, TypeError):
            return None

    def to_bookmaker_odds(self, df: pd.DataFrame) -> list:
        """
        Parse DataFrame and return list of BookmakerOdds model instances.

        Returns:
            list[BookmakerOdds]
        """
        from afl_odds.models import BookmakerOdds

        parsed = self.parse(df)
        for d in parsed:
            d.pop("venue", None)
        return [BookmakerOdds(**d) for d in parsed]

    # Keep old name for backward compatibility
    to_odds_records = to_bookmaker_odds

    def ingest(
        self, df: pd.DataFrame = None, link_games: bool = True
    ) -> int:
        """
        Download (if needed), parse, and ingest odds into the database.

        Args:
            df: pre-loaded DataFrame, or None to download
            link_games: attempt to match odds to existing Game records

        Returns:
            number of records ingested
        """
        from sqlmodel import Session, select
        from tackleiq.db import engine, create_db
        from tackleiq.models import Game
        from afl_odds.models import BookmakerOdds

        create_db()

        if df is None:
            df = self.download()

        parsed = self.parse(df)

        if not parsed:
            logger.warning("No odds records parsed")
            return 0

        with Session(engine) as session:
            game_lookup = {}
            if link_games:
                games = session.exec(select(Game)).all()
                for g in games:
                    key = (g.season, g.home_team, g.away_team)
                    game_lookup[key] = g.id
                    game_lookup[(g.season, g.round, g.home_team, g.away_team)] = g.id

            count = 0
            for d in parsed:
                game_id = None
                if link_games:
                    game_id = game_lookup.get(
                        (d["season"], d.get("round", ""), d["home_team"], d["away_team"])
                    ) or game_lookup.get(
                        (d["season"], d["home_team"], d["away_team"])
                    )
                d["game_id"] = game_id

                # Remove venue field (not in BookmakerOdds)
                d.pop("venue", None)

                session.add(BookmakerOdds(**d))
                count += 1

            session.commit()

        logger.info(f"Ingested {count:,} BookmakerOdds records from AusSportsBetting")
        return count


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)

    fetcher = AusSportsBettingFetcher()
    df = fetcher.download()
    print(f"\nDataFrame shape: {df.shape}")
    print(f"Columns: {list(df.columns)}")
    print(f"\nFirst 3 rows:")
    print(df.head(3).to_string())

    records = fetcher.parse(df)
    print(f"\nParsed {len(records):,} odds records")
    if records:
        print(f"Sample record: {records[0]}")
