"""
The Odds API -- fetch multi-bookmaker AFL odds via REST API.

Source: https://the-odds-api.com/
Sport key: aussierules_afl

Provides:
    - Head-to-head (h2h / moneyline) from 10+ bookmakers
    - Spreads (handicap/line)
    - Totals (over/under)
    - Both pre-game and live odds

Free tier: 500 requests/month.
Set THE_ODDS_API_KEY environment variable.

Usage:
    from afl_odds.odds_api import OddsApiFetcher

    fetcher = OddsApiFetcher()
    events = fetcher.fetch_odds()                  # current/upcoming games
    events = fetcher.fetch_odds(markets=["h2h", "spreads", "totals"])
    records = fetcher.to_odds_records(events)       # convert to OddsRecord list
    fetcher.ingest()                                # fetch and ingest into database
"""

import os
import logging
from datetime import datetime, timezone

import requests

from afl_odds.team_mapping import normalise_team

logger = logging.getLogger(__name__)

BASE_URL = "https://api.the-odds-api.com/v4"
SPORT_KEY = "aussierules_afl"

# Bookmaker key -> display name
BOOKMAKER_NAMES = {
    "sportsbet": "sportsbet",
    "tab": "tab",
    "unibet": "unibet",
    "ladbrokes_au": "ladbrokes",
    "neds": "neds",
    "pointsbetau": "pointsbet",
    "betfair_ex_au": "betfair_exchange",
    "betright": "betright",
    "betr_au": "betr",
    "topsport": "topsport",
    "bluebet": "bluebet",
    "playup": "playup",
    "bet365_au": "bet365",
    "pinnacle": "pinnacle",
    "williamhill": "williamhill",
    "betclic": "betclic",
    "betsson": "betsson",
}


class OddsApiFetcher:
    """Fetch AFL odds from The Odds API."""

    def __init__(self, api_key: str = None):
        self.api_key = api_key or os.environ.get("THE_ODDS_API_KEY", "")
        if not self.api_key:
            logger.warning(
                "THE_ODDS_API_KEY not set. Set it via environment variable "
                "or pass api_key to the constructor. "
                "Get a free key at https://the-odds-api.com/"
            )

    def fetch_odds(
        self,
        markets: list[str] = None,
        regions: str = "au",
        odds_format: str = "decimal",
    ) -> list[dict]:
        """
        Fetch current/upcoming AFL odds from The Odds API.

        Args:
            markets: list of market types. Options: "h2h", "spreads", "totals"
            regions: bookmaker region filter (au, us, eu, uk)
            odds_format: "decimal" or "american"

        Returns:
            list of event dicts from the API
        """
        if not self.api_key:
            raise RuntimeError("THE_ODDS_API_KEY not set")

        markets = markets or ["h2h", "spreads", "totals"]

        params = {
            "apiKey": self.api_key,
            "regions": regions,
            "markets": ",".join(markets),
            "oddsFormat": odds_format,
        }

        url = f"{BASE_URL}/sports/{SPORT_KEY}/odds"
        logger.info(f"Fetching odds from {url} (markets={markets}, regions={regions})")

        resp = requests.get(url, params=params, timeout=30)
        resp.raise_for_status()

        events = resp.json()

        # Log API usage from headers
        remaining = resp.headers.get("x-requests-remaining", "?")
        used = resp.headers.get("x-requests-used", "?")
        logger.info(
            f"Got {len(events)} events. API usage: {used} used, {remaining} remaining"
        )

        return events

    def fetch_scores(self) -> list[dict]:
        """Fetch recent AFL scores/results."""
        if not self.api_key:
            raise RuntimeError("THE_ODDS_API_KEY not set")

        params = {
            "apiKey": self.api_key,
            "daysFrom": 3,
        }

        url = f"{BASE_URL}/sports/{SPORT_KEY}/scores"
        resp = requests.get(url, params=params, timeout=30)
        resp.raise_for_status()
        return resp.json()

    def parse(self, events: list[dict]) -> list[dict]:
        """
        Parse API response into normalised odds records.

        Args:
            events: list of event dicts from fetch_odds()

        Returns:
            list of dicts ready for OddsRecord creation
        """
        records = []
        now = datetime.now(timezone.utc)

        for event in events:
            try:
                home_team_raw = event.get("home_team", "")
                away_team_raw = event.get("away_team", "")

                try:
                    home_team = normalise_team(home_team_raw)
                    away_team = normalise_team(away_team_raw)
                except ValueError:
                    logger.debug(f"Team mapping failed: {home_team_raw} vs {away_team_raw}")
                    continue

                # Parse commence time
                commence = event.get("commence_time", "")
                match_date = None
                if commence:
                    try:
                        ct = datetime.fromisoformat(commence.replace("Z", "+00:00"))
                        match_date = ct.date()
                    except ValueError:
                        pass

                season = match_date.year if match_date else datetime.now().year

                base = {
                    "season": season,
                    "round": "",  # API doesn't provide round number
                    "match_date": match_date,
                    "home_team": home_team,
                    "away_team": away_team,
                    "source": "odds_api",
                    "captured_at": now,
                    "is_opening": False,
                    "is_closing": False,
                }

                # Parse each bookmaker's odds
                for bookmaker_data in event.get("bookmakers", []):
                    bookie_key = bookmaker_data.get("key", "unknown")
                    bookie_name = BOOKMAKER_NAMES.get(bookie_key, bookie_key)

                    for market_data in bookmaker_data.get("markets", []):
                        market_key = market_data.get("key", "")
                        outcomes = market_data.get("outcomes", [])

                        rec = self._parse_market(
                            base, bookie_name, market_key, outcomes,
                            home_team, away_team
                        )
                        if rec:
                            records.append(rec)

            except Exception as e:
                logger.debug(f"Skipping event: {e}")
                continue

        logger.info(f"Parsed {len(records):,} odds records from {len(events)} events")
        return records

    def _parse_market(
        self,
        base: dict,
        bookmaker: str,
        market_key: str,
        outcomes: list[dict],
        home_team: str,
        away_team: str,
    ) -> dict | None:
        """Parse a single market's outcomes into an odds record dict."""

        outcome_map = {}
        for o in outcomes:
            name = o.get("name", "")
            price = o.get("price")
            point = o.get("point")
            outcome_map[name] = {"price": price, "point": point}

        if market_key == "h2h":
            home_data = self._find_outcome(outcome_map, home_team)
            away_data = self._find_outcome(outcome_map, away_team)
            draw_data = outcome_map.get("Draw", {})

            if not home_data.get("price") or not away_data.get("price"):
                return None

            hp = home_data["price"]
            ap = away_data["price"]
            return {
                **base,
                "bookmaker": bookmaker,
                "market": "h2h",
                "home_price": hp,
                "away_price": ap,
                "draw_price": draw_data.get("price"),
                "home_implied_prob": round(1 / hp, 4) if hp > 0 else None,
                "away_implied_prob": round(1 / ap, 4) if ap > 0 else None,
            }

        elif market_key == "spreads":
            home_data = self._find_outcome(outcome_map, home_team)
            away_data = self._find_outcome(outcome_map, away_team)

            if not home_data.get("price"):
                return None

            return {
                **base,
                "bookmaker": bookmaker,
                "market": "spread",
                "line": home_data.get("point"),
                "home_line_price": home_data.get("price"),
                "away_line_price": away_data.get("price"),
            }

        elif market_key == "totals":
            over_data = outcome_map.get("Over", {})
            under_data = outcome_map.get("Under", {})

            if not over_data.get("price"):
                return None

            return {
                **base,
                "bookmaker": bookmaker,
                "market": "total",
                "total_line": over_data.get("point"),
                "over_price": over_data.get("price"),
                "under_price": under_data.get("price"),
            }

        return None

    def _find_outcome(self, outcome_map: dict, team: str) -> dict:
        """Find an outcome by team name, handling different name formats."""
        # Direct match
        if team in outcome_map:
            return outcome_map[team]

        # Try normalising all outcome names
        for name, data in outcome_map.items():
            try:
                if normalise_team(name) == team:
                    return data
            except ValueError:
                continue

        return {}

    def to_bookmaker_odds(self, events: list[dict]) -> list:
        """Parse API events and return list of BookmakerOdds model instances."""
        from afl_odds.models import BookmakerOdds

        parsed = self.parse(events)
        return [BookmakerOdds(**d) for d in parsed]

    # Keep old name for backward compatibility
    to_odds_records = to_bookmaker_odds

    def ingest(self, events: list[dict] = None, link_games: bool = True) -> int:
        """
        Fetch (if needed) and ingest odds into the database.

        Args:
            events: pre-fetched API events, or None to fetch fresh
            link_games: attempt to match odds to existing Game records

        Returns:
            number of records ingested
        """
        from sqlmodel import Session, select
        from tackleiq.db import engine, create_db
        from tackleiq.models import Game
        from afl_odds.models import BookmakerOdds

        create_db()

        if events is None:
            events = self.fetch_odds()

        parsed = self.parse(events)

        if not parsed:
            logger.warning("No odds records parsed")
            return 0

        with Session(engine) as session:
            game_lookup = {}
            if link_games:
                games = session.exec(select(Game)).all()
                for g in games:
                    game_lookup[(g.season, g.home_team, g.away_team)] = g.id

            count = 0
            for d in parsed:
                if link_games:
                    d["game_id"] = game_lookup.get(
                        (d["season"], d["home_team"], d["away_team"])
                    )
                session.add(BookmakerOdds(**d))
                count += 1

            session.commit()

        logger.info(f"Ingested {count:,} BookmakerOdds records from The Odds API")
        return count

    def check_quota(self) -> dict:
        """Check remaining API quota without using a request."""
        if not self.api_key:
            return {"error": "API key not set"}

        # Use the sports list endpoint (cheapest call)
        resp = requests.get(
            f"{BASE_URL}/sports",
            params={"apiKey": self.api_key},
            timeout=10,
        )
        return {
            "requests_used": resp.headers.get("x-requests-used"),
            "requests_remaining": resp.headers.get("x-requests-remaining"),
        }


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)

    fetcher = OddsApiFetcher()

    if fetcher.api_key:
        print("Checking API quota...")
        quota = fetcher.check_quota()
        print(f"  Used: {quota.get('requests_used')}")
        print(f"  Remaining: {quota.get('requests_remaining')}")

        print("\nFetching AFL odds...")
        events = fetcher.fetch_odds()
        print(f"Events: {len(events)}")

        records = fetcher.parse(events)
        print(f"Records: {len(records)}")
        if records:
            print(f"Sample: {records[0]}")
    else:
        print("Set THE_ODDS_API_KEY to test this module.")
        print("Get a free key at https://the-odds-api.com/")
