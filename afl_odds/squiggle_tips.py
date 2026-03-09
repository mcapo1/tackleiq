"""
Squiggle API -- fetch model predictions/tips for AFL matches.

Source: https://api.squiggle.com.au/
Not bookmaker odds, but model-generated probabilities and predicted margins
from multiple computer models. Useful as a benchmark against bookmaker odds.

Free, no authentication required.

Usage:
    from afl_odds.squiggle_tips import SquiggleTipsFetcher

    fetcher = SquiggleTipsFetcher()
    tips = fetcher.fetch_tips(season=2024)
    records = fetcher.parse(tips)
    fetcher.ingest(tips)
"""

import logging
import time
from datetime import datetime

import requests

from afl_odds.team_mapping import normalise_team

logger = logging.getLogger(__name__)

API_BASE = "https://api.squiggle.com.au"


class SquiggleTipsFetcher:
    """Fetch AFL model predictions from Squiggle API."""

    def __init__(self, request_delay: float = 1.0):
        self.request_delay = request_delay
        self._last_request = 0.0

    def _get(self, endpoint: str, params: dict = None) -> dict:
        """Make a rate-limited GET request to Squiggle API."""
        elapsed = time.time() - self._last_request
        if elapsed < self.request_delay:
            time.sleep(self.request_delay - elapsed)

        url = f"{API_BASE}/{endpoint}"
        headers = {"User-Agent": "TackleIQ AFL Analytics (research)"}
        resp = requests.get(url, params=params, headers=headers, timeout=30)
        self._last_request = time.time()
        resp.raise_for_status()
        return resp.json()

    def fetch_tips(
        self,
        season: int = None,
        round_number: int = None,
        source: str = None,
    ) -> list[dict]:
        """
        Fetch model tips/predictions from Squiggle.

        Each tip includes: predicted winner, confidence %, predicted margin,
        model source name, and the actual game details.

        Args:
            season: AFL season year (default: current year)
            round_number: specific round, or None for all rounds
            source: specific model source ID, or None for all models

        Returns:
            list of tip dicts from the API
        """
        params = {}
        if season:
            params["year"] = season
        if round_number:
            params["round"] = round_number
        if source:
            params["source"] = source

        data = self._get("", params={"q": "tips", **params})
        tips = data.get("tips", [])
        logger.info(f"Fetched {len(tips)} tips from Squiggle")
        return tips

    def fetch_sources(self) -> list[dict]:
        """Fetch list of available prediction models/sources."""
        data = self._get("", params={"q": "sources"})
        return data.get("sources", [])

    def parse(self, tips: list[dict]) -> list[dict]:
        """
        Parse Squiggle tips into normalised odds records.

        Squiggle tips have confidence percentages which we convert to
        implied decimal odds for consistency with bookmaker data.

        Args:
            tips: list of tip dicts from fetch_tips()

        Returns:
            list of dicts ready for OddsRecord creation
        """
        records = []

        for tip in tips:
            try:
                home_raw = tip.get("hteam", "")
                away_raw = tip.get("ateam", "")

                try:
                    home_team = normalise_team(home_raw)
                    away_team = normalise_team(away_raw)
                except ValueError:
                    continue

                season = tip.get("year")
                round_val = str(tip.get("round", "")).strip()
                match_date = None
                if tip.get("date"):
                    try:
                        match_date = datetime.fromisoformat(
                            tip["date"].replace("Z", "+00:00")
                        ).date()
                    except (ValueError, AttributeError):
                        pass

                # Model info
                source_name = tip.get("sourceid", tip.get("source", "squiggle"))
                confidence = tip.get("confidence")  # 0-100
                tip_team = tip.get("tip", "")       # predicted winner team name
                margin = tip.get("margin")           # predicted margin

                # Convert confidence to implied probability and decimal odds
                home_prob = None
                away_prob = None
                home_price = None
                away_price = None

                if confidence is not None:
                    conf = float(confidence) / 100.0
                    try:
                        tip_canonical = normalise_team(tip_team)
                    except ValueError:
                        tip_canonical = ""

                    if tip_canonical == home_team:
                        home_prob = round(conf, 4)
                        away_prob = round(1 - conf, 4)
                    elif tip_canonical == away_team:
                        away_prob = round(conf, 4)
                        home_prob = round(1 - conf, 4)

                    if home_prob and home_prob > 0:
                        home_price = round(1 / home_prob, 3)
                    if away_prob and away_prob > 0:
                        away_price = round(1 / away_prob, 3)

                # Determine predicted winner
                predicted_winner = None
                try:
                    predicted_winner = normalise_team(tip_team) if tip_team else None
                except ValueError:
                    pass

                records.append({
                    "season": season,
                    "round": round_val,
                    "match_date": match_date,
                    "home_team": home_team,
                    "away_team": away_team,
                    "source": "squiggle",
                    "model_name": str(source_name),
                    "model_id": str(tip.get("sourceid", "")),
                    "predicted_winner": predicted_winner,
                    "confidence": float(confidence) if confidence is not None else None,
                    "predicted_margin": float(margin) if margin is not None else None,
                    "home_implied_prob": home_prob,
                    "away_implied_prob": away_prob,
                    "home_implied_price": home_price,
                    "away_implied_price": away_price,
                })

            except Exception as e:
                logger.debug(f"Skipping tip: {e}")
                continue

        logger.info(f"Parsed {len(records):,} records from {len(tips)} tips")
        return records

    def to_model_predictions(self, tips: list[dict]) -> list:
        """Parse tips and return list of ModelPrediction model instances."""
        from afl_odds.models import ModelPrediction
        return [ModelPrediction(**d) for d in self.parse(tips)]

    # Keep old name for backward compatibility
    to_odds_records = to_model_predictions

    def ingest(
        self,
        tips: list[dict] = None,
        season: int = None,
        link_games: bool = True,
    ) -> int:
        """Fetch (if needed) and ingest Squiggle tips into the database."""
        from sqlmodel import Session, select
        from tackleiq.db import engine, create_db
        from tackleiq.models import Game
        from afl_odds.models import ModelPrediction

        create_db()

        if tips is None:
            tips = self.fetch_tips(season=season or datetime.now().year)

        parsed = self.parse(tips)

        if not parsed:
            logger.warning("No Squiggle records parsed")
            return 0

        with Session(engine) as session:
            game_lookup = {}
            if link_games:
                games = session.exec(select(Game)).all()
                for g in games:
                    game_lookup[(g.season, g.round, g.home_team, g.away_team)] = g.id
                    game_lookup[(g.season, g.home_team, g.away_team)] = g.id

            count = 0
            for d in parsed:
                if link_games:
                    d["game_id"] = game_lookup.get(
                        (d["season"], d.get("round", ""), d["home_team"], d["away_team"])
                    ) or game_lookup.get(
                        (d["season"], d["home_team"], d["away_team"])
                    )
                session.add(ModelPrediction(**d))
                count += 1

            session.commit()

        logger.info(f"Ingested {count:,} ModelPrediction records from Squiggle")
        return count


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)

    fetcher = SquiggleTipsFetcher()

    # List available models
    print("Available prediction models:")
    sources = fetcher.fetch_sources()
    for s in sources:
        print(f"  {s.get('id')}: {s.get('name')} ({s.get('url', 'N/A')})")

    # Fetch tips for a recent round
    print("\nFetching 2024 Round 1 tips...")
    tips = fetcher.fetch_tips(season=2024, round_number=1)
    print(f"Tips: {len(tips)}")

    records = fetcher.parse(tips)
    print(f"Records: {len(records)}")
    if records:
        print(f"Sample: {records[0]}")
