"""
OddsPortal -- scrape historical multi-bookmaker AFL odds.

Source: https://www.oddsportal.com/aussie-rules/australia/afl/
Provides: opening and closing odds from 30+ bookmakers for H2H, spread, totals.

NOTE: OddsPortal is JavaScript-heavy. Requires Selenium with a headless browser.
      This is a slower source but has the richest historical multi-bookmaker data.

Requirements:
    pip install selenium webdriver-manager

Usage:
    from afl_odds.oddsportal import OddsPortalFetcher

    fetcher = OddsPortalFetcher()
    games = fetcher.fetch_season(2024)
    records = fetcher.parse(games)
    fetcher.ingest(games)
"""

import logging
import time
import re
from datetime import datetime
from pathlib import Path

from afl_odds.team_mapping import normalise_team

logger = logging.getLogger(__name__)

BASE_URL = "https://www.oddsportal.com"
AFL_PATH = "/aussie-rules/australia/afl"


class OddsPortalFetcher:
    """Scrape AFL odds from OddsPortal using Selenium."""

    def __init__(self, data_dir: str = "afl_odds_data", headless: bool = True):
        self.data_dir = Path(data_dir)
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.headless = headless
        self._driver = None

    def _get_driver(self):
        """Create and return a Selenium WebDriver."""
        if self._driver:
            return self._driver

        try:
            from selenium import webdriver
            from selenium.webdriver.chrome.options import Options
            from selenium.webdriver.chrome.service import Service
        except ImportError:
            raise ImportError(
                "selenium required: pip install selenium webdriver-manager"
            )

        try:
            from webdriver_manager.chrome import ChromeDriverManager
            service = Service(ChromeDriverManager().install())
        except ImportError:
            service = None

        options = Options()
        if self.headless:
            options.add_argument("--headless=new")
        options.add_argument("--no-sandbox")
        options.add_argument("--disable-dev-shm-usage")
        options.add_argument("--disable-blink-features=AutomationControlled")
        options.add_argument(
            "user-agent=Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
        )

        if service:
            self._driver = webdriver.Chrome(service=service, options=options)
        else:
            self._driver = webdriver.Chrome(options=options)

        return self._driver

    def close(self):
        """Close the browser."""
        if self._driver:
            self._driver.quit()
            self._driver = None

    def fetch_season(
        self,
        season: int,
        max_pages: int = 20,
        delay: float = 2.0,
    ) -> list[dict]:
        """
        Scrape a full season of AFL odds from OddsPortal.

        Args:
            season: AFL season year
            max_pages: maximum result pages to scrape
            delay: seconds between page loads (be polite)

        Returns:
            list of game dicts with odds from multiple bookmakers
        """
        from selenium.webdriver.common.by import By
        from selenium.webdriver.support.ui import WebDriverWait
        from selenium.webdriver.support import expected_conditions as EC

        driver = self._get_driver()
        games = []

        # Season results page
        season_url = f"{BASE_URL}{AFL_PATH}/results/"
        # OddsPortal uses season format like "afl-2024/" for historical
        if season < datetime.now().year:
            season_url = f"{BASE_URL}{AFL_PATH}-{season}/results/"

        logger.info(f"Scraping OddsPortal: {season_url}")

        for page in range(1, max_pages + 1):
            url = season_url if page == 1 else f"{season_url}#/page/{page}/"

            try:
                driver.get(url)
                time.sleep(delay)

                # Wait for match rows to load
                try:
                    WebDriverWait(driver, 10).until(
                        EC.presence_of_element_located(
                            (By.CSS_SELECTOR, "[class*='eventRow']")
                        )
                    )
                except Exception:
                    logger.info(f"No more results on page {page}")
                    break

                # Parse match rows
                page_games = self._parse_results_page(driver, season)
                if not page_games:
                    logger.info(f"No games found on page {page}, stopping")
                    break

                games.extend(page_games)
                logger.info(f"Page {page}: {len(page_games)} games (total: {len(games)})")

            except Exception as e:
                logger.warning(f"Error on page {page}: {e}")
                break

        logger.info(f"Scraped {len(games)} games for season {season}")
        return games

    def _parse_results_page(self, driver, season: int) -> list[dict]:
        """Parse a single results page for game data and odds."""
        from selenium.webdriver.common.by import By

        games = []

        try:
            rows = driver.find_elements(By.CSS_SELECTOR, "[class*='eventRow']")

            for row in rows:
                try:
                    # Extract team names
                    participants = row.find_elements(By.CSS_SELECTOR, "[class*='participant']")
                    if len(participants) < 2:
                        continue

                    home_raw = participants[0].text.strip()
                    away_raw = participants[1].text.strip()

                    try:
                        home_team = normalise_team(home_raw)
                        away_team = normalise_team(away_raw)
                    except ValueError:
                        continue

                    # Extract odds
                    odds_elements = row.find_elements(By.CSS_SELECTOR, "[class*='odds']")
                    odds_values = []
                    for el in odds_elements:
                        try:
                            val = float(el.text.strip())
                            odds_values.append(val)
                        except (ValueError, AttributeError):
                            continue

                    # Extract date/time
                    date_el = row.find_elements(By.CSS_SELECTOR, "[class*='date']")
                    match_date = None
                    if date_el:
                        try:
                            date_text = date_el[0].text.strip()
                            match_date = self._parse_date(date_text, season)
                        except Exception:
                            pass

                    # Extract score
                    score_el = row.find_elements(By.CSS_SELECTOR, "[class*='score']")
                    score_text = score_el[0].text.strip() if score_el else ""

                    game = {
                        "season": season,
                        "match_date": match_date,
                        "home_team": home_team,
                        "away_team": away_team,
                        "score": score_text,
                        "odds": odds_values,
                    }
                    games.append(game)

                except Exception as e:
                    logger.debug(f"Skipping row: {e}")
                    continue

        except Exception as e:
            logger.warning(f"Error parsing page: {e}")

        return games

    def _parse_date(self, text: str, season: int):
        """Parse a date string from OddsPortal."""
        for fmt in ["%d %b %Y", "%d %B %Y", "%d/%m/%Y", "%d-%m-%Y"]:
            try:
                return datetime.strptime(text, fmt).date()
            except ValueError:
                continue

        # Try with season year appended
        for fmt in ["%d %b", "%d %B"]:
            try:
                d = datetime.strptime(text, fmt).date()
                return d.replace(year=season)
            except ValueError:
                continue

        return None

    def parse(self, games: list[dict]) -> list[dict]:
        """
        Convert scraped game data into normalised odds records.

        Args:
            games: list of game dicts from fetch_season()

        Returns:
            list of dicts ready for OddsRecord creation
        """
        records = []

        for game in games:
            odds = game.get("odds", [])
            if len(odds) < 2:
                continue

            base = {
                "season": game["season"],
                "round": "",
                "match_date": game.get("match_date"),
                "home_team": game["home_team"],
                "away_team": game["away_team"],
                "source": "oddsportal",
                "bookmaker": "oddsportal_consensus",
                "market": "h2h",
                "is_closing": True,
                "is_opening": False,
            }

            home_price = odds[0]
            away_price = odds[1] if len(odds) >= 2 else None
            draw_price = odds[2] if len(odds) >= 3 else None

            if home_price and away_price and home_price > 0 and away_price > 0:
                records.append({
                    **base,
                    "home_price": home_price,
                    "away_price": away_price,
                    "draw_price": draw_price,
                    "home_implied_prob": round(1 / home_price, 4),
                    "away_implied_prob": round(1 / away_price, 4),
                })

        logger.info(f"Parsed {len(records):,} records from {len(games)} games")
        return records

    def ingest(self, games: list[dict] = None, season: int = None, link_games: bool = True) -> int:
        """Scrape (if needed) and ingest OddsPortal data into the database."""
        from sqlmodel import Session, select
        from tackleiq.db import engine, create_db
        from tackleiq.models import Game
        from afl_odds.models import BookmakerOdds

        create_db()

        if games is None:
            if season is None:
                season = datetime.now().year
            games = self.fetch_season(season)

        parsed = self.parse(games)

        if not parsed:
            logger.warning("No OddsPortal records parsed")
            return 0

        with Session(engine) as session:
            game_lookup = {}
            if link_games:
                db_games = session.exec(select(Game)).all()
                for g in db_games:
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

        logger.info(f"Ingested {count:,} BookmakerOdds records from OddsPortal")
        return count

    def __del__(self):
        self.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)

    print("OddsPortal scraper requires Selenium + Chrome.")
    print("Install: pip install selenium webdriver-manager")
    print()

    try:
        fetcher = OddsPortalFetcher()
        games = fetcher.fetch_season(2024, max_pages=2)
        print(f"Scraped {len(games)} games")
        if games:
            print(f"Sample: {games[0]}")

        records = fetcher.parse(games)
        print(f"Records: {len(records)}")
        fetcher.close()
    except ImportError as e:
        print(f"Missing dependency: {e}")
    except Exception as e:
        print(f"Error: {e}")
