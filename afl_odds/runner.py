"""
Unified runner -- fetch and ingest odds from all available sources.

Usage:
    # Test all sources (dry run -- parse but don't ingest)
    python -m afl_odds.runner --test

    # Ingest from all available sources
    python -m afl_odds.runner --ingest

    # Specific sources
    python -m afl_odds.runner --ingest --source aussportsbetting
    python -m afl_odds.runner --ingest --source odds_api
    python -m afl_odds.runner --ingest --source betfair
    python -m afl_odds.runner --ingest --source squiggle
    python -m afl_odds.runner --ingest --source oddsportal

    # Specific season for historical sources
    python -m afl_odds.runner --ingest --source squiggle --season 2024
"""

import os
import sys
import argparse
import logging
from datetime import datetime

# Ensure project root is on path
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

logger = logging.getLogger(__name__)


def fetch_aussportsbetting(ingest: bool = False) -> dict:
    """Fetch and optionally ingest AusSportsBetting historical odds."""
    from afl_odds.aussportsbetting import AusSportsBettingFetcher

    fetcher = AusSportsBettingFetcher()
    result = {"source": "aussportsbetting", "status": "ok"}

    try:
        df = fetcher.download()
        result["games"] = len(df)
        result["columns"] = list(df.columns)

        records = fetcher.parse(df)
        result["records"] = len(records)

        if records:
            # Show sample markets
            markets = set(r["market"] for r in records)
            bookmakers = set(r["bookmaker"] for r in records)
            result["markets"] = sorted(markets)
            result["bookmakers"] = sorted(bookmakers)

        if ingest and records:
            count = fetcher.ingest(df)
            result["ingested"] = count

    except Exception as e:
        result["status"] = "error"
        result["error"] = str(e)
        logger.error(f"AusSportsBetting: {e}")

    return result


def fetch_odds_api(ingest: bool = False) -> dict:
    """Fetch and optionally ingest The Odds API data."""
    from afl_odds.odds_api import OddsApiFetcher

    fetcher = OddsApiFetcher()
    result = {"source": "odds_api", "status": "ok"}

    if not fetcher.api_key:
        result["status"] = "skipped"
        result["reason"] = "THE_ODDS_API_KEY not set"
        return result

    try:
        events = fetcher.fetch_odds()
        result["events"] = len(events)

        records = fetcher.parse(events)
        result["records"] = len(records)

        if records:
            bookmakers = set(r["bookmaker"] for r in records)
            markets = set(r["market"] for r in records)
            result["bookmakers"] = sorted(bookmakers)
            result["markets"] = sorted(markets)

        if ingest and records:
            count = fetcher.ingest(events)
            result["ingested"] = count

    except Exception as e:
        result["status"] = "error"
        result["error"] = str(e)
        logger.error(f"The Odds API: {e}")

    return result


def fetch_betfair(ingest: bool = False) -> dict:
    """Fetch and optionally ingest Betfair data (Hub CSV or live API)."""
    from afl_odds.betfair_client import BetfairFetcher

    fetcher = BetfairFetcher()
    result = {"source": "betfair", "status": "ok"}

    try:
        # Try Hub data first (no credentials needed)
        df = fetcher.fetch_hub_data(dataset="match_odds")
        if not df.empty:
            result["match_odds_rows"] = len(df)
            records = fetcher.parse_hub_data(df)
            result["match_odds_records"] = len(records)

            # Also parse All Markets (spreads + totals)
            df_all = fetcher.fetch_hub_data(dataset="all_markets")
            if not df_all.empty:
                result["all_markets_rows"] = len(df_all)
                all_records = fetcher.parse_hub_all_markets(df_all)
                result["all_markets_records"] = len(all_records)
                markets = set(r["market"] for r in all_records)
                result["all_markets_types"] = sorted(markets)
                records.extend(all_records)

            result["records"] = len(records)

            if ingest:
                count = fetcher.ingest(include_all_markets=True)
                result["ingested"] = count
        else:
            result["match_odds_rows"] = 0

        # Try live API if credentials available
        if fetcher.has_credentials:
            try:
                fetcher.login()
                markets = fetcher.fetch_afl_markets()
                result["live_markets"] = len(markets)

                live_records = fetcher.parse(markets)
                result["live_records"] = len(live_records)
            except Exception as e:
                result["live_error"] = str(e)
        else:
            result["live_status"] = "skipped (no credentials)"

    except Exception as e:
        result["status"] = "error"
        result["error"] = str(e)
        logger.error(f"Betfair: {e}")

    return result


def fetch_squiggle(season: int = None, ingest: bool = False) -> dict:
    """Fetch and optionally ingest Squiggle model predictions."""
    from afl_odds.squiggle_tips import SquiggleTipsFetcher

    fetcher = SquiggleTipsFetcher()
    season = season or datetime.now().year
    result = {"source": "squiggle", "status": "ok", "season": season}

    try:
        tips = fetcher.fetch_tips(season=season)
        result["tips"] = len(tips)

        records = fetcher.parse(tips)
        result["records"] = len(records)

        if records:
            models = set(r["bookmaker"] for r in records)
            result["models"] = sorted(models)

        if ingest and records:
            count = fetcher.ingest(tips)
            result["ingested"] = count

    except Exception as e:
        result["status"] = "error"
        result["error"] = str(e)
        logger.error(f"Squiggle: {e}")

    return result


def fetch_oddsportal(season: int = None, ingest: bool = False) -> dict:
    """Fetch and optionally ingest OddsPortal data."""
    result = {"source": "oddsportal", "status": "ok"}

    try:
        from afl_odds.oddsportal import OddsPortalFetcher
    except ImportError:
        result["status"] = "skipped"
        result["reason"] = "selenium not installed"
        return result

    season = season or datetime.now().year
    result["season"] = season

    try:
        fetcher = OddsPortalFetcher()
        games = fetcher.fetch_season(season, max_pages=3)
        result["games"] = len(games)

        records = fetcher.parse(games)
        result["records"] = len(records)

        if ingest and records:
            count = fetcher.ingest(games)
            result["ingested"] = count

        fetcher.close()

    except Exception as e:
        result["status"] = "error"
        result["error"] = str(e)
        logger.error(f"OddsPortal: {e}")

    return result


def run_all(
    ingest: bool = False,
    sources: list[str] = None,
    season: int = None,
) -> dict:
    """
    Run all (or selected) odds fetchers.

    Args:
        ingest: if True, write to database; if False, just parse and report
        sources: list of source names to run, or None for all
        season: season year for historical sources

    Returns:
        dict of source -> result
    """
    all_sources = {
        "aussportsbetting": lambda: fetch_aussportsbetting(ingest),
        "odds_api": lambda: fetch_odds_api(ingest),
        "betfair": lambda: fetch_betfair(ingest),
        "squiggle": lambda: fetch_squiggle(season, ingest),
        "oddsportal": lambda: fetch_oddsportal(season, ingest),
    }

    if sources:
        to_run = {k: v for k, v in all_sources.items() if k in sources}
    else:
        to_run = all_sources

    results = {}
    for name, func in to_run.items():
        print(f"\n{'='*60}")
        print(f"  {name.upper()}")
        print(f"{'='*60}")
        results[name] = func()
        _print_result(results[name])

    # Summary
    print(f"\n{'='*60}")
    print("  SUMMARY")
    print(f"{'='*60}")
    total_records = 0
    total_ingested = 0
    for name, res in results.items():
        status = res.get("status", "unknown")
        records = res.get("records", 0)
        ingested = res.get("ingested", 0)
        total_records += records
        total_ingested += ingested
        marker = "OK" if status == "ok" else status.upper()
        print(f"  [{marker:>7}] {name:<20} {records:>8,} records", end="")
        if ingested:
            print(f"  ({ingested:,} ingested)")
        else:
            print()

    print(f"\n  Total: {total_records:,} records", end="")
    if total_ingested:
        print(f" ({total_ingested:,} ingested)")
    else:
        print()

    return results


def _print_result(result: dict):
    """Pretty-print a source result."""
    for key, val in result.items():
        if key == "columns":
            print(f"  {key}: {len(val)} columns")
        elif isinstance(val, list) and len(val) > 10:
            print(f"  {key}: {val[:5]} ... ({len(val)} total)")
        else:
            print(f"  {key}: {val}")


def main():
    """CLI entry point."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(name)s %(levelname)s %(message)s",
    )

    parser = argparse.ArgumentParser(description="AFL Odds Runner")
    parser.add_argument(
        "--test", action="store_true",
        help="Test mode: fetch and parse but don't ingest",
    )
    parser.add_argument(
        "--ingest", action="store_true",
        help="Ingest parsed records into the database",
    )
    parser.add_argument(
        "--source", type=str, action="append",
        help="Specific source(s) to run (can repeat). "
             "Options: aussportsbetting, odds_api, betfair, squiggle, oddsportal",
    )
    parser.add_argument(
        "--season", type=int, default=None,
        help="Season year for historical sources",
    )

    args = parser.parse_args()

    if not args.test and not args.ingest:
        args.test = True  # default to test mode

    run_all(
        ingest=args.ingest,
        sources=args.source,
        season=args.season,
    )


if __name__ == "__main__":
    main()
