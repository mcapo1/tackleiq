"""
Deploy TackleIQ Prefect flows to the Prefect server.

Usage:
    # Deploy all flows (starts a long-running serve process)
    python prefect_flows/deploy.py

    # Deploy only the daily update
    python prefect_flows/deploy.py --daily

    # Deploy only the backfill flow (no schedule)
    python prefect_flows/deploy.py --backfill

    # Custom cron schedule
    python prefect_flows/deploy.py --cron "0 10 * * 2"

Prerequisites:
    1. Install prefect: pip install prefect
    2. Start the Prefect server: prefect server start
    3. Run this script to deploy flows
"""

import argparse
import sys
import os

# Ensure project root is on path
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)
os.chdir(ROOT)

from prefect import serve

from prefect_flows.master_flow import afl_daily_update, afl_multi_season_backfill
from prefect_flows.fantasy_flow import backfill_fantasy_scores_flow


def deploy_all(cron: str = "0 9 * * *"):
    """
    Deploy all flows using prefect serve.

    Default schedule: daily at 9:00 AM.
    During AFL season (March-September), games finish on weekends,
    so a daily morning run ensures data is current by Monday.

    Args:
        cron: cron expression for the daily update schedule.
    """
    print(f"Deploying TackleIQ flows...")
    print(f"  Daily update cron: {cron}")
    print(f"  Working dir: {ROOT}")
    print()

    # Create deployment objects
    daily_deployment = afl_daily_update.to_deployment(
        name="afl-daily-update",
        cron=cron,
        tags=["tackleiq", "daily"],
        description=(
            "Daily AFL data update. Checks for new completed rounds, "
            "fetches player stats from the AFL API, ingests into the "
            "database, and refreshes materialized views."
        ),
    )

    backfill_deployment = afl_multi_season_backfill.to_deployment(
        name="afl-backfill",
        tags=["tackleiq", "backfill"],
        description=(
            "Backfill multiple AFL seasons. Run manually to populate "
            "historical data or recover from data loss. No schedule -- "
            "trigger manually from the Prefect UI or CLI."
        ),
    )

    fantasy_deployment = backfill_fantasy_scores_flow.to_deployment(
        name="afl-fantasy-backfill",
        tags=["tackleiq", "fantasy", "backfill"],
        description=(
            "Backfill SuperCoach scores from FootyWire for all seasons. "
            "Run manually after initial data load. No schedule -- "
            "daily update handles new rounds automatically."
        ),
    )

    print("Deployments created:")
    print(f"  - afl-daily-update      (cron: {cron})")
    print(f"  - afl-backfill          (manual trigger only)")
    print(f"  - afl-fantasy-backfill  (manual trigger only)")
    print()
    print("Starting serve process (Ctrl+C to stop)...")
    print("Open Prefect UI at: http://127.0.0.1:4200")
    print()

    # serve() starts a long-running process that monitors for scheduled runs
    serve(daily_deployment, backfill_deployment, fantasy_deployment)


def deploy_daily_only(cron: str = "0 9 * * *"):
    """Deploy only the daily update flow."""
    print(f"Deploying daily update (cron: {cron})...")
    afl_daily_update.serve(
        name="afl-daily-update",
        cron=cron,
        tags=["tackleiq", "daily"],
    )


def deploy_backfill_only():
    """Deploy only the backfill flow (no schedule, manual trigger)."""
    print("Deploying backfill (manual trigger)...")
    afl_multi_season_backfill.serve(
        name="afl-backfill",
        tags=["tackleiq", "backfill"],
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Deploy TackleIQ Prefect flows",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  python prefect_flows/deploy.py                    # deploy all, daily at 9am
  python prefect_flows/deploy.py --cron "0 6 * * *" # deploy all, daily at 6am
  python prefect_flows/deploy.py --daily             # daily update only
  python prefect_flows/deploy.py --backfill          # backfill only (manual)

Cron examples:
  "0 9 * * *"     -- every day at 9:00 AM
  "0 9 * * 2"     -- every Tuesday at 9:00 AM
  "0 */6 * * *"   -- every 6 hours
  "0 9 * * 1-5"   -- weekdays at 9:00 AM
        """,
    )
    parser.add_argument(
        "--daily",
        action="store_true",
        help="Deploy only the daily update flow",
    )
    parser.add_argument(
        "--backfill",
        action="store_true",
        help="Deploy only the backfill flow (no schedule)",
    )
    parser.add_argument(
        "--cron",
        type=str,
        default="0 9 * * *",
        help="Cron schedule for the daily update (default: '0 9 * * *')",
    )

    args = parser.parse_args()

    if args.daily:
        deploy_daily_only(cron=args.cron)
    elif args.backfill:
        deploy_backfill_only()
    else:
        deploy_all(cron=args.cron)
