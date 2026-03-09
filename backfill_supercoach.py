"""
Backfill SuperCoach scores from FootyWire into PlayerGameStats.

Scrapes FootyWire match pages for SC (SuperCoach) scores per player,
then matches them to existing PlayerGameStats rows and updates the
supercoach_points field.

Usage:
    # All seasons (2012-current)
    python backfill_supercoach.py

    # Specific season
    python backfill_supercoach.py --season 2024

    # Season range
    python backfill_supercoach.py --start 2020 --end 2025

    # With custom DB
    set TACKLEIQ_DB_URL=postgresql://postgres:Python123@localhost:5432/aflalpha
    python backfill_supercoach.py
"""

import os
import sys
import logging
import argparse
from datetime import datetime

import pandas as pd
from sqlmodel import select, Session, func

ROOT = os.path.dirname(os.path.abspath(__file__))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)
os.chdir(ROOT)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger(__name__)


def update_supercoach_scores(df_fantasy: pd.DataFrame, season: int) -> int:
    """
    Update SuperCoach scores in PlayerGameStats from FootyWire data.

    Matches players by name + team + round and updates supercoach_points.
    """
    from tackleiq.db import get_session
    from tackleiq.models import Player, Game, PlayerGameStats

    if df_fantasy.empty or "SC" not in df_fantasy.columns:
        return 0

    updated = 0
    skipped = 0

    with get_session() as session:
        for _, row in df_fantasy.iterrows():
            sc_score = row.get("SC")
            if pd.isna(sc_score):
                continue

            player_name = str(row.get("Player", "")).strip()
            team = str(row.get("Team", "")).strip()
            rnd = str(row.get("Round", "")).strip()

            if not player_name or not rnd:
                continue

            parts = player_name.split()
            if len(parts) < 2:
                continue
            first = parts[0]
            last = " ".join(parts[1:])

            # Find matching PlayerGameStats by name + season + round
            stmt = (
                select(PlayerGameStats)
                .join(Player, Player.id == PlayerGameStats.player_id)
                .join(Game, Game.id == PlayerGameStats.game_id)
                .where(Player.first_name == first)
                .where(Player.last_name == last)
                .where(Game.season == season)
                .where(Game.round == rnd)
            )
            results = session.exec(stmt).all()

            # Fallback: last name + first initial
            if not results and len(first) >= 1:
                stmt2 = (
                    select(PlayerGameStats)
                    .join(Player, Player.id == PlayerGameStats.player_id)
                    .join(Game, Game.id == PlayerGameStats.game_id)
                    .where(Player.last_name == last)
                    .where(Game.season == season)
                    .where(Game.round == rnd)
                )
                candidates = session.exec(stmt2).all()
                results = [
                    c for c in candidates
                    if c.player and c.player.first_name
                    and c.player.first_name[0] == first[0]
                ]

            if len(results) == 1:
                results[0].supercoach_points = int(sc_score)
                updated += 1
            elif len(results) > 1:
                matched = False
                for r in results:
                    if r.playing_for == team:
                        r.supercoach_points = int(sc_score)
                        updated += 1
                        matched = True
                        break
                if not matched:
                    skipped += 1
            else:
                skipped += 1

        session.commit()

    if skipped > 0:
        log.debug(f"  {skipped} players could not be matched")
    return updated


def backfill_season(season: int) -> int:
    """Fetch FootyWire data for one season and update SuperCoach scores."""
    from afldata.fitzroy_python import FitzRoyPython

    fr = FitzRoyPython(data_dir=os.path.join(ROOT, "fitzroy_data"), request_delay=0.3)

    log.info(f"Fetching FootyWire fantasy data for {season}...")
    try:
        df = fr.fetch_footywire_fantasy(season=season)
    except Exception as e:
        log.warning(f"  {season}: FootyWire fetch failed -- {e}")
        return 0

    if df.empty:
        log.info(f"  {season}: no data available")
        return 0

    sc_count = df["SC"].notna().sum() if "SC" in df.columns else 0
    log.info(f"  {season}: {len(df):,} rows, {sc_count:,} with SC scores")

    updated = update_supercoach_scores(df, season)
    log.info(f"  {season}: {updated:,} SuperCoach scores updated")
    return updated


def check_progress():
    """Show current SuperCoach population stats."""
    from tackleiq.db import engine
    from tackleiq.models import PlayerGameStats, Game

    with Session(engine) as session:
        total = session.exec(select(func.count(PlayerGameStats.id))).one()
        with_sc = session.exec(
            select(func.count(PlayerGameStats.id))
            .where(PlayerGameStats.supercoach_points.is_not(None))
            .where(PlayerGameStats.supercoach_points > 0)
        ).one()

        # Per season
        results = session.exec(
            select(
                Game.season,
                func.count(PlayerGameStats.id),
                func.count(PlayerGameStats.supercoach_points),
            )
            .join(Game, Game.id == PlayerGameStats.game_id)
            .group_by(Game.season)
            .order_by(Game.season)
        ).all()

    print(f"\nSuperCoach coverage: {with_sc:,} / {total:,} ({with_sc/total*100:.1f}%)\n")
    print(f"  {'Season':<8} {'Total':>8} {'With SC':>8} {'Coverage':>8}")
    print(f"  {'-'*36}")
    for season, n_total, n_sc in results:
        pct = n_sc / n_total * 100 if n_total else 0
        print(f"  {season:<8} {n_total:>8,} {n_sc:>8,} {pct:>7.1f}%")
    print()


def main():
    parser = argparse.ArgumentParser(description="Backfill SuperCoach scores from FootyWire")
    parser.add_argument("--season", type=int, help="Specific season to backfill")
    parser.add_argument("--start", type=int, default=2012, help="Start season (default: 2012)")
    parser.add_argument("--end", type=int, default=None, help="End season (default: current year)")
    parser.add_argument("--status", action="store_true", help="Just show current coverage")
    parser.add_argument("--refresh-views", action="store_true", help="Refresh MVs after backfill")
    args = parser.parse_args()

    if args.status:
        check_progress()
        return

    if args.season:
        seasons = [args.season]
    else:
        end = args.end or datetime.now().year
        seasons = list(range(args.start, end + 1))

    print(f"{'='*60}")
    print(f"  SuperCoach Backfill -- {len(seasons)} season(s)")
    print(f"{'='*60}")

    import time
    t0 = time.time()
    grand_total = 0

    for season in seasons:
        updated = backfill_season(season)
        grand_total += updated

    elapsed = time.time() - t0

    print(f"\n{'='*60}")
    print(f"  Done: {grand_total:,} SuperCoach scores updated in {elapsed:.0f}s")
    print(f"{'='*60}")

    check_progress()

    if args.refresh_views and grand_total > 0:
        print("Refreshing materialized views...")
        from tackleiq.views import refresh_views
        refresh_views()
        print("Views refreshed.")


if __name__ == "__main__":
    main()
