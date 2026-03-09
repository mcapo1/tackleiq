"""
Betfair -- fetch AFL exchange odds via betfairlightweight and historical CSV data.

Two data paths:
    1. Live API: real-time exchange back/lay prices via betfairlightweight
    2. Historical CSV: Betfair Datascientists Hub published data files

Requirements for Live API:
    pip install betfairlightweight
    Set environment variables:
        BETFAIR_USERNAME
        BETFAIR_PASSWORD
        BETFAIR_APP_KEY
        BETFAIR_CERT_PATH (directory containing client-2048.crt and client-2048.key)

Usage:
    from afl_odds.betfair_client import BetfairFetcher

    # Live exchange odds (requires Betfair account + API certs)
    fetcher = BetfairFetcher()
    fetcher.login()
    markets = fetcher.fetch_afl_markets()
    records = fetcher.parse(markets)

    # Historical CSV data (no account needed)
    fetcher = BetfairFetcher()
    df = fetcher.fetch_hub_data(season=2024)
    records = fetcher.parse_hub_data(df)
"""

import os
import logging
from datetime import datetime, timezone, timedelta
from pathlib import Path

import pandas as pd
import requests

from afl_odds.team_mapping import normalise_team

logger = logging.getLogger(__name__)

# Betfair Datascientists Hub URLs
HUB_BASE = "https://betfair-datascientists.github.io"

# AFL competition ID on Betfair
AFL_COMPETITION_ID = "11897292"

# Event type ID for Australian Rules
AUSSIE_RULES_EVENT_TYPE_ID = "61420"


class BetfairFetcher:
    """Fetch AFL odds from Betfair exchange and historical data."""

    def __init__(
        self,
        username: str = None,
        password: str = None,
        app_key: str = None,
        cert_path: str = None,
        data_dir: str = "afl_odds_data",
    ):
        self.username = username or os.environ.get("BETFAIR_USERNAME", "")
        self.password = password or os.environ.get("BETFAIR_PASSWORD", "")
        self.app_key = app_key or os.environ.get("BETFAIR_APP_KEY", "")
        self.cert_path = cert_path or os.environ.get("BETFAIR_CERT_PATH", "")
        self.data_dir = Path(data_dir)
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self._client = None

    @property
    def has_credentials(self) -> bool:
        """Check if Betfair API credentials are configured."""
        return bool(self.username and self.password and self.app_key)

    def login(self):
        """
        Authenticate with Betfair API using betfairlightweight.

        Raises ImportError if betfairlightweight is not installed.
        """
        try:
            import betfairlightweight
        except ImportError:
            raise ImportError(
                "betfairlightweight required: pip install betfairlightweight"
            )

        if not self.has_credentials:
            raise RuntimeError(
                "Betfair credentials not set. Set BETFAIR_USERNAME, "
                "BETFAIR_PASSWORD, BETFAIR_APP_KEY environment variables."
            )

        certs = self.cert_path or None
        self._client = betfairlightweight.APIClient(
            username=self.username,
            password=self.password,
            app_key=self.app_key,
            certs=certs,
        )
        self._client.login()
        logger.info("Betfair login successful")

    def fetch_afl_markets(self, days_ahead: int = 7) -> list[dict]:
        """
        Fetch current AFL match odds markets from Betfair exchange.

        Args:
            days_ahead: how many days ahead to look for markets

        Returns:
            list of market dicts with prices
        """
        if not self._client:
            raise RuntimeError("Not logged in. Call login() first.")

        import betfairlightweight.filters as filters

        # Find AFL markets
        market_filter = filters.market_filter(
            event_type_ids=[AUSSIE_RULES_EVENT_TYPE_ID],
            market_type_codes=["MATCH_ODDS", "ASIAN_HANDICAP", "OVER_UNDER_GOALS"],
            market_start_time={
                "from": datetime.now(timezone.utc).isoformat(),
                "to": (datetime.now(timezone.utc) + timedelta(days=days_ahead)).isoformat(),
            },
        )

        market_catalogues = self._client.betting.list_market_catalogue(
            filter=market_filter,
            max_results=100,
            market_projection=[
                "RUNNER_DESCRIPTION",
                "MARKET_START_TIME",
                "EVENT",
                "COMPETITION",
                "MARKET_DESCRIPTION",
            ],
        )

        if not market_catalogues:
            logger.info("No AFL markets found on Betfair")
            return []

        # Get prices for each market
        market_ids = [mc.market_id for mc in market_catalogues]
        price_filter = filters.price_projection(
            price_data=["EX_BEST_OFFERS", "EX_TRADED"],
        )

        market_books = self._client.betting.list_market_book(
            market_ids=market_ids,
            price_projection=price_filter,
        )

        # Combine catalogue info with prices
        catalogue_map = {mc.market_id: mc for mc in market_catalogues}
        results = []

        for book in market_books:
            catalogue = catalogue_map.get(book.market_id)
            if not catalogue:
                continue

            result = {
                "market_id": book.market_id,
                "market_type": catalogue.description.market_type if catalogue.description else "",
                "event_name": catalogue.event.name if catalogue.event else "",
                "start_time": catalogue.market_start_time,
                "total_matched": book.total_matched,
                "runners": [],
            }

            runner_map = {}
            if catalogue.runners:
                runner_map = {r.selection_id: r for r in catalogue.runners}

            for runner in book.runners:
                cat_runner = runner_map.get(runner.selection_id)
                runner_name = cat_runner.runner_name if cat_runner else f"Runner {runner.selection_id}"

                best_back = runner.ex.available_to_back[0].price if runner.ex.available_to_back else None
                best_lay = runner.ex.available_to_lay[0].price if runner.ex.available_to_lay else None
                back_size = runner.ex.available_to_back[0].size if runner.ex.available_to_back else None
                last_traded = runner.last_price_traded

                result["runners"].append({
                    "selection_id": runner.selection_id,
                    "name": runner_name,
                    "best_back": best_back,
                    "best_lay": best_lay,
                    "back_size": back_size,
                    "last_traded": last_traded,
                })

            results.append(result)

        logger.info(f"Fetched {len(results)} Betfair AFL markets")
        return results

    def parse(self, markets: list[dict]) -> list[dict]:
        """
        Parse Betfair market data into normalised odds records.

        Args:
            markets: list of market dicts from fetch_afl_markets()

        Returns:
            list of dicts ready for OddsRecord creation
        """
        records = []
        now = datetime.now(timezone.utc)

        for market in markets:
            try:
                event_name = market.get("event_name", "")
                market_type = market.get("market_type", "")
                start_time = market.get("start_time")
                runners = market.get("runners", [])

                # Parse team names from event name (e.g., "Collingwood v Carlton")
                teams = self._parse_event_teams(event_name)
                if not teams:
                    continue
                home_team, away_team = teams

                match_date = start_time.date() if start_time else None
                season = match_date.year if match_date else datetime.now().year

                base = {
                    "season": season,
                    "round": "",
                    "match_date": match_date,
                    "home_team": home_team,
                    "away_team": away_team,
                    "snapshot": "live",
                    "is_opening": False,
                    "is_closing": False,
                    "total_matched_volume": market.get("total_matched"),
                }

                if market_type == "MATCH_ODDS" and len(runners) >= 2:
                    home_runner = self._find_runner(runners, home_team)
                    away_runner = self._find_runner(runners, away_team)

                    if home_runner and away_runner:
                        hb = home_runner.get("best_back")
                        ab = away_runner.get("best_back")
                        records.append({
                            **base,
                            "market": "h2h",
                            "home_back": hb,
                            "home_lay": home_runner.get("best_lay"),
                            "away_back": ab,
                            "away_lay": away_runner.get("best_lay"),
                            "home_implied_prob": round(1 / hb, 4) if hb and hb > 0 else None,
                            "away_implied_prob": round(1 / ab, 4) if ab and ab > 0 else None,
                        })

            except Exception as e:
                logger.debug(f"Skipping Betfair market: {e}")
                continue

        logger.info(f"Parsed {len(records):,} records from {len(markets)} Betfair markets")
        return records

    def _parse_event_teams(self, event_name: str) -> tuple[str, str] | None:
        """Parse 'Home Team v Away Team' from Betfair event name."""
        for sep in [" v ", " vs ", " V "]:
            if sep in event_name:
                parts = event_name.split(sep, 1)
                if len(parts) == 2:
                    try:
                        home = normalise_team(parts[0].strip())
                        away = normalise_team(parts[1].strip())
                        return (home, away)
                    except ValueError:
                        continue
        return None

    def _find_runner(self, runners: list[dict], team: str) -> dict | None:
        """Find a runner by team name."""
        for r in runners:
            try:
                if normalise_team(r.get("name", "")) == team:
                    return r
            except ValueError:
                continue
        return None

    # -----------------------------------------------------------------------
    #  Historical CSV data from Betfair Datascientists Hub
    # -----------------------------------------------------------------------

    def fetch_hub_data(
        self,
        season: int = None,
        dataset: str = "match_odds",
    ) -> pd.DataFrame:
        """
        Fetch published AFL data from Betfair Datascientists Hub.

        Available datasets (per season):
            match_odds  -- Match Odds (h2h) with back/lay/traded prices
            all_markets -- All markets including player props, handicaps, totals

        Columns in Match Odds CSV:
            EVENT_DATE, HOME_TEAM, AWAY_TEAM, RUNNER_NAME, IS_WINNER,
            BEST_BACK_FIRST_BOUNCE, BEST_LAY_FIRST_BOUNCE, TOTAL_MATCHED_FIRST_BOUNCE,
            BEST_BACK_24HR, BEST_LAY_24HR, TOTAL_MATCHED_24HR, ...

        Args:
            season: season year (default: range of recent seasons)
            dataset: "match_odds" or "all_markets"

        Returns:
            pd.DataFrame with Betfair historical data
        """
        hub_base = f"{HUB_BASE}/data/assets"

        if dataset == "all_markets":
            file_tpl = "AFL_{season}_All_Markets.csv"
        else:
            file_tpl = "AFL_{season}_Match_Odds.csv"

        seasons = [season] if season else list(range(2021, 2027))
        frames = []

        for yr in seasons:
            filename = file_tpl.format(season=yr)
            local_path = self.data_dir / f"betfair_{filename}"

            # Use cached file if it exists
            if local_path.exists() and local_path.stat().st_size > 100:
                logger.info(f"Using cached: {local_path}")
                try:
                    df = pd.read_csv(local_path)
                    frames.append(df)
                    continue
                except Exception:
                    pass

            url = f"{hub_base}/{filename}"
            try:
                logger.info(f"Downloading Betfair Hub: {url}")
                resp = requests.get(url, timeout=30, headers={
                    "User-Agent": "TackleIQ AFL Analytics (research)"
                })
                if resp.status_code == 200 and len(resp.content) > 100:
                    local_path.write_bytes(resp.content)
                    df = pd.read_csv(local_path)
                    logger.info(f"  {filename}: {len(df):,} rows")
                    frames.append(df)
                else:
                    logger.debug(f"  {filename}: not available (status {resp.status_code})")
            except Exception as e:
                logger.debug(f"  {filename}: {e}")

        if not frames:
            logger.warning("No Betfair Hub data files found")
            return pd.DataFrame()

        combined = pd.concat(frames, ignore_index=True)
        logger.info(f"Betfair Hub total: {len(combined):,} rows across {len(frames)} seasons")
        return combined

    def parse_hub_data(self, df: pd.DataFrame) -> list[dict]:
        """
        Parse Betfair Hub CSV data into normalised odds records.

        Match Odds CSV columns:
            EVENT_DATE, HOME_TEAM, AWAY_TEAM, RUNNER_NAME, IS_WINNER,
            BEST_BACK_FIRST_BOUNCE, BEST_LAY_FIRST_BOUNCE, TOTAL_MATCHED_FIRST_BOUNCE,
            BEST_BACK_24HR, BEST_LAY_24HR, TOTAL_MATCHED_24HR,
            BEST_BACK_MARKET_CLOSE, BEST_LAY_MARKET_CLOSE, TOTAL_MATCHED_MARKET_CLOSE, ...

        Each row is one runner (team) in one match. Two rows per match (home + away).
        We group by EVENT_ID/MARKET_ID to combine into one odds record.
        """
        if df.empty:
            return []

        cols = set(df.columns)

        # Detect column format
        has_event_id = "EVENT_ID" in cols
        has_home_team = "HOME_TEAM" in cols
        has_runner = "RUNNER_NAME" in cols

        if not has_home_team or not has_runner:
            logger.warning(f"Unexpected Betfair Hub columns: {sorted(cols)}")
            return self._parse_hub_data_generic(df)

        records = []

        # Group by match (EVENT_ID or EVENT_DATE + HOME_TEAM + AWAY_TEAM)
        group_cols = []
        if has_event_id and "MARKET_ID" in cols:
            group_cols = ["EVENT_ID", "MARKET_ID"]
        elif has_event_id:
            group_cols = ["EVENT_ID"]
        else:
            group_cols = ["EVENT_DATE", "HOME_TEAM", "AWAY_TEAM"]

        # Filter to MATCH_ODDS market type if available
        if "MARKET_TYPE" in cols:
            match_odds_df = df[df["MARKET_TYPE"] == "MATCH_ODDS"]
            if not match_odds_df.empty:
                df = match_odds_df

        for group_key, group in df.groupby(group_cols):
            try:
                first_row = group.iloc[0]

                home_raw = str(first_row.get("HOME_TEAM", "")).strip()
                away_raw = str(first_row.get("AWAY_TEAM", "")).strip()

                try:
                    home_team = normalise_team(home_raw)
                    away_team = normalise_team(away_raw)
                except ValueError:
                    continue

                # Parse date
                match_date = None
                date_val = first_row.get("EVENT_DATE")
                if pd.notna(date_val):
                    try:
                        match_date = pd.to_datetime(date_val, dayfirst=True, format="mixed").date()
                    except Exception:
                        pass

                season = match_date.year if match_date else None
                if not season:
                    continue

                # Find home and away runner rows
                home_row = None
                away_row = None
                for _, runner in group.iterrows():
                    runner_name = str(runner.get("RUNNER_NAME", "")).strip()
                    try:
                        canonical = normalise_team(runner_name)
                        if canonical == home_team:
                            home_row = runner
                        elif canonical == away_team:
                            away_row = runner
                    except ValueError:
                        continue

                if home_row is None or away_row is None:
                    continue

                base = {
                    "season": season,
                    "round": "",
                    "match_date": match_date,
                    "home_team": home_team,
                    "away_team": away_team,
                }

                # Helper to find column by partial match
                def _col(row, *patterns):
                    for p in patterns:
                        for c in row.index:
                            if p.lower() in c.lower():
                                return self._safe_float(row.get(c))
                    return None

                # First bounce (opening) odds
                hb_open = self._safe_float(home_row.get("BEST_BACK_FIRST_BOUNCE"))
                ab_open = self._safe_float(away_row.get("BEST_BACK_FIRST_BOUNCE"))
                if hb_open and ab_open:
                    records.append({
                        **base,
                        "market": "h2h",
                        "snapshot": "opening",
                        "is_opening": True,
                        "is_closing": False,
                        "home_back": hb_open,
                        "home_lay": self._safe_float(home_row.get("BEST_LAY_FIRST_BOUNCE")),
                        "away_back": ab_open,
                        "away_lay": self._safe_float(away_row.get("BEST_LAY_FIRST_BOUNCE")),
                        "matched_volume": _col(home_row, "MATCHED_VOLUME_FIRST", "TOTAL_MATCHED_FIRST"),
                        "home_implied_prob": round(1 / hb_open, 4),
                        "away_implied_prob": round(1 / ab_open, 4),
                    })

                # Half-time odds (mid-game snapshot)
                hb_ht = _col(home_row, "BEST_BACK_PRICE_HALF")
                ab_ht = _col(away_row, "BEST_BACK_PRICE_HALF")
                if hb_ht and ab_ht:
                    records.append({
                        **base,
                        "market": "h2h",
                        "snapshot": "half",
                        "is_opening": False,
                        "is_closing": False,
                        "home_back": hb_ht,
                        "home_lay": _col(home_row, "BEST_LAY_PRICE_HALF"),
                        "away_back": ab_ht,
                        "away_lay": _col(away_row, "BEST_LAY_PRICE_HALF"),
                        "matched_volume": _col(home_row, "MATCHED_VOLUME_HALF"),
                        "home_implied_prob": round(1 / hb_ht, 4),
                        "away_implied_prob": round(1 / ab_ht, 4),
                    })

                # Final matched volume (closing proxy -- last available)
                total_vol = _col(home_row, "TOTAL_MATCHED_VOLUME")

            except Exception as e:
                logger.debug(f"Skipping group: {e}")
                continue

        logger.info(f"Parsed {len(records):,} records from Betfair Hub data")
        return records

    def _parse_hub_data_generic(self, df: pd.DataFrame) -> list[dict]:
        """Fallback parser for unknown Betfair Hub CSV formats."""
        records = []
        cols = {c.lower().replace(" ", "_"): c for c in df.columns}

        for _, row in df.iterrows():
            try:
                home_col = next(
                    (cols[k] for k in cols if k in ("home_team", "hometeam", "home")),
                    None,
                )
                away_col = next(
                    (cols[k] for k in cols if k in ("away_team", "awayteam", "away")),
                    None,
                )
                if not home_col or not away_col:
                    continue

                try:
                    home_team = normalise_team(str(row[home_col]).strip())
                    away_team = normalise_team(str(row[away_col]).strip())
                except ValueError:
                    continue

                date_col = next(
                    (cols[k] for k in cols if k in ("date", "event_date", "match_date")),
                    None,
                )
                match_date = None
                if date_col:
                    try:
                        match_date = pd.to_datetime(row[date_col]).date()
                    except Exception:
                        pass

                season = match_date.year if match_date else None
                if not season:
                    continue

                records.append({
                    "season": season,
                    "round": "",
                    "match_date": match_date,
                    "home_team": home_team,
                    "away_team": away_team,
                    "market": "h2h",
                    "snapshot": "close",
                    "is_opening": False,
                    "is_closing": True,
                })

            except Exception as e:
                logger.debug(f"Skipping row: {e}")
                continue

        logger.info(f"Parsed {len(records):,} records (generic) from Betfair Hub")
        return records

    def parse_hub_all_markets(self, df: pd.DataFrame) -> list[dict]:
        """
        Parse Betfair Hub 'All Markets' CSV into odds records.

        All Markets CSV has columns:
            MARKET_TYPE (MATCH_ODDS, HANDICAP, TOTAL_POINTS, UNDIFFERENTIATED, ...)
            HANDICAP (line value: e.g., -5.5 for handicap, 160.5 for totals)
            BEST_BACK_PRICE_60_MIN_PRIOR, _30_MIN_PRIOR, _1_MIN_PRIOR
            LAST_PREPLAY_PRICE, TOTAL_MATCHED_VOLUME
        """
        if df.empty:
            return []

        # Only process structured market types
        supported = {"MATCH_ODDS", "HANDICAP", "COMBINED_TOTAL"}
        if "MARKET_TYPE" in df.columns:
            df = df[df["MARKET_TYPE"].isin(supported)]

        # Filter to rows that actually have prices
        price_cols = [c for c in df.columns if "PRICE" in c or "PREPLAY" in c]
        if price_cols:
            has_price = df[price_cols].notna().any(axis=1)
            df = df[has_price]

        if df.empty:
            return []

        records = []

        # Group by EVENT_ID + MARKET_ID
        group_cols = ["EVENT_ID", "MARKET_ID"] if "MARKET_ID" in df.columns else ["EVENT_ID"]

        for _, group in df.groupby(group_cols):
            try:
                first = group.iloc[0]
                market_type = str(first.get("MARKET_TYPE", "")).strip()

                home_raw = str(first.get("HOME_TEAM", "")).strip()
                away_raw = str(first.get("AWAY_TEAM", "")).strip()
                try:
                    home_team = normalise_team(home_raw)
                    away_team = normalise_team(away_raw)
                except ValueError:
                    continue

                match_date = None
                date_val = first.get("EVENT_DATE")
                if pd.notna(date_val):
                    try:
                        match_date = pd.to_datetime(date_val, dayfirst=True, format="mixed").date()
                    except Exception:
                        pass

                season = match_date.year if match_date else None
                if not season:
                    continue

                base = {
                    "season": season,
                    "round": "",
                    "match_date": match_date,
                    "home_team": home_team,
                    "away_team": away_team,
                }

                if market_type == "MATCH_ODDS":
                    # Same as match odds but with pre-play price snapshots
                    home_row = away_row = None
                    for _, r in group.iterrows():
                        try:
                            cn = normalise_team(str(r.get("RUNNER_NAME", "")).strip())
                            if cn == home_team:
                                home_row = r
                            elif cn == away_team:
                                away_row = r
                        except ValueError:
                            continue

                    if home_row is None or away_row is None:
                        continue

                    # 1-min pre-play (closest to closing)
                    hp = self._safe_float(home_row.get("BEST_BACK_PRICE_1_MIN_PRIOR"))
                    ap = self._safe_float(away_row.get("BEST_BACK_PRICE_1_MIN_PRIOR"))
                    if not hp or not ap:
                        hp = self._safe_float(home_row.get("LAST_PREPLAY_PRICE"))
                        ap = self._safe_float(away_row.get("LAST_PREPLAY_PRICE"))

                    if hp and ap:
                        records.append({
                            **base,
                            "market": "h2h",
                            "snapshot": "pre_1m",
                            "is_opening": False,
                            "is_closing": True,
                            "home_back": hp,
                            "away_back": ap,
                            "home_implied_prob": round(1 / hp, 4),
                            "away_implied_prob": round(1 / ap, 4),
                            "matched_volume": self._safe_float(home_row.get("TOTAL_MATCHED_VOLUME")),
                        })

                elif market_type == "HANDICAP":
                    # Many lines per game -- group by HANDICAP value, pick lines with prices
                    by_line = {}
                    for _, r in group.iterrows():
                        hcap = r.get("HANDICAP")
                        if pd.isna(hcap):
                            continue
                        by_line.setdefault(hcap, []).append(r)

                    for line_val, runners in by_line.items():
                        home_row = away_row = None
                        for r in runners:
                            try:
                                cn = normalise_team(str(r.get("RUNNER_NAME", "")).strip())
                                if cn == home_team:
                                    home_row = r
                                elif cn == away_team:
                                    away_row = r
                            except ValueError:
                                continue

                        if home_row is None or away_row is None:
                            continue

                        hp = self._safe_float(home_row.get("BEST_BACK_PRICE_1_MIN_PRIOR"))
                        ap = self._safe_float(away_row.get("BEST_BACK_PRICE_1_MIN_PRIOR"))
                        if not hp:
                            hp = self._safe_float(home_row.get("LAST_PREPLAY_PRICE"))
                        if not ap:
                            ap = self._safe_float(away_row.get("LAST_PREPLAY_PRICE"))

                        if hp and ap:
                            records.append({
                                **base,
                                "market": "spread",
                                "snapshot": "pre_1m",
                                "is_opening": False,
                                "is_closing": True,
                                "line": float(line_val),
                                "home_back": hp,
                                "away_back": ap,
                                "matched_volume": self._safe_float(home_row.get("TOTAL_MATCHED_VOLUME")),
                            })

                elif market_type == "COMBINED_TOTAL":
                    # Many lines per game -- group by HANDICAP (total line)
                    by_line = {}
                    for _, r in group.iterrows():
                        hcap = r.get("HANDICAP")
                        if pd.isna(hcap):
                            continue
                        by_line.setdefault(hcap, []).append(r)

                    for line_val, runners in by_line.items():
                        over_row = under_row = None
                        for r in runners:
                            name = str(r.get("RUNNER_NAME", "")).strip().lower()
                            if name == "over":
                                over_row = r
                            elif name == "under":
                                under_row = r

                        if over_row is None or under_row is None:
                            continue

                        op = self._safe_float(over_row.get("BEST_BACK_PRICE_1_MIN_PRIOR"))
                        up = self._safe_float(under_row.get("BEST_BACK_PRICE_1_MIN_PRIOR"))
                        if not op:
                            op = self._safe_float(over_row.get("LAST_PREPLAY_PRICE"))
                        if not up:
                            up = self._safe_float(under_row.get("LAST_PREPLAY_PRICE"))

                        if op and up:
                            records.append({
                                **base,
                                "market": "total",
                                "snapshot": "pre_1m",
                                "is_opening": False,
                                "is_closing": True,
                                "line": float(line_val),
                                "over_back": op,
                                "under_back": up,
                                "matched_volume": self._safe_float(over_row.get("TOTAL_MATCHED_VOLUME")),
                            })

            except Exception as e:
                logger.debug(f"Skipping all-markets group: {e}")
                continue

        logger.info(f"Parsed {len(records):,} records from Betfair Hub All Markets")
        return records

    @staticmethod
    def _safe_float(val) -> float | None:
        if val is None or (isinstance(val, float) and pd.isna(val)):
            return None
        try:
            f = float(val)
            return f if f > 0 else None
        except (ValueError, TypeError):
            return None

    def to_betfair_odds(self, data) -> list:
        """Convert parsed data to BetfairOdds instances."""
        from afl_odds.models import BetfairOdds

        if isinstance(data, pd.DataFrame):
            parsed = self.parse_hub_data(data)
        elif isinstance(data, list):
            parsed = self.parse(data)
        else:
            return []

        return [BetfairOdds(**d) for d in parsed]

    # Keep old name for backward compatibility
    to_odds_records = to_betfair_odds

    def ingest(self, data=None, include_all_markets: bool = True, link_games: bool = True) -> int:
        """
        Ingest Betfair odds into the database.

        Args:
            data: pre-loaded DataFrame or market list, or None for Hub download
            include_all_markets: also fetch/parse All Markets (spreads, totals)
            link_games: attempt to match to Game table
        """
        from sqlmodel import Session, select
        from tackleiq.db import engine, create_db
        from tackleiq.models import Game
        from afl_odds.models import BetfairOdds

        create_db()

        if isinstance(data, pd.DataFrame):
            parsed = self.parse_hub_data(data)
        elif isinstance(data, list):
            parsed = self.parse(data)
        else:
            # Fetch Match Odds from Hub
            df = self.fetch_hub_data(dataset="match_odds")
            parsed = self.parse_hub_data(df)

            # Also fetch All Markets for spreads + totals
            if include_all_markets:
                df_all = self.fetch_hub_data(dataset="all_markets")
                if not df_all.empty:
                    parsed.extend(self.parse_hub_all_markets(df_all))

        if not parsed:
            logger.warning("No Betfair records parsed")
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
                session.add(BetfairOdds(**d))
                count += 1

            session.commit()

        logger.info(f"Ingested {count:,} BetfairOdds records")
        return count


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)

    fetcher = BetfairFetcher()

    # Try Hub data first (no credentials needed)
    print("Fetching Betfair Hub data...")
    df = fetcher.fetch_hub_data()
    if not df.empty:
        print(f"DataFrame shape: {df.shape}")
        print(f"Columns: {list(df.columns)}")
        print(df.head(3).to_string())

        records = fetcher.parse_hub_data(df)
        print(f"\nParsed {len(records):,} records")
        if records:
            print(f"Sample: {records[0]}")
    else:
        print("No Hub data available")

    # Live API (if credentials set)
    if fetcher.has_credentials:
        print("\nFetching live Betfair markets...")
        fetcher.login()
        markets = fetcher.fetch_afl_markets()
        print(f"Markets: {len(markets)}")
    else:
        print("\nSet BETFAIR_* env vars for live exchange data")
