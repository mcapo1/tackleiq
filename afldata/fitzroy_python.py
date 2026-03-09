"""
================================================================================
  fitzRoy Python — AFL Data Fetcher
  Replicates all 4 of fitzRoy's data sources entirely in Python.
  
  SOURCES COVERED:
    1. AFLTables  — Historical stats 1897–present (via fitzRoy_data GitHub .rda)
    2. Fryzigg    — 81-column advanced stats API (2012–present)
    3. Footywire  — Efficiency metrics, 2012–present (HTML scrape)
    4. Squiggle   — Fixtures, results, ladder, model tips (JSON API)

  SEASONAL UPDATE WORKFLOW:
    Run `python fitzroy_python.py` after each round to append new rows to your
    master CSV without re-downloading historical data.

  INSTALL:
    pip install requests pandas beautifulsoup4 lxml rdata tqdm

  QUICK START:
    from fitzroy_python import FitzRoyPython
    fr = FitzRoyPython()
    df = fr.fetch_fryzigg(season=2024)          # 81 fields, best source
    df = fr.fetch_afltables(season=2024)         # Historical back to 1897
    df = fr.fetch_footywire(season=2024)         # Efficiency metrics
    df = fr.update_season(season=2025)           # Append new rounds only
================================================================================
"""

import os
import json
import time
import logging
import requests
import pandas as pd
from io import StringIO
from datetime import datetime, date
from pathlib import Path
from bs4 import BeautifulSoup

log = logging.getLogger(__name__)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(message)s",
    datefmt="%H:%M:%S",
)

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/124.0 Safari/537.36"
    )
}

# ---------------------------------------------------------------------------
# fitzRoy's own GitHub data URLs — same files the R package downloads
# ---------------------------------------------------------------------------
FITZROY_DATA = {
    # Pre-built AFLTables dataset maintained by the fitzRoy team
    "afltables_rda": (
        "https://github.com/jimmyday12/fitzRoy_data/raw/main/"
        "data-raw/afl_tables_playerstats/afldata.rda"
    ),
    # Pre-built Footywire dataset
    "footywire_rda": (
        "https://github.com/jimmyday12/fitzroy_data/raw/main/"
        "data-raw/player_stats/player_stats.rda"
    ),
}

FRYZIGG_BASE = "https://fryziggafl.net/api/"
SQUIGGLE_BASE = "https://api.squiggle.com.au/"
FOOTYWIRE_BASE = "https://www.footywire.com/afl/footy/ft_player_statistics"
FOOTYWIRE_MATCH_LIST = "https://www.footywire.com/afl/footy/ft_match_list"
FOOTYWIRE_MATCH_STATS = "https://www.footywire.com/afl/footy/ft_match_statistics"
AFLTABLES_BASE = "https://afltables.com/afl/stats/{year}.html"
AFL_API_TOKEN_URL = "https://api.afl.com.au/cfs/afl/WMCTok"
AFL_API_MATCHES_URL = "https://aflapi.afl.com.au/afl/v2/matches"
AFL_API_PLAYER_STATS_URL = "https://api.afl.com.au/cfs/afl/playerStats/match/{match_id}"


# ============================================================================
#   MAIN CLASS
# ============================================================================

class FitzRoyPython:
    """
    Python equivalent of the fitzRoy R package.
    
    All fetch_* methods mirror fitzRoy's API:
        fetch_afltables(season, round_number)
        fetch_fryzigg(season, round_number)
        fetch_footywire(season, round_number)
        fetch_squiggle(query, **kwargs)
        fetch_fixture(season)
        fetch_results(season, round_number)
        fetch_ladder(season, round_number)
        update_season(season, master_csv)   ← key method for in-season updates
    """

    def __init__(self, data_dir: str = "fitzroy_data", request_delay: float = 1.5):
        """
        Args:
            data_dir      : directory for caching raw files and master CSVs
            request_delay : seconds between HTTP requests (be polite)
        """
        self.data_dir = Path(data_dir)
        self.delay = request_delay
        self.data_dir.mkdir(parents=True, exist_ok=True)
        (self.data_dir / "cache").mkdir(exist_ok=True)

    # ────────────────────────────────────────────────────────────────────────
    #  INTERNAL HELPERS
    # ────────────────────────────────────────────────────────────────────────

    def _get(self, url: str, cache_key: str = None, binary: bool = False):
        cache_path = self.data_dir / "cache" / cache_key if cache_key else None

        if cache_path and cache_path.exists():
            log.info(f"[cache] {cache_key}")
            return cache_path.read_bytes() if binary else cache_path.read_text("utf-8")

        log.info(f"[fetch] {url}")
        time.sleep(self.delay)
        for attempt in range(1, 4):
            try:
                resp = requests.get(url, headers=HEADERS, timeout=60)
                resp.raise_for_status()
                break
            except requests.exceptions.ConnectionError as e:
                if attempt < 3:
                    log.warning(f"Attempt {attempt}/3 failed, retrying in {5 * attempt}s...")
                    time.sleep(5 * attempt)
                else:
                    raise

        content = resp.content if binary else resp.text
        if cache_path:
            if binary:
                cache_path.write_bytes(content)
            else:
                cache_path.write_text(content, "utf-8")

        return content

    def _load_rda(self, rda_bytes: bytes) -> pd.DataFrame:
        """
        Read an R .rda file into a pandas DataFrame using the `rdata` package.
        Falls back gracefully if rdata isn't installed.
        """
        try:
            import rdata
            import tempfile, os
            with tempfile.NamedTemporaryFile(suffix=".rda", delete=False) as f:
                f.write(rda_bytes)
                tmp = f.name
            parsed = rdata.read_rda(tmp)
            os.unlink(tmp)
            # The .rda typically contains one named object
            key = list(parsed.keys())[0]
            df = parsed[key]
            if not isinstance(df, pd.DataFrame):
                df = pd.DataFrame(df)
            return df
        except ImportError:
            log.warning(
                "Package `rdata` not installed. Run: pip install rdata\n"
                "Falling back to live scraping for this source."
            )
            return pd.DataFrame()
        except Exception as e:
            log.warning(f"Could not parse .rda file: {e}")
            return pd.DataFrame()

    # ────────────────────────────────────────────────────────────────────────
    #  SOURCE 1 — AFLTABLES  (via fitzRoy_data pre-built .rda)
    # ────────────────────────────────────────────────────────────────────────

    def fetch_afltables(
        self,
        season: int = None,
        round_number: int = None,
    ) -> pd.DataFrame:
        """
        Fetch per-game player stats from AFLTables (1897–present).

        Uses the pre-built .rda file that the fitzRoy team maintains on GitHub.
        Falls back to live HTML scraping if rdata isn't installed.

        Returns ~30 columns per player per game:
            Season, Round, Date, Venue, Attendance,
            Home.team, Away.team, Home.score, Away.score,
            First.name, Surname, ID, Playing.for,
            Kicks, Marks, Handballs, Goals, Behinds, Hit.Outs,
            Tackles, Rebounds, Inside.50s, Clearances, Clangers,
            Frees.For, Frees.Against, Brownlow.Votes,
            Contested.Possessions, Uncontested.Possessions,
            Contested.Marks, Marks.Inside.50, One.Percenters,
            Bounces, Goal.Assists, Time.on.Ground..

        Args:
            season       : e.g. 2024. None = all seasons in dataset.
            round_number : not used for AFLTables (returns full season).

        Returns:
            pd.DataFrame
        """
        log.info("=== AFLTables fetch ===")
        rda_bytes = self._get(
            FITZROY_DATA["afltables_rda"],
            cache_key="afltables_playerstats.rda",
            binary=True,
        )

        df = self._load_rda(rda_bytes)

        if df.empty:
            log.info("rdata unavailable — falling back to live HTML scrape")
            return self._scrape_afltables(season or datetime.now().year)

        # Filter by season
        if season is not None:
            season_col = next((c for c in df.columns if "Season" in c or "season" in c), None)
            if season_col:
                df = df[df[season_col] == season]

        log.info(f"AFLTables: {len(df):,} rows, {len(df.columns)} columns")
        return df.reset_index(drop=True)

    def _scrape_afltables(self, season: int) -> pd.DataFrame:
        """Live HTML scrape of AFLTables as fallback."""
        url = AFLTABLES_BASE.format(year=season)
        try:
            html = self._get(url, cache_key=f"afltables_live_{season}.html")
        except Exception as e:
            log.error(f"AFLTables scrape failed: {e}")
            return pd.DataFrame()

        frames = []
        for tbl in pd.read_html(StringIO(html)):
            if "Kicks" in tbl.columns:
                tbl["Season"] = season
                frames.append(tbl)

        if not frames:
            return pd.DataFrame()

        df = pd.concat(frames, ignore_index=True)
        log.info(f"AFLTables (live scrape): {len(df):,} rows for {season}")
        return df

    # ────────────────────────────────────────────────────────────────────────
    #  SOURCE 2 — FRYZIGG API  (81 columns — the richest free source)
    # ────────────────────────────────────────────────────────────────────────

    def fetch_fryzigg(
        self,
        season: int = None,
        round_number: int = None,
        comp: str = "AFLM",
    ) -> pd.DataFrame:
        """
        Fetch advanced player stats from the Fryzigg API.

        This is fitzRoy's `fetch_player_stats(source="fryzigg")`.
        Returns 81 columns per player per game — the richest free source.

        Key extra fields vs AFLTables:
            effective_disposals, disposal_efficiency_percentage,
            metres_gained, intercepts, tackles_inside_fifty,
            score_involvements, pressure_acts,
            centre_clearances, stoppage_clearances,
            hitouts_to_advantage, hitout_win_percentage,
            ruck_contests, marks_on_lead,
            contest_def_losses, contest_def_one_on_ones,
            contest_off_one_on_ones, contest_off_wins,
            def_half_pressure_acts, f50_ground_ball_gets,
            ground_ball_gets, intercept_marks,
            shots_at_goal, score_launches,
            time_on_ground_percentage,
            player_height_cm, player_weight_kg,
            player_position, player_dob

        Args:
            season       : e.g. 2024. None = current season.
            round_number : 1–24. None = all rounds.
            comp         : "AFLM" or "AFLW"

        Returns:
            pd.DataFrame with 81 columns
        """
        log.info("=== Fryzigg API fetch ===")

        season = season or datetime.now().year
        params = {"season": season}
        if comp == "AFLW":
            params["comp"] = "AFLW"

        url = FRYZIGG_BASE + "playerstats/"
        cache_key = f"fryzigg_{season}_{comp}.json"

        try:
            raw = self._get(url + f"?season={season}", cache_key=cache_key)
            data = json.loads(raw)
        except json.JSONDecodeError:
            log.warning("Fryzigg returned non-JSON. API may have changed.")
            return pd.DataFrame()
        except Exception as e:
            log.error(f"Fryzigg fetch failed: {e}")
            return pd.DataFrame()

        # Fryzigg returns {"player_stats": [...]} or a direct list
        if isinstance(data, list):
            df = pd.DataFrame(data)
        elif isinstance(data, dict):
            key = next(iter(data))
            df = pd.DataFrame(data[key])
        else:
            return pd.DataFrame()

        if round_number is not None and "round" in df.columns:
            df = df[df["round"] == round_number]

        log.info(f"Fryzigg: {len(df):,} rows, {len(df.columns)} columns")
        return df.reset_index(drop=True)

    # ────────────────────────────────────────────────────────────────────────
    #  SOURCE 3 — FOOTYWIRE  (efficiency metrics via HTML or pre-built .rda)
    # ────────────────────────────────────────────────────────────────────────

    def fetch_footywire(
        self,
        season: int = None,
        round_number: int = None,
    ) -> pd.DataFrame:
        """
        Fetch player stats from Footywire (2012–present).

        This is fitzRoy's `fetch_player_stats(source="footywire")`.
        First tries the pre-built .rda file; falls back to live scrape.

        Extra fields vs AFLTables:
            effective_kicks, effective_handballs,
            effective_disposals, disposal_efficiency_pct,
            metres_gained, player_height_cm, player_weight_kg

        Args:
            season       : e.g. 2024. None = current season.
            round_number : 1–27. None = all rounds.

        Returns:
            pd.DataFrame
        """
        log.info("=== Footywire fetch ===")
        season = season or datetime.now().year

        # Try pre-built .rda first
        try:
            rda_bytes = self._get(
                FITZROY_DATA["footywire_rda"],
                cache_key="footywire_player_stats.rda",
                binary=True,
            )
            df = self._load_rda(rda_bytes)
            if not df.empty:
                if "Season" in df.columns:
                    df = df[df["Season"] == season]
                if round_number is not None and "Round" in df.columns:
                    df = df[df["Round"] == round_number]
                log.info(f"Footywire (.rda): {len(df):,} rows")
                return df.reset_index(drop=True)
        except Exception:
            pass

        # Fall back to live HTML scrape
        log.info("Falling back to live Footywire scrape")
        rounds = [round_number] if round_number else range(1, 28)
        frames = []

        for rnd in rounds:
            url = (
                f"{FOOTYWIRE_BASE}?year={season}&round={rnd}&type=S&show=B"
            )
            cache_key = f"footywire_{season}_r{rnd}.html"
            try:
                html = self._get(url, cache_key=cache_key)
                tbls = pd.read_html(StringIO(html))
                if tbls:
                    df = tbls[0]
                    df["Season"] = season
                    df["Round"] = rnd
                    frames.append(df)
            except Exception as e:
                log.debug(f"Round {rnd} empty or failed: {e}")
                if round_number:
                    break

        if not frames:
            return pd.DataFrame()

        result = pd.concat(frames, ignore_index=True)
        log.info(f"Footywire (live): {len(result):,} rows for {season}")
        return result

    # ────────────────────────────────────────────────────────────────────────
    #  SOURCE 3b — FOOTYWIRE MATCH STATS  (AFL Fantasy + SuperCoach scores)
    # ────────────────────────────────────────────────────────────────────────

    def _get_footywire_match_ids(self, season: int) -> list[dict]:
        """
        Scrape the FootyWire match list page to get match IDs for a season.

        Returns list of dicts with keys: mid, round, home_team, away_team,
        home_score, away_score, venue, date_str.
        """
        url = f"{FOOTYWIRE_MATCH_LIST}?year={season}"
        cache_key = f"footywire_matchlist_{season}.html"
        html = self._get(url, cache_key=cache_key)

        soup = BeautifulSoup(html, "lxml")
        matches = []

        # Parse match rows -- each score link contains mid=
        for link in soup.find_all("a", href=True):
            href = link.get("href", "")
            if "ft_match_statistics?mid=" not in href:
                continue

            mid = href.split("mid=")[-1]
            score_text = link.get_text(strip=True)  # e.g. "86-64"

            # Walk up to the table row to get context
            tr = link.find_parent("tr")
            if not tr:
                continue

            cells = tr.find_all("td")
            if len(cells) < 3:
                continue

            # Find the round from the nearest preceding anchor (name="round_N")
            round_name = ""
            prev_anchor = tr.find_previous("a", attrs={"name": lambda n: n and n.startswith("round")})
            if prev_anchor:
                # Extract round number from name="round_0" -> "0"
                rnd_num = prev_anchor["name"].replace("round_", "")
                round_name = rnd_num

            # Parse teams from the matchup cell
            matchup_cell = cells[1] if len(cells) > 1 else None
            home_team = ""
            away_team = ""
            if matchup_cell:
                team_links = matchup_cell.find_all("a")
                if len(team_links) >= 2:
                    home_team = team_links[0].get_text(strip=True)
                    away_team = team_links[1].get_text(strip=True)

            home_score = None
            away_score = None
            if "-" in score_text:
                parts = score_text.split("-")
                try:
                    home_score = int(parts[0].strip())
                    away_score = int(parts[1].strip())
                except ValueError:
                    pass

            date_str = cells[0].get_text(strip=True) if cells else ""
            venue = cells[2].get_text(strip=True) if len(cells) > 2 else ""

            matches.append({
                "mid": mid,
                "round": round_name,
                "home_team": home_team,
                "away_team": away_team,
                "home_score": home_score,
                "away_score": away_score,
                "venue": venue,
                "date_str": date_str,
            })

        log.info(f"FootyWire match list: {len(matches)} matches for {season}")
        return matches

    def _scrape_footywire_match_stats(self, mid: str) -> pd.DataFrame:
        """
        Scrape a single FootyWire match stats page.

        Returns a DataFrame with columns:
            Player, Team, K, HB, D, M, G, B, T, HO, GA, I50, CL, CG,
            R50, FF, FA, AF (AFL Fantasy), SC (SuperCoach)
        """
        url = f"{FOOTYWIRE_MATCH_STATS}?mid={mid}"
        cache_key = f"footywire_match_{mid}.html"
        html = self._get(url, cache_key=cache_key)

        soup = BeautifulSoup(html, "lxml")

        # Extract team names from the page header
        # Look for text like "Carlton Match Statistics" before each table
        team_names = []
        for b_tag in soup.find_all(["b", "strong"]):
            text = b_tag.get_text(strip=True)
            if "Match Statistics" in text:
                team = text.split("Match Statistics")[0].strip()
                if team:
                    team_names.append(team)

        # Use pd.read_html to find the stat tables (first row is header)
        try:
            dfs = pd.read_html(StringIO(html))
        except Exception as e:
            log.warning(f"  Match {mid}: read_html failed -- {e}")
            return pd.DataFrame()

        # Find tables that have Player/AF/SC pattern (18 columns, first row is header)
        stat_tables = []
        for df in dfs:
            if len(df) < 20 or len(df.columns) < 17:
                continue
            # Check if first row contains the expected headers
            first_row = [str(v).strip() for v in df.iloc[0].values]
            if "Player" in first_row and "AF" in first_row and "SC" in first_row:
                # Promote first row to header
                df.columns = first_row
                df = df.iloc[1:].reset_index(drop=True)
                # Convert numeric columns
                for col in df.columns:
                    if col != "Player":
                        df[col] = pd.to_numeric(df[col], errors="coerce")
                stat_tables.append(df)

        if not stat_tables:
            log.warning(f"  Match {mid}: no stat tables found")
            return pd.DataFrame()

        # Assign team names to each table
        frames = []
        for i, df in enumerate(stat_tables):
            team = team_names[i] if i < len(team_names) else f"Team {i+1}"
            df = df.copy()
            df["Team"] = team
            frames.append(df)

        return pd.concat(frames, ignore_index=True)

    def fetch_footywire_fantasy(
        self,
        season: int = None,
        round_number: int = None,
    ) -> pd.DataFrame:
        """
        Fetch AFL Fantasy and SuperCoach scores from FootyWire match pages.

        Scrapes per-match stat pages which include AF (AFL Fantasy) and
        SC (SuperCoach) score columns alongside standard stats.

        Args:
            season       : e.g. 2024. Defaults to current year.
            round_number : 1-28. None = all completed rounds.

        Returns:
            pd.DataFrame with columns including:
                Season, Round, Player, Team, Home.team, Away.team,
                K, HB, D, M, G, B, T, HO, GA, I50, CL, CG, R50, FF, FA,
                AF (AFL Fantasy points), SC (SuperCoach points)
        """
        season = season or datetime.now().year
        log.info(f"=== FootyWire Fantasy fetch (season={season}, round={round_number}) ===")

        matches = self._get_footywire_match_ids(season)
        if not matches:
            log.warning("No matches found on FootyWire")
            return pd.DataFrame()

        # Filter by round if specified
        if round_number is not None:
            matches = [m for m in matches if m.get("round") == str(round_number)]

        log.info(f"Scraping {len(matches)} matches...")

        frames = []
        for match in matches:
            mid = match["mid"]
            try:
                df = self._scrape_footywire_match_stats(mid)
                if df.empty:
                    continue

                # Add match context
                df["Season"] = season
                df["Round"] = match["round"]
                df["Home.team"] = match["home_team"]
                df["Away.team"] = match["away_team"]
                df["Home.score"] = match["home_score"]
                df["Away.score"] = match["away_score"]
                df["Venue"] = match["venue"]
                df["match_id"] = mid

                frames.append(df)
                log.info(
                    f"  {match['round']}: {match['home_team']} v {match['away_team']} "
                    f"-- {len(df)} players"
                )
            except Exception as e:
                log.warning(f"  Match {mid}: failed -- {e}")
                continue

            time.sleep(0.3)

        if not frames:
            return pd.DataFrame()

        result = pd.concat(frames, ignore_index=True)
        log.info(f"FootyWire Fantasy: {len(result):,} rows, {len(result.columns)} columns")
        return result

    # ────────────────────────────────────────────────────────────────────────
    #  SOURCE 5 — OFFICIAL AFL API  (per-game player stats, no middleman)
    # ────────────────────────────────────────────────────────────────────────

    def _get_afl_token(self) -> str:
        """Get an auth token from the official AFL API."""
        resp = requests.post(AFL_API_TOKEN_URL, headers=HEADERS, timeout=10, verify=False)
        resp.raise_for_status()
        return resp.json()["token"]

    # Maps AFL season year -> compSeasonId used by the API
    AFL_SEASON_IDS = {
        2012: 2, 2013: 4, 2014: 5, 2015: 7, 2016: 9, 2017: 11,
        2018: 14, 2019: 18, 2020: 20, 2021: 34, 2022: 43, 2023: 52,
        2024: 62, 2025: 73,
    }

    def _find_comp_season_id(self, season: int) -> int | None:
        """Find the compSeasonId for a given year, checking cache then API."""
        if season in self.AFL_SEASON_IDS:
            return self.AFL_SEASON_IDS[season]

        # Try to discover it from the API
        token = self._get_afl_token()
        for sid in range(max(self.AFL_SEASON_IDS.values()) + 1, max(self.AFL_SEASON_IDS.values()) + 20):
            try:
                resp = requests.get(
                    AFL_API_MATCHES_URL,
                    params={"competitionId": 1, "compSeasonId": sid, "pageSize": 1},
                    headers={**HEADERS, "x-media-mis-token": token},
                    timeout=10, verify=False,
                )
                matches = resp.json().get("matches", [])
                if matches:
                    name = matches[0].get("compSeason", {}).get("name", "")
                    if str(season) in name:
                        self.AFL_SEASON_IDS[season] = sid
                        return sid
            except Exception:
                continue
        return None

    def _get_afl_match_ids(self, season: int, round_number: int = None) -> list[dict]:
        """Get match IDs and metadata from the AFL API for a season/round."""
        token = self._get_afl_token()
        comp_season_id = self._find_comp_season_id(season)

        if comp_season_id is None:
            log.warning(f"Could not find compSeasonId for {season}")
            return []

        all_matches = []
        page = 0
        while True:
            params = {
                "competitionId": 1,
                "compSeasonId": comp_season_id,
                "pageSize": 100,
                "page": page,
            }
            if round_number is not None:
                params["roundNumber"] = round_number

            resp = requests.get(
                AFL_API_MATCHES_URL,
                params=params,
                headers={**HEADERS, "x-media-mis-token": token},
                timeout=15, verify=False,
            )
            resp.raise_for_status()
            data = resp.json()
            matches = data.get("matches", [])
            if not matches:
                break
            all_matches.extend(matches)
            total_pages = data.get("meta", {}).get("pagination", {}).get("numPages", 1)
            page += 1
            if page >= total_pages:
                break
            time.sleep(0.3)

        result = []
        for m in all_matches:
            result.append({
                "match_id": m.get("providerId"),
                "round": m.get("round", {}).get("roundNumber"),
                "home_team": m.get("home", {}).get("team", {}).get("name"),
                "away_team": m.get("away", {}).get("team", {}).get("name"),
                "home_score": m.get("home", {}).get("score", {}).get("totalScore"),
                "away_score": m.get("away", {}).get("score", {}).get("totalScore"),
                "venue": m.get("venue", {}).get("name"),
                "start_time": m.get("utcStartTime"),
                "status": m.get("status"),
            })

        return result

    def fetch_afl_api(
        self,
        season: int = None,
        round_number: int = None,
    ) -> pd.DataFrame:
        """
        Fetch per-game player stats from the official AFL API.

        This is the most reliable source -- no dependency on third parties.
        Data available from 2012 onwards, updated same-day after each match.

        Returns one row per player per game with full stats including
        advanced metrics (metres_gained, pressure_acts, intercepts, etc.).

        Args:
            season       : e.g. 2025. Defaults to current year.
            round_number : 1-28. None = all completed rounds.

        Returns:
            pd.DataFrame
        """
        import warnings
        warnings.filterwarnings("ignore", message="Unverified HTTPS")

        season = season or datetime.now().year
        log.info(f"=== AFL API fetch (season={season}, round={round_number}) ===")

        try:
            matches = self._get_afl_match_ids(season, round_number)
        except Exception as e:
            log.error(f"AFL API match lookup failed: {e}")
            return pd.DataFrame()

        completed = [m for m in matches if m["status"] == "CONCLUDED"]
        log.info(f"Found {len(completed)} completed matches")

        if not completed:
            return pd.DataFrame()

        # Enrich scores from Squiggle if AFL API match listing didn't include them
        needs_scores = any(m.get("home_score") is None for m in completed)
        if needs_scores:
            log.info("Enriching match scores from Squiggle API...")
            try:
                sq_params = {"year": season, "complete": 100}
                if round_number is not None:
                    sq_params["round"] = round_number
                sq_games = self.fetch_squiggle("games", **sq_params)
                if not sq_games.empty and "hscore" in sq_games.columns:
                    for m in completed:
                        if m.get("home_score") is not None:
                            continue
                        # Match by round + home team name substring
                        rnd_matches = sq_games[sq_games["round"] == m["round"]]
                        for _, sg in rnd_matches.iterrows():
                            sq_home = str(sg.get("hteam", "")).lower()
                            afl_home = str(m.get("home_team", "")).lower()
                            # Squiggle uses short names like "Collingwood", AFL API uses "Collingwood"
                            if sq_home in afl_home or afl_home in sq_home or sq_home.split()[0] == afl_home.split()[0]:
                                m["home_score"] = int(sg["hscore"]) if pd.notna(sg.get("hscore")) else None
                                m["away_score"] = int(sg["ascore"]) if pd.notna(sg.get("ascore")) else None
                                break
            except Exception as e:
                log.warning(f"Squiggle score enrichment failed: {e}")

        token = self._get_afl_token()
        rows = []

        for match in completed:
            match_id = match["match_id"]
            cache_key = f"afl_api_{match_id}.json"
            cache_path = self.data_dir / "cache" / cache_key

            try:
                # Check cache first
                if cache_path.exists():
                    data = json.loads(cache_path.read_text("utf-8"))
                    log.debug(f"  [cache] {cache_key}")
                else:
                    # Fetch with auth token (required for this endpoint)
                    url = AFL_API_PLAYER_STATS_URL.format(match_id=match_id)
                    log.info(f"  [fetch] {match_id}")
                    time.sleep(self.delay)
                    resp = requests.get(
                        url,
                        headers={**HEADERS, "x-media-mis-token": token},
                        timeout=15, verify=False,
                    )
                    resp.raise_for_status()
                    data = resp.json()
                    cache_path.write_text(json.dumps(data), "utf-8")

                for side in ("homeTeamPlayerStats", "awayTeamPlayerStats"):
                    team_status = "Home" if "home" in side else "Away"
                    for p in data.get(side, []):
                        stats = p.get("playerStats", {}).get("stats", {})
                        player_info = p.get("player", {}).get("player", {}).get("player", {})
                        player_name = player_info.get("playerName", {})
                        clearances = stats.get("clearances", {})
                        extended = stats.get("extendedStats", {})

                        row = {
                            "Season": season,
                            "Round": match["round"],
                            "Date": match.get("start_time", ""),
                            "Venue": match["venue"],
                            "Home.team": match["home_team"],
                            "Away.team": match["away_team"],
                            "Home.score": match.get("home_score"),
                            "Away.score": match.get("away_score"),
                            "First.name": player_name.get("givenName", ""),
                            "Surname": player_name.get("surname", ""),
                            "ID": player_info.get("playerId", ""),
                            "Jumper.No.": player_info.get("playerJumperNumber"),
                            "Playing.for": match["home_team"] if team_status == "Home" else match["away_team"],
                            "Home.Away": team_status,
                            # Core stats
                            "Kicks": stats.get("kicks"),
                            "Marks": stats.get("marks"),
                            "Handballs": stats.get("handballs"),
                            "Disposals": stats.get("disposals"),
                            "Goals": stats.get("goals"),
                            "Behinds": stats.get("behinds"),
                            "Hit.Outs": stats.get("hitouts"),
                            "Tackles": stats.get("tackles"),
                            "Rebounds": stats.get("rebound50s"),
                            "Inside.50s": stats.get("inside50s"),
                            "Clearances": clearances.get("totalClearances") if isinstance(clearances, dict) else clearances,
                            "Clangers": stats.get("clangers"),
                            "Frees.For": stats.get("freesFor"),
                            "Frees.Against": stats.get("freesAgainst"),
                            "Brownlow.Votes": None,  # not in this API
                            "Contested.Possessions": stats.get("contestedPossessions"),
                            "Uncontested.Possessions": stats.get("uncontestedPossessions"),
                            "Contested.Marks": stats.get("contestedMarks"),
                            "Marks.Inside.50": stats.get("marksInside50"),
                            "One.Percenters": stats.get("onePercenters"),
                            "Bounces": stats.get("bounces"),
                            "Goal.Assists": stats.get("goalAssists"),
                            "Time.on.Ground": p.get("playerStats", {}).get("timeOnGroundPercentage"),
                            # Advanced stats
                            "Metres.Gained": stats.get("metresGained"),
                            "Intercepts": stats.get("intercepts"),
                            "Tackles.Inside.50": stats.get("tacklesInside50"),
                            "Score.Involvements": stats.get("scoreInvolvements"),
                            "Turnovers": stats.get("turnovers"),
                            "Pressure.Acts": extended.get("pressureActs"),
                            "Effective.Kicks": extended.get("effectiveKicks"),
                            "Effective.Disposals": extended.get("effectiveDisposals"),
                            "Disposal.Efficiency": stats.get("disposalEfficiency"),
                            "Centre.Clearances": clearances.get("centreClearances") if isinstance(clearances, dict) else None,
                            "Stoppage.Clearances": clearances.get("stoppageClearances") if isinstance(clearances, dict) else None,
                        }
                        rows.append(row)

            except Exception as e:
                log.warning(f"  Match {match_id}: failed -- {e}")
                continue

            time.sleep(0.3)

        df = pd.DataFrame(rows)
        log.info(f"AFL API: {len(df):,} rows, {len(df.columns)} columns")
        return df

    def fetch_afl_api_round(self, season: int, round_number: int) -> pd.DataFrame:
        """Fetch a single round from the official AFL API."""
        return self.fetch_afl_api(season=season, round_number=round_number)

    # ────────────────────────────────────────────────────────────────────────
    #  SOURCE 4 — SQUIGGLE API  (fixtures, results, ladder, tips)
    # ────────────────────────────────────────────────────────────────────────

    def fetch_squiggle(self, query: str, **params) -> pd.DataFrame:
        """
        Direct access to the Squiggle API — mirrors fitzRoy's fetch_squiggle_data().

        Available queries:
            "games"      — match results and upcoming fixtures
            "standings"  — ladder/standings
            "tips"       — model predictions
            "sources"    — list of tipping models
            "teams"      — team list
            "ladder"     — projected ladders

        Args:
            query  : one of the query types above
            **params: e.g. year=2024, round=5, complete=100

        Examples:
            fetch_squiggle("games", year=2024)
            fetch_squiggle("tips",  year=2024, round=5)
            fetch_squiggle("standings", year=2024, round=10)

        Returns:
            pd.DataFrame
        """
        param_str = ";".join(f"{k}={v}" for k, v in params.items())
        url = f"{SQUIGGLE_BASE}?q={query}"
        if param_str:
            url += f";{param_str}"

        cache_key = f"squiggle_{query}_{param_str.replace(';','_')}.json".replace("=", "")

        try:
            raw = self._get(url, cache_key=cache_key)
            data = json.loads(raw)
        except Exception as e:
            log.error(f"Squiggle error: {e}")
            return pd.DataFrame()

        # Squiggle wraps results in a key matching the query
        key = list(data.keys())[0]
        return pd.DataFrame(data[key])

    def fetch_fixture(self, season: int = None, round_number: int = None) -> pd.DataFrame:
        """Upcoming fixture — mirrors fitzRoy's fetch_fixture()."""
        params = {"year": season or datetime.now().year}
        if round_number:
            params["round"] = round_number
        return self.fetch_squiggle("games", **params)

    def fetch_results(self, season: int = None, round_number: int = None) -> pd.DataFrame:
        """Past match results — mirrors fitzRoy's fetch_results()."""
        params = {"year": season or datetime.now().year, "complete": 100}
        if round_number:
            params["round"] = round_number
        return self.fetch_squiggle("games", **params)

    def fetch_ladder(self, season: int = None, round_number: int = None) -> pd.DataFrame:
        """Current or historical ladder — mirrors fitzRoy's fetch_ladder()."""
        params = {"year": season or datetime.now().year}
        if round_number:
            params["round"] = round_number
        return self.fetch_squiggle("standings", **params)

    # ────────────────────────────────────────────────────────────────────────
    #  IN-SEASON UPDATE WORKFLOW  ← the key method for ongoing data collection
    # ────────────────────────────────────────────────────────────────────────

    def update_season(
        self,
        season: int = None,
        master_csv: str = None,
        source: str = "fryzigg",
    ) -> pd.DataFrame:
        """
        Fetch only NEW rounds and append them to your master CSV.
        Safe to run after every round — skips rounds already downloaded.

        Workflow:
            1. Load existing master CSV (if it exists)
            2. Find the highest round already stored for this season
            3. Fetch only rounds AFTER that from the chosen source
            4. Append new rows and save back to CSV

        Args:
            season     : e.g. 2025. Defaults to current year.
            master_csv : path to your master CSV file.
                         Defaults to "fitzroy_data/master_{season}.csv"
            source     : "fryzigg" | "afltables" | "footywire"
                         Fryzigg is recommended — richest fields.

        Returns:
            pd.DataFrame — the full updated dataset for this season

        Usage:
            fr = FitzRoyPython()

            # Run this after every round during the season
            df = fr.update_season(season=2025, source="fryzigg")
            print(f"Dataset now has {len(df):,} rows")
        """
        season = season or datetime.now().year
        master_csv = master_csv or str(self.data_dir / f"master_{season}.csv")

        log.info(f"=== update_season({season}, source={source}) ===")

        # ── Step 1: load existing data ──
        existing = pd.DataFrame()
        last_round = 0

        if Path(master_csv).exists():
            existing = pd.read_csv(master_csv, low_memory=False)
            log.info(f"Loaded existing: {len(existing):,} rows from {master_csv}")

            # Detect round column across different sources
            round_col = next(
                (c for c in existing.columns if c.lower() in ["round", "round_number"]),
                None,
            )
            if round_col:
                # Extract numeric round — handles "R1", "Round 5", 14, etc.
                rounds_numeric = (
                    existing[round_col]
                    .astype(str)
                    .str.extract(r"(\d+)")[0]
                    .pipe(pd.to_numeric, errors="coerce")
                    .dropna()
                )
                if not rounds_numeric.empty:
                    last_round = int(rounds_numeric.max())
                    log.info(f"Last round in existing data: {last_round}")

        # ── Step 2: check what rounds are now available ──
        latest_round = self._get_latest_round(season)
        log.info(f"Latest round available online: {latest_round}")

        if latest_round <= last_round:
            log.info("Already up to date — no new rounds to fetch.")
            return existing

        new_rounds = range(last_round + 1, latest_round + 1)
        log.info(f"Fetching rounds: {list(new_rounds)}")

        # ── Step 3: fetch new rounds ──
        new_frames = []

        for rnd in new_rounds:
            log.info(f"  → Round {rnd}")

            if source == "fryzigg":
                # Fryzigg fetches whole season — we filter to the round
                # Cache is busted for the current season to get fresh data
                df_rnd = self._fetch_fryzigg_round(season, rnd)

            elif source == "footywire":
                df_rnd = self.fetch_footywire(season=season, round_number=rnd)

            elif source == "afltables":
                # AFLTables doesn't support per-round — fetch season and filter
                df_all = self.fetch_afltables(season=season)
                round_col = next(
                    (c for c in df_all.columns if "Round" in c or "round" in c), None
                )
                if round_col:
                    df_rnd = df_all[
                        df_all[round_col].astype(str).str.extract(r"(\d+)")[0]
                        .pipe(pd.to_numeric, errors="coerce") == rnd
                    ]
                else:
                    df_rnd = df_all
            else:
                raise ValueError(f"Unknown source: {source}. Use 'fryzigg', 'footywire', or 'afltables'.")

            if not df_rnd.empty:
                df_rnd["_fetched_at"] = datetime.now().strftime("%Y-%m-%d")
                new_frames.append(df_rnd)
                log.info(f"     {len(df_rnd)} new rows for Round {rnd}")

        if not new_frames:
            log.info("No new data found.")
            return existing

        # ── Step 4: combine and save ──
        new_data = pd.concat(new_frames, ignore_index=True)
        updated = pd.concat([existing, new_data], ignore_index=True)

        # Deduplicate just in case
        id_cols = self._get_id_columns(updated)
        if id_cols:
            before = len(updated)
            updated = updated.drop_duplicates(subset=id_cols)
            if len(updated) < before:
                log.info(f"Removed {before - len(updated)} duplicate rows")

        updated.to_csv(master_csv, index=False)
        log.info(
            f"✅ Saved {len(updated):,} total rows "
            f"(+{len(new_data):,} new) → {master_csv}"
        )
        return updated

    def _get_latest_round(self, season: int) -> int:
        """Check Squiggle for the latest completed round in a season."""
        try:
            games = self.fetch_squiggle("games", year=season, complete=100)
            if games.empty or "round" not in games.columns:
                return 1
            rounds = pd.to_numeric(games["round"], errors="coerce").dropna()
            return int(rounds.max()) if not rounds.empty else 1
        except Exception:
            return 1

    def _fetch_fryzigg_round(self, season: int, round_number: int) -> pd.DataFrame:
        """Fetch a single round from Fryzigg (invalidates season cache for current year)."""
        cur_year = datetime.now().year
        cache_key = f"fryzigg_{season}_{round_number}.json"

        # For current season, don't cache by round (data may update)
        if season == cur_year:
            cache_key = None

        url = f"{FRYZIGG_BASE}playerstats/?season={season}&round={round_number}"
        try:
            raw = self._get(url, cache_key=cache_key)
            data = json.loads(raw)
            if isinstance(data, list):
                df = pd.DataFrame(data)
            elif isinstance(data, dict):
                df = pd.DataFrame(list(data.values())[0])
            else:
                return pd.DataFrame()

            if "round" in df.columns:
                df = df[pd.to_numeric(df["round"], errors="coerce") == round_number]
            return df
        except Exception as e:
            log.warning(f"Fryzigg round {round_number} failed: {e}")
            return pd.DataFrame()

    def _get_id_columns(self, df: pd.DataFrame) -> list:
        """Detect columns that uniquely identify a player-game row."""
        candidates = [
            ["match_id", "player_id"],
            ["Season", "Round", "ID"],
            ["season", "round", "player_id"],
            ["Date", "Playing.for", "Surname"],
        ]
        for combo in candidates:
            if all(c in df.columns for c in combo):
                return combo
        return []


# ============================================================================
#  UTILITY FUNCTIONS
# ============================================================================

def print_columns(df: pd.DataFrame, source_name: str = ""):
    """Pretty-print all columns in a DataFrame grouped by theme."""
    cols = list(df.columns)
    print(f"\n{'='*60}")
    print(f"  {source_name} — {len(df):,} rows × {len(cols)} columns")
    print(f"{'='*60}")

    groups = {
        "🪪  Identity": [c for c in cols if any(
            x in c.lower() for x in ["player", "team", "id", "name", "guernsey"]
        )],
        "📅  Match Context": [c for c in cols if any(
            x in c.lower() for x in [
                "match", "venue", "round", "season", "date", "attend",
                "home", "away", "weather", "final"
            ]
        )],
        "⚽  Core Stats": [c for c in cols if any(
            x in c.lower() for x in [
                "kick", "mark", "handball", "goal", "behind", "hitout",
                "tackle", "rebound", "clearance", "clanger", "free",
                "disposal", "inside", "brownlow"
            ]
        )],
        "🔬  Advanced Stats": [c for c in cols if any(
            x in c.lower() for x in [
                "effective", "efficiency", "metres", "intercept",
                "pressure", "contest", "ruck", "ground_ball",
                "score_inv", "time_on", "percentage", "hitout_win"
            ]
        )],
    }

    shown = set()
    for label, group in groups.items():
        unique = [c for c in group if c not in shown]
        if unique:
            print(f"\n{label}")
            for i in range(0, len(unique), 4):
                print("   " + "  |  ".join(f"{c:<30}" for c in unique[i:i+4]))
            shown.update(unique)

    remaining = [c for c in cols if c not in shown]
    if remaining:
        print(f"\n📦  Other")
        for i in range(0, len(remaining), 4):
            print("   " + "  |  ".join(f"{c:<30}" for c in remaining[i:i+4]))


# ============================================================================
#  MAIN — demonstrate the workflow
# ============================================================================

if __name__ == "__main__":
    print("""
╔══════════════════════════════════════════════════════════════╗
║         fitzRoy Python — AFL Data Fetcher Demo               ║
╚══════════════════════════════════════════════════════════════╝

  This script replicates fitzRoy's 4 data sources in Python.
  Run it any time during the season to keep your dataset current.
    """)

    fr = FitzRoyPython(data_dir="fitzroy_data", request_delay=1.5)

    # ── Demo 1: Squiggle API (instant, no scraping) ──────────────────────────
    print("\n[1/4] Squiggle — 2024 Results")
    results = fr.fetch_results(season=2024)
    if not results.empty:
        show = ["year","round","hteam","ateam","hscore","ascore","venue","is_final"]
        show = [c for c in show if c in results.columns]
        print(results[show].head(8).to_string(index=False))

    print("\n[2/4] Squiggle — 2024 Ladder")
    ladder = fr.fetch_ladder(season=2024)
    if not ladder.empty:
        show = [c for c in ["rank","team","wins","losses","percentage","pts"]
                if c in ladder.columns]
        print(ladder[show].to_string(index=False))

    print("\n[3/4] Squiggle — Round 1 Tipping Models")
    tips = fr.fetch_squiggle("tips", year=2024, round=1)
    if not tips.empty:
        show = [c for c in ["source","hteam","ateam","tip","margin","confidence"]
                if c in tips.columns]
        print(tips[show].head(10).to_string(index=False))

    # ── Demo 4: In-season update ────────────────────────────────────────────
    print("\n[4/4] In-Season Update Workflow")
    print("  Running: fr.update_season(season=2025, source='fryzigg')")
    print("  (This is what you run after every round to keep data fresh)")
    print("""
  ─── What happens when you call update_season() ───────────────────────
  1. Loads your existing master CSV (if it exists)
  2. Checks Squiggle for the latest completed round
  3. Fetches ONLY the new rounds not yet in your file
  4. Appends + deduplicates, saves back to CSV
  5. Returns the full updated DataFrame ready for your ML pipeline
  ──────────────────────────────────────────────────────────────────────

  Run this as a cron job, GitHub Action, or just manually each week:

      from fitzroy_python import FitzRoyPython
      fr = FitzRoyPython()
      df = fr.update_season(season=2025, source="fryzigg")
      print(f"Dataset: {{len(df):,}} rows, {{len(df.columns)}} columns")
    """)

    # Show the full column schema for Fryzigg (81 cols)
    print("\n[Schema] Fryzigg — 81 columns you get:")
    FRYZIGG_COLUMNS = """
  ┌─ IDENTITY ────────────────────────────────────────────────────────────┐
  │  match_id          player_id           player_first_name              │
  │  player_last_name  player_height_cm    player_weight_kg               │
  │  player_dob        player_position     player_team                    │
  │  guernsey_number   player_is_retired                                  │
  ├─ MATCH CONTEXT ───────────────────────────────────────────────────────┤
  │  venue_name        match_home_team     match_away_team                │
  │  match_date        match_local_time    match_attendance               │
  │  match_round       match_weather_temp_c  match_weather_type           │
  │  match_home_team_goals  match_home_team_behinds  match_home_team_score│
  │  match_away_team_goals  match_away_team_behinds  match_away_team_score│
  │  match_margin      match_winner        match_winner_id                │
  ├─ CORE STATS ──────────────────────────────────────────────────────────┤
  │  kicks             marks               handballs          disposals   │
  │  goals             behinds             hitouts            tackles     │
  │  rebounds          inside_fifties      clearances         clangers    │
  │  free_kicks_for    free_kicks_against  brownlow_votes                 │
  │  contested_possessions  uncontested_possessions                       │
  │  contested_marks   marks_inside_fifty  one_percenters                 │
  │  bounces           goal_assists        time_on_ground_percentage      │
  ├─ ADVANCED STATS (unique to Fryzigg) ──────────────────────────────────┤
  │  effective_disposals      disposal_efficiency_percentage              │
  │  effective_kicks          effective_handballs                         │
  │  metres_gained            intercepts            intercept_marks       │
  │  tackles_inside_fifty     score_involvements    pressure_acts         │
  │  centre_clearances        stoppage_clearances                         │
  │  hitouts_to_advantage     hitout_win_percentage                       │
  │  ruck_contests            marks_on_lead                               │
  │  contest_def_losses       contest_def_one_on_ones                     │
  │  contest_off_one_on_ones  contest_off_wins                            │
  │  def_half_pressure_acts   f50_ground_ball_gets                        │
  │  ground_ball_gets         shots_at_goal         score_launches        │
  │  turnovers                kick_ins               kick_ins_play        │
  └───────────────────────────────────────────────────────────────────────┘
    """
    print(FRYZIGG_COLUMNS)
