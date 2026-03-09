# get_afl_data.py
# Run: python get_afl_data.py

import sys
from fitzroy_python import FitzRoyPython

fr = FitzRoyPython()

# ── Change these ──────────────────────────────────────────────────────────────
SEASON = 2026
SOURCES = ["fryzigg", "afltables", "footywire"]  # tried in order
# ─────────────────────────────────────────────────────────────────────────────

df = None
used_source = None

for source in SOURCES:
    print(f"\nFetching AFL data — {SEASON} season ({source})\n")
    try:
        if source == "fryzigg":
            df = fr.fetch_fryzigg(season=SEASON)
        elif source == "afltables":
            df = fr.fetch_afltables(season=SEASON)
        elif source == "footywire":
            df = fr.fetch_footywire(season=SEASON)
    except Exception as e:
        print(f"  {source} failed: {e}")
        df = None

    if df is not None and not df.empty:
        used_source = source
        break
    print(f"  {source} returned no data, trying next source...")

if df is None or df.empty:
    print("\nAll sources failed. No data retrieved.")
    sys.exit(1)

print(f"\nSource  : {used_source}")
print(f"Rows    : {len(df):,}")
print(f"Columns : {len(df.columns)}")

# Detect round column (different sources use different names)
round_col = next((c for c in df.columns if c.lower() in ["match_round", "round", "round_number"]), None)
if round_col:
    print(f"Rounds  : {sorted(df[round_col].dropna().unique())}")

# Show sample with whatever columns are available
sample_cols = [
    "player_first_name", "player_last_name", "player_team", "match_round",
    "First.name", "Surname", "Playing.for", "Round",
    "kicks", "marks", "goals", "disposals",
    "Kicks", "Marks", "Goals",
]
available = [c for c in sample_cols if c in df.columns]
if available:
    print(f"\nSample:\n{df[available].head(10).to_string(index=False)}")

# Save
out = f"afl_{SEASON}.csv"
df.to_csv(out, index=False)
print(f"\nSaved -> {out}")
