"""
Shared configuration for TackleIQ Prefect flows.
"""

import os
import sys

# Ensure project root is on the path so tackleiq imports work
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)
os.chdir(ROOT)

# --- Flow settings ---
DATA_DIR = "fitzroy_data"
CSV_DIR = os.path.join(DATA_DIR, "season_csvs")
REQUEST_DELAY = 1.5

# Finals round labels used by AFLTables
FINALS_ROUND_NAMES = {"EF", "QF", "SF", "PF", "GF"}
