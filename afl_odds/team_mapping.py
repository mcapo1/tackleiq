"""
Team name normalisation -- maps bookmaker/source team names to canonical TackleIQ names.

The canonical names match what's stored in the Game table (from AFL API / AFLTables).
"""

# Canonical team names used in the TackleIQ database
CANONICAL_TEAMS = [
    "Adelaide", "Brisbane Lions", "Carlton", "Collingwood",
    "Essendon", "Fremantle", "Geelong", "Gold Coast",
    "GWS", "Hawthorn", "Melbourne", "North Melbourne",
    "Port Adelaide", "Richmond", "St Kilda", "Sydney",
    "West Coast", "Western Bulldogs",
]

# Map variant names -> canonical name
_TEAM_ALIASES: dict[str, str] = {
    # Full names (AusSportsBetting, OddsPortal, some bookmakers)
    "Adelaide Crows": "Adelaide",
    "Adelaide": "Adelaide",
    "Brisbane": "Brisbane Lions",
    "Brisbane Lions": "Brisbane Lions",
    "Carlton Blues": "Carlton",
    "Carlton": "Carlton",
    "Collingwood Magpies": "Collingwood",
    "Collingwood": "Collingwood",
    "Essendon Bombers": "Essendon",
    "Essendon": "Essendon",
    "Fremantle Dockers": "Fremantle",
    "Fremantle": "Fremantle",
    "Geelong Cats": "Geelong",
    "Geelong": "Geelong",
    "Gold Coast Suns": "Gold Coast",
    "Gold Coast": "Gold Coast",
    "Greater Western Sydney": "GWS",
    "Greater Western Sydney Giants": "GWS",
    "GWS Giants": "GWS",
    "GWS": "GWS",
    "Hawthorn Hawks": "Hawthorn",
    "Hawthorn": "Hawthorn",
    "Melbourne Demons": "Melbourne",
    "Melbourne": "Melbourne",
    "North Melbourne Kangaroos": "North Melbourne",
    "North Melbourne": "North Melbourne",
    "Kangaroos": "North Melbourne",
    "Port Adelaide Power": "Port Adelaide",
    "Port Adelaide": "Port Adelaide",
    "Richmond Tigers": "Richmond",
    "Richmond": "Richmond",
    "St Kilda Saints": "St Kilda",
    "St Kilda": "St Kilda",
    "Sydney Swans": "Sydney",
    "Sydney": "Sydney",
    "West Coast Eagles": "West Coast",
    "West Coast": "West Coast",
    "Western Bulldogs": "Western Bulldogs",
    "Footscray": "Western Bulldogs",
    "Bulldogs": "Western Bulldogs",
}

# Build case-insensitive lookup
_TEAM_LOOKUP: dict[str, str] = {k.lower().strip(): v for k, v in _TEAM_ALIASES.items()}


def normalise_team(name: str) -> str:
    """
    Convert a team name from any source to the canonical TackleIQ name.

    Args:
        name: team name from a bookmaker/data source

    Returns:
        canonical team name

    Raises:
        ValueError: if the team name can't be matched
    """
    if not name:
        raise ValueError("Empty team name")

    key = name.lower().strip()

    # Direct match
    if key in _TEAM_LOOKUP:
        return _TEAM_LOOKUP[key]

    # Partial match (e.g. "Crows" -> "Adelaide")
    for alias, canonical in _TEAM_LOOKUP.items():
        if key in alias or alias in key:
            return canonical

    raise ValueError(f"Unknown team name: {name!r}")
