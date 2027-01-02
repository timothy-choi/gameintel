"""Source adapters. NFL mapping is implemented in GI-001B.

Retrosheet/MLB mapping is implemented in GI-002A and imported from
`gameintel.adapters.mlb` so NFL public names stay unchanged.
"""

from gameintel.adapters.nfl import (
    REQUIRED_COLUMNS,
    MappingError,
    MissingColumnsError,
    map_play_row,
    raw_record_hash,
    validate_required_columns,
)

__all__ = [
    "REQUIRED_COLUMNS",
    "MappingError",
    "MissingColumnsError",
    "map_play_row",
    "raw_record_hash",
    "validate_required_columns",
]
