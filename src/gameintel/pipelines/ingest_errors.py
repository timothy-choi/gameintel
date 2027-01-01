from __future__ import annotations


class IngestionError(RuntimeError):
    """Raised when curated ingestion cannot be published as successful."""
