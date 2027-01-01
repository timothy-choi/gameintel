from __future__ import annotations


class AcquisitionError(RuntimeError):
    """Raised when a raw acquisition cannot be published as successful."""
