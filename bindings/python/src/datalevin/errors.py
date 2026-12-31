"""Error types for the Datalevin Python bindings."""

from __future__ import annotations

from typing import Any


class DatalevinError(RuntimeError):
    """Base class for Datalevin binding errors."""

    def __init__(
        self,
        message: str,
        *,
        type_name: str | None = None,
        data: Any = None,
        cause: BaseException | None = None,
    ) -> None:
        super().__init__(message)
        self.type_name = type_name
        self.data = data
        self.cause = cause


class DatalevinConfigurationError(DatalevinError):
    """Raised when the binding runtime is not configured correctly."""
