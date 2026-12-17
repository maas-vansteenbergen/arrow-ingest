"""Upsert operations and configuration."""

from importlib import import_module
from typing import Any

__all__ = [
    "key_match_condition",
    "quoted_identifier",
    "validate_incoming_keys",
    "validate_key_fields",
]


def __getattr__(name: str) -> Any:
    if name not in __all__:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    operation = import_module(".operation", __name__)
    value = getattr(operation, name)
    globals()[name] = value
    return value
