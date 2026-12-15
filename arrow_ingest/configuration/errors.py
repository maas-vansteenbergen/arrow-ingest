"""User-facing configuration validation errors."""

from pydantic import ValidationError


class ConfigurationError(ValueError):
    """Report invalid configuration without exposing supplied values."""


def format_validation_error(
    error: ValidationError,
    prefix: str,
    *,
    strip_location_prefix: tuple[str, ...] = (),
) -> str:
    """Format independent model errors using YAML field paths."""
    messages = {
        "missing": "Provide this required setting.",
        "extra_forbidden": "Remove this unknown setting.",
        "string_type": "Enter a string.",
        "string_too_short": "Enter a non-empty string.",
    }
    lines: list[str] = []
    for issue in error.errors(include_input=False, include_context=False, include_url=False):
        issue_location = issue["loc"]
        if issue_location[: len(strip_location_prefix)] == strip_location_prefix:
            issue_location = issue_location[len(strip_location_prefix) :]
        location = ".".join(str(part) for part in (prefix, *issue_location))
        message = messages.get(issue["type"], issue["msg"])
        lines.append(f"{location}: {message}")
    return "\n".join(lines)
