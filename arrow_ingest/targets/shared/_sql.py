"""Shared SQL identifier helpers."""


def quoted_identifier(identifier: str) -> str:
    return '"' + identifier.replace('"', '""') + '"'
