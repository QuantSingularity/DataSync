"""Environment variable parsing."""

import os
from typing import List


def env_bool(name: str, default: bool) -> bool:
    raw = os.getenv(name, "").strip().lower()
    if not raw:
        return default
    return raw in {"1", "true", "yes", "on"}


def env_list(name: str, default: str) -> List[str]:
    """Comma separated list, upper-cased, with blanks and duplicates removed."""
    raw = os.getenv(name, default)
    items = (item.strip().upper() for item in raw.split(","))
    return list(dict.fromkeys(item for item in items if item))


def env_secret(name: str) -> str:
    """
    Read an API key or secret.

    Template values such as "your_newsapi_key" count as unset, so copying an
    example env file never sends a placeholder to a real provider.
    """
    value = os.getenv(name, "").strip()
    return "" if value.lower().startswith("your_") else value
