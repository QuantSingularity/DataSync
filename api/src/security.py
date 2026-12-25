"""Optional API key authentication."""

import os
import secrets
from typing import Optional

from fastapi import HTTPException, Security
from fastapi.security import APIKeyHeader

# Read as is: unlike provider keys, any non-empty value must switch auth on.
API_KEY = os.getenv("API_KEY", "").strip()

_header = APIKeyHeader(name="X-API-Key", auto_error=False)


async def require_api_key(provided: Optional[str] = Security(_header)) -> None:
    """Enforced only when API_KEY is configured."""
    if API_KEY and not secrets.compare_digest(
        (provided or "").encode(), API_KEY.encode()
    ):
        raise HTTPException(401, "Missing or invalid X-API-Key header")
