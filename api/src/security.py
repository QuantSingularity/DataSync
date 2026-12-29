"""API key authentication."""

import os
import secrets
from typing import Optional

from fastapi import HTTPException, Security
from fastapi.security import APIKeyHeader

# Read as is: unlike provider keys, any non-empty value must switch auth on.
API_KEY = os.getenv("API_KEY", "").strip()
# Without a key, data routes are refused unless this opts out of authentication.
ALLOW_UNAUTHENTICATED = os.getenv("ALLOW_UNAUTHENTICATED", "").strip().lower() == "true"

_header = APIKeyHeader(name="X-API-Key", auto_error=False)


async def require_api_key(provided: Optional[str] = Security(_header)) -> None:
    if not API_KEY:
        if ALLOW_UNAUTHENTICATED:
            return
        raise HTTPException(
            503, "Set API_KEY, or ALLOW_UNAUTHENTICATED=true to run without one"
        )
    if not secrets.compare_digest((provided or "").encode(), API_KEY.encode()):
        raise HTTPException(401, "Missing or invalid X-API-Key header")
