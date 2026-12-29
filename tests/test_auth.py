"""Authentication fails closed."""

import pytest
from api.src import security
from fastapi import HTTPException


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "key,allow,provided,status",
    [
        ("", False, None, 503),
        ("", False, "anything", 503),
        ("", True, None, None),
        ("secret", False, None, 401),
        ("secret", True, "wrong", 401),
        ("secret", False, "secret", None),
    ],
)
async def test_require_api_key(monkeypatch, key, allow, provided, status):
    monkeypatch.setattr(security, "API_KEY", key)
    monkeypatch.setattr(security, "ALLOW_UNAUTHENTICATED", allow)
    if status is None:
        await security.require_api_key(provided)
        return
    with pytest.raises(HTTPException) as refused:
        await security.require_api_key(provided)
    assert refused.value.status_code == status
