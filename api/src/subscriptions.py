"""
DataSync - Subscription Manager
Lets downstream services register the symbols they need. The ingest service
streams every actively subscribed symbol.
"""

import logging
from typing import List

from normalize.src.models import SubscriptionRequest
from store.src.timescale import get_pool

logger = logging.getLogger("datasync.subscriptions")

_COLUMNS = "id, service_name, symbol, asset_class, is_active, subscribed_at"


async def create_subscription(body: SubscriptionRequest) -> dict:
    """Register a subscription, reactivating it if it already exists."""
    pool = await get_pool()
    row = await pool.fetchrow(
        f"""
        INSERT INTO subscriptions (service_name, symbol, asset_class, is_active)
        VALUES ($1, $2, $3, TRUE)
        ON CONFLICT (service_name, symbol) DO UPDATE
          SET is_active = TRUE, asset_class = EXCLUDED.asset_class
        RETURNING {_COLUMNS}
        """,
        body.service_name,
        body.symbol,
        body.asset_class,
    )
    logger.info(
        "Subscription created/updated: %s -> %s", body.service_name, body.symbol
    )
    return dict(row)


async def list_subscriptions(active_only: bool = True) -> List[dict]:
    """List registered subscriptions."""
    pool = await get_pool()
    rows = await pool.fetch(
        f"SELECT {_COLUMNS} FROM subscriptions "
        "WHERE is_active OR NOT $1 ORDER BY symbol, service_name",
        active_only,
    )
    return [dict(r) for r in rows]


async def delete_subscription(sub_id: int) -> bool:
    """Deactivate a subscription (soft delete). False if the id is unknown."""
    pool = await get_pool()
    result = await pool.execute(
        "UPDATE subscriptions SET is_active = FALSE WHERE id = $1", sub_id
    )
    if result == "UPDATE 0":
        return False
    logger.info("Subscription #%s deactivated", sub_id)
    return True
