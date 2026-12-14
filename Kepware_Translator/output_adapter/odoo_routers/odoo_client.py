"""Shared httpx.AsyncClient factory for Odoo workflow modules.

Mirrors SCADA2Odoo/app/OdooPostFunctions/odooClient.py, but async —
the Kepware middleware runs inside asyncio; a sync httpx client would
block the event loop and stall the ingestion pipeline.
"""

import httpx

from internal_logic.config import OdooConfig


def create_client(config: OdooConfig) -> httpx.AsyncClient:
    """Build an AsyncClient preconfigured for the Odoo JSON-RPC base URL.

    Caller owns the client lifetime (adapter calls aclose() on shutdown).
    """
    return httpx.AsyncClient(
        base_url=f"{config.base_url.rstrip('/')}/json/2",
        headers={
            "Content-Type": "application/json",
            "Authorization": config.api_token.get_secret_value(),
        },
        timeout=config.timeout_s,
    )
