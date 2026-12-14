"""Factory for output adapters — instantiates adapters and validates external
dependencies (e.g., MQTT broker reachability) before returning the adapter list.

On a preflight failure for any required external service, logs FATAL and calls
sys.exit(1). Better to refuse to start than to silently drop messages.

Add new adapters (Postgres, Odoo, ...) as additional conditional blocks.
"""

import sys

import structlog

from internal_logic.config import MqttConfig, OdooConfig, PostgresConfig
from output_adapter.adapter_interface import OutputAdapter
from output_adapter.adapters.console_adapter import ConsoleAdapter
from output_adapter.adapters.mqtt_adapter import MqttPublisher
from output_adapter.adapters.odoo_adapter import OdooRouter
from output_adapter.adapters.postgres_adapter import PostgresRouter

logger = structlog.get_logger()


async def build_adapters(
    mqtt_config: MqttConfig,
    odoo_config: OdooConfig | None = None,
    postgres_config: PostgresConfig | None = None,
) -> list[OutputAdapter]:
    """Build the list of output adapters based on enabled configs.

    ConsoleAdapter is always included. MqttPublisher is added if MQTT_ENABLED=true
    AND its broker passes a reachability preflight; otherwise a FATAL is logged
    and the process exits. OdooRouter is added if ODOO_ENABLED=true (no network
    preflight — the adapter is event-driven and tolerates transient Odoo
    unavailability). PostgresRouter is added if VOLARE_DB_ENABLED=true AND its
    reachability preflight (open + SELECT 1) succeeds; failure is FATAL like
    MQTT. Once running, registered recorders fall through to a shared JSONL
    sink if an INSERT fails, so transient outages don't lose factory events.
    """
    adapters: list[OutputAdapter] = [ConsoleAdapter()]

    if mqtt_config.enabled:
        mqtt_adapter = MqttPublisher(mqtt_config)
        broker = f"{mqtt_config.broker_host}:{mqtt_config.broker_port}"
        try:
            await mqtt_adapter.verify_reachable()
            logger.info("mqtt_preflight_ok", broker=broker)
        except Exception as exc:
            logger.error(
                "FATAL: MQTT broker unreachable — refusing to start",
                broker=broker,
                error=str(exc),
            )
            sys.exit(1)
        adapters.append(mqtt_adapter)
    else:
        logger.info("mqtt_disabled", note="MQTT_ENABLED=false — skipping MQTT adapter")

    # Build Postgres first — OdooRouter takes an optional reference to it so
    # PalletizeWorkflow can query the change-log on each qbNextTransfer pulse.
    pg_router: PostgresRouter | None = None
    if postgres_config is not None and postgres_config.enabled:
        pg_router = PostgresRouter(postgres_config)
        dsn = (
            f"{postgres_config.host}:{postgres_config.port}/"
            f"{postgres_config.db}"
        )
        try:
            await pg_router.verify_reachable()
            logger.info("postgres_preflight_ok", dsn=dsn)
        except Exception as exc:
            logger.error(
                "FATAL: Postgres unreachable — refusing to start",
                dsn=dsn,
                user=postgres_config.writer_user,
                error=str(exc),
            )
            sys.exit(1)
    else:
        logger.info(
            "postgres_disabled",
            note="VOLARE_DB_ENABLED=false — skipping Postgres router",
        )

    if odoo_config is not None and odoo_config.enabled:
        adapters.append(OdooRouter(odoo_config, postgres_router=pg_router))
    else:
        logger.info("odoo_disabled", note="ODOO_ENABLED=false — skipping Odoo router")

    if pg_router is not None:
        adapters.append(pg_router)

    return adapters
