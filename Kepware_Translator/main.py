"""Kepware Translator — entry point.

Wires up: PushReceiver → Normalizer → State → Pipeline → Output Adapters

Usage:
    python main.py
"""

import asyncio
import sys

# Force SelectorEventLoop on Windows — ProactorEventLoop causes high CPU with uvicorn
if sys.platform == "win32":
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent
MAPPINGS_FILE = BASE_DIR / "uns_mappings.yaml"

import structlog

from input_adapter.push_receiver import PushReceiver
from internal_logic.config import AppConfig, MqttConfig, OdooConfig, PostgresConfig
from internal_logic.logging_setup import setup_logging
from internal_logic.normalizer import Normalizer
from internal_logic.state import UNSState
from output_adapter.adapter_factory import build_adapters
from output_adapter.adapter_interface import TagBroadcaster
from output_adapter.localhost_endpoint.dashboard import Dashboard

logger = structlog.get_logger()


async def main() -> None:
    # --- Load config from .env ---
    config = AppConfig()

    # --- Configure logging (console + rotating file for WARNING+) ---
    log_path = setup_logging(config, BASE_DIR)
    logger.info("log_file_configured", path=str(log_path))

    # C1: Refuse to start without an API key
    if not config.api_key.get_secret_value():
        logger.error("FATAL: IOT_GATEWAY_API_KEY is not set — refusing to start without auth")
        sys.exit(1)

    # --- Load tag mappings from YAML ---
    normalizer = Normalizer.from_yaml(MAPPINGS_FILE)

    # --- State + Dashboard + Pipeline ---
    state = UNSState()
    dashboard = Dashboard(state)
    mqtt_config = MqttConfig()
    odoo_config = OdooConfig()
    postgres_config = PostgresConfig()

    adapters = await build_adapters(mqtt_config, odoo_config, postgres_config)

    broadcaster = TagBroadcaster(state=state, adapters=adapters)
    await broadcaster.start()

    # --- Callback: raw tag → normalize → broadcast ---
    async def on_raw_tag(raw_tag):
        point = normalizer.normalize(raw_tag)
        if point is not None:
            await broadcaster.broadcast(point)

    # --- Start push receiver ---
    receiver = PushReceiver(config, dashboard)
    await receiver.start(callback=on_raw_tag)

    logger.info(
        "translator_running",
        host=config.http_host,
        port=config.http_port,
        mappings=normalizer.mapping_count,
    )

    # --- Background staleness + push-health monitor (C4) ---
    async def staleness_loop():
        # Three states: None (no push ever observed), "pushing", "stalled".
        # Log only on state changes so a stable state stays quiet. The None
        # start handles the case where Kepware pushes briefly and stops before
        # the first check — otherwise the True→False edge is never observed.
        last_logged_state: str | None = None
        while True:
            await asyncio.sleep(config.staleness_check_interval_s) #set stalessness interval

            # Per-topic staleness — unchanged
            stale = state.check_staleness()
            for point in stale:
                logger.warning(
                    "stale_topic",
                    topic=point.topic,
                    max_stale_s=point.max_stale_s,
                    plc_tag=point.plc_tag,
                )

            # Kepware push health
            seconds_since = receiver.seconds_since_last_push()
            if seconds_since is None:
                current_state = None  # never received a push yet, nothing to say
            elif receiver.is_kepware_pushing():
                current_state = "pushing"
            else:
                current_state = "stalled"

            if current_state is not None and current_state != last_logged_state:
                if current_state == "pushing":
                    logger.warning(
                        "kepware_recovered",
                        seconds_since_last_push=seconds_since,
                    )
                else:
                    logger.error(
                        "kepware_push_stalled",
                        seconds_since_last_push=seconds_since,
                        timeout_s=config.kepware_push_timeout_s,
                    )
                last_logged_state = current_state

    staleness_task = asyncio.create_task(staleness_loop())

    # --- Keep running until Ctrl+C ---
    try:
        while True:
            await asyncio.sleep(1)
    except (KeyboardInterrupt, asyncio.CancelledError):
        staleness_task.cancel()

    # --- Graceful shutdown ---
    logger.info("shutting_down")
    await receiver.stop()
    await broadcaster.stop()
    logger.info("shutdown_complete")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
