"""MQTT output adapter — buffered publisher with auto-reconnect.

handle() queues data points instantly (never blocks the pipeline).
A background task drains the queue and publishes to the broker.

If the broker is slow or down:
    - Queue absorbs backlog up to MqttConfig.buffer_size (oldest dropped if full)
    - Reconnect with exponential backoff (1s → MqttConfig.reconnect_max_delay_s)

Enable via MQTT_ENABLED=true in .env.
"""

import asyncio
import json

import aiomqtt
import structlog

from internal_logic.models import UNSDataPoint
from output_adapter.adapter_interface import OutputAdapter, DispatchContext
from internal_logic.config import MqttConfig

logger = structlog.get_logger()


class MqttPublisher(OutputAdapter):
    """Buffered MQTT publisher — handle() queues, background task publishes."""

    #initiate
    def __init__(self, config: MqttConfig) -> None:
        self._config = config
        self._client: aiomqtt.Client | None = None
        self._queue: asyncio.Queue[tuple[str, bytes]] = asyncio.Queue(maxsize=config.buffer_size)
        self._publish_task: asyncio.Task | None = None
        self._connected = False

    async def verify_reachable(self, timeout_s: float = 5.0) -> None:
        """Preflight probe — connect and disconnect to prove the broker is reachable.
        Raises on failure (bad host, auth, TLS, timeout). Uses an ephemeral client;
        does not mutate self._client or self._connected."""
        password = None
        if self._config.password is not None:
            password = self._config.password.get_secret_value()

        async def _probe() -> None:
            async with aiomqtt.Client(
                hostname=self._config.broker_host,
                port=self._config.broker_port,
                identifier=self._config.client_id,
                username=self._config.username,
                password=password,
            ):
                pass  # entering the context manager proves the connection works

        await asyncio.wait_for(_probe(), timeout=timeout_s)

    async def start(self) -> None:
        await self._connect()
        self._publish_task = asyncio.create_task(self._publish_loop())

    async def handle(self, point: UNSDataPoint, context: DispatchContext) -> None:
        """Queue the data point — never blocks the pipeline."""
        payload = json.dumps({
            "value": point.value,
            "quality": point.quality.value,
            "timestamp": point.timestamp.isoformat(),
            "data_type": point.data_type,
            "unit": point.unit,
        }).encode()

        try:
            self._queue.put_nowait((point.topic, payload))
        except asyncio.QueueFull:
            # Drop oldest to make room
            try:
                self._queue.get_nowait()
            except asyncio.QueueEmpty:
                pass
            self._queue.put_nowait((point.topic, payload))
            logger.warning("mqtt_buffer_full", dropped=1, max_buffer=self._config.buffer_size)

    async def flush(self) -> None:
        """Wait until the queue is drained."""
        if self._queue.qsize() > 0:
            await self._queue.join()

    async def stop(self) -> None:
        if self._publish_task is not None:
            self._publish_task.cancel()
            try:
                await self._publish_task
            except asyncio.CancelledError:
                pass
        await self._disconnect()

    # --- Internal ---

    async def _connect(self) -> None:
        password = None
        if self._config.password is not None:
            password = self._config.password.get_secret_value()

        self._client = aiomqtt.Client(
            hostname=self._config.broker_host,
            port=self._config.broker_port,
            identifier=self._config.client_id,
            username=self._config.username,
            password=password,
        )
        await self._client.__aenter__()
        self._connected = True
        logger.info(
            "mqtt_connected",
            broker=f"{self._config.broker_host}:{self._config.broker_port}",
            client_id=self._config.client_id,
        )

    async def _disconnect(self) -> None:
        if self._client is not None:
            await self._client.__aexit__(None, None, None)
            self._client = None
            self._connected = False
            logger.info("mqtt_disconnected")

    async def _publish_loop(self) -> None:
        """Background task — drains queue and publishes to broker."""
        while True:
            topic, payload = await self._queue.get()
            try:
                if self._client is not None and self._connected:
                    await self._client.publish(topic, payload, qos=1)
                self._queue.task_done()
            except aiomqtt.MqttError as exc:
                logger.error("mqtt_publish_error", topic=topic, error=str(exc))
                self._queue.task_done()
                self._connected = False
                await self._reconnect()

    async def _reconnect(self) -> None:
        """Exponential backoff: 1s, 2s, 4s, ... up to MqttConfig.reconnect_max_delay_s."""
        delay = 1
        while not self._connected:
            logger.info("mqtt_reconnecting", delay_s=delay)
            try:
                await self._disconnect()
                await self._connect()
            except Exception:
                await asyncio.sleep(delay)
                delay = min(delay * 2, self._config.reconnect_max_delay_s)
