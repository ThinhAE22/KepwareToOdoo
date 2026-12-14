"""Console output adapter — logs every data point to the terminal.

Use this for testing and demo purposes. Replace with real adapters
(PostgresWriter, OdooRouter, MqttPublisher) for production.
"""

import structlog

from internal_logic.models import UNSDataPoint
from output_adapter.adapter_interface import OutputAdapter, DispatchContext

logger = structlog.get_logger()


class ConsoleAdapter(OutputAdapter):
    #Prints each data point to the console for demo/debugging.

    async def start(self) -> None:
        logger.info("console_adapter_started")


    # use this async def handle to "connect" it to the pipeline.py
    async def handle(self, point: UNSDataPoint, context: DispatchContext) -> None:
        changed = context.previous is None or context.previous.value != point.value
        stable_s = context.state.value_stable_seconds(point.topic)
        # logger.info(
        #     "uns_update",
        #     topic=point.topic,
        #     value=point.value,
        #     quality=point.quality.value,
        #     data_type=point.data_type,
        #     changed=changed,
        #     stable_s=round(stable_s, 1),
        # )

    async def flush(self) -> None:
        pass

    async def stop(self) -> None:
        logger.info("console_adapter_stopped")
