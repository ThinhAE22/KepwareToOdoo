"""Postgres output adapter — thin dispatcher for per-table recorders.

  - The adapter (PostgresRouter) runs verify_reachable() at preflight, and exposes a single shared
    FailedEventsLog (JSONL sink) used as the fallback when an INSERT can't reach the database.
  - Per-table recorders live under output_adapter/postgres_routers/, each
    advertising one or more `triggers: dict[str, RecordHandler]`.
    Recorders own the SQL + the row shape for their table.
  - To support a new table: (1) create the table in Postgres
    out-of-band (DBA, init script, ops process); (2) write a
    Recorder class whose `triggers` property maps UNS topics to
    handlers and whose INSERT SQL matches the table schema;
    (3) register the recorder by passing it via the `recorders=`
    constructor argument, or by adding it to the default list
    below. No PostgresRouter dispatch logic changes required —
    every registered recorder's triggers are merged into the
    routing table uniformly.

Connection handling — reconnect + multi-endpoint failover:

  - A `PostgresConnectionManager` owns the live connection and repairs it at
    point-of-use. A dropped connection (network blip, DB restart, standby
    promotion) is detected and reconnected instead of degrading the process
    for its whole lifetime.
  - Multiple writable endpoints (primary + optional HA standbys, from
    `PostgresConfig.endpoints()`) are tried in order. Failover is STICKY: once
    on a standby we stay there until it also fails. On a connection-level error
    the manager fails over and retries the statement once; ordinary query
    errors (bad SQL, missing table, schema drift) are NOT failover events —
    they'd fail identically on every endpoint and go straight to the fallback.

Failure handling is uniform across recorders:

  - No endpoint reachable -> the INSERT is written to the JSONL fallback with
    the manager's error string; reads return [].
  - INSERT raised for a non-connection reason (missing table, schema drift,
    permission) -> JSONL fallback receives the row + the error string.
  - JSONL append failed itself -> logged loud at error level; that's
    the last line of defense, can't recover further.

Schema is not the adapter's responsibility — recorders document the
expected row shape in their docstrings; the database is provisioned
out-of-band (DBA, init script, ops process). verify_reachable() only
confirms the database is reachable + the writer can run SELECT 1.

Enable via VOLARE_DB_ENABLED=true in .env.
"""

import asyncio
import json
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Protocol

import psycopg
import structlog

from internal_logic.config import PostgresConfig, PostgresEndpoint
from internal_logic.models import UNSDataPoint
from output_adapter.adapter_interface import DispatchContext, OutputAdapter

logger = structlog.get_logger()


# Resolve the project root once at module load — same convention used by
# main.py (BASE_DIR = Kepware_Translator/). The JSONL fallback path is
# anchored here unless the user supplies an absolute path.
_BASE_DIR = Path(__file__).resolve().parents[2]


# Shape of every recorder handler. Mirrors Odoo's StepHandler triple:
#   (point, dispatch_context, postgres_context) -> None
RecordHandler = Callable[
    [UNSDataPoint, DispatchContext, "PostgresDispatchContext"],
    Awaitable[None],
]


class Recorder(Protocol):
    """Structural contract every Postgres recorder must satisfy.

    A recorder is a small unit that knows about one or more UNS topics,
    one Postgres table, and the SQL that bridges them. The router
    merges every recorder's `triggers` dict into one flat routing table
    at __init__ time.
    """

    @property
    def triggers(self) -> dict[str, RecordHandler]: ...


# --------------------------- failed events sink ----------------------------


class FailedEventsLog:
    """JSONL fallback shared by every recorder.

    One file (default failed_rearing_pallet_events.jsonl under
    Kepware_Translator/; override via VOLARE_DB_FAILED_EVENTS_PATH —
    absolute paths honored as-is, relative paths resolved against
    Kepware_Translator/). Each line is one JSON object:

        {
            "table":       <table name>,
            "row":         <recorder-supplied dict, JSON-serializable>,
            "error":       <error string or sentinel like "no_db_connection">,
            "recorded_at": <ISO-8601 UTC timestamp at fallback-write time>
        }

    Replay is manual today — write a script that reads the JSONL and
    re-INSERTs as the writer; auto-replay needs idempotency tracking
    that's out of scope.
    """

    def __init__(self, path: Path) -> None:
        self._path = path
        self._lock = asyncio.Lock()

    @property
    def path(self) -> Path:
        return self._path

    async def append(
        self, table: str, row: dict[str, Any], error: str
    ) -> None:
        line: dict[str, Any] = {
            "table": table,
            "row": _json_safe(row),
            "error": error,
            "recorded_at": datetime.now(timezone.utc).isoformat(),
        }
        async with self._lock:
            try:
                self._path.parent.mkdir(parents=True, exist_ok=True)
                with self._path.open("a", encoding="utf-8") as fh:
                    fh.write(json.dumps(line) + "\n")
            except Exception as exc:
                logger.error(
                    "postgres_failed_events_write_error",
                    path=str(self._path),
                    error=str(exc),
                    line=line,
                )


def _json_safe(row: dict[str, Any]) -> dict[str, Any]:
    """Coerce datetime values in `row` to ISO-8601 so json.dumps doesn't
    choke. Other types are passed through as-is — the recorder is
    expected to supply scalar / string-like fields."""
    out: dict[str, Any] = {}
    for k, v in row.items():
        if isinstance(v, datetime):
            out[k] = v.astimezone(timezone.utc).isoformat()
        else:
            out[k] = v
    return out


# ----------------------- connection manager (HA) ---------------------------


class PostgresConnectionManager:
    """Owns the live Postgres connection and fails over across endpoints.

    Replaces the old "connect once in start(), never re-establish" model. A
    dropped connection (network blip, DB restart, standby promotion) used to
    leave a dead-but-not-None connection that silently diverted every INSERT
    to the JSONL sink and returned [] for every read for the rest of the
    process lifetime. The manager instead repairs the connection at
    point-of-use.

    Endpoints (primary + optional writable HA standbys) are tried in the order
    `PostgresConfig.endpoints()` returns them, starting from whichever is
    currently active. Failover is STICKY: once we move to a standby we stay
    there until it also fails; we do not hop back to the primary on our own (a
    recovered primary is only re-selected if the active standby later dies and
    the retry cycle wraps back around to it).

    All connection use and reconnects happen under one lock, so reads, writes,
    and reconnects never race on the shared AsyncConnection.
    """

    # Connection-level failures worth failing over + retrying. Ordinary query
    # errors (UndefinedTable, etc.) are deliberately excluded — they'd fail on
    # every endpoint, so they propagate to the caller's fallback instead.
    _CONN_ERRORS = (psycopg.OperationalError, psycopg.InterfaceError)

    def __init__(self, endpoints: list[PostgresEndpoint]) -> None:
        if not endpoints:
            raise ValueError("PostgresConnectionManager needs >= 1 endpoint")
        self._endpoints = endpoints
        self._conn: psycopg.AsyncConnection | None = None
        self._active_idx = 0
        self._lock = asyncio.Lock()

    @property
    def endpoints(self) -> list[PostgresEndpoint]:
        return self._endpoints

    @property
    def active_label(self) -> str:
        return self._endpoints[self._active_idx].label

    @staticmethod
    async def _connect(ep: PostgresEndpoint) -> psycopg.AsyncConnection:
        return await psycopg.AsyncConnection.connect(
            host=ep.host,
            port=ep.port,
            dbname=ep.db,
            user=ep.user,
            password=ep.password.get_secret_value(),
            connect_timeout=ep.connect_timeout_s,
            autocommit=True,
        )

    def _is_live(self) -> bool:
        return (
            self._conn is not None
            and not self._conn.closed
            and not getattr(self._conn, "broken", False)
        )

    async def _reconnect(self) -> psycopg.AsyncConnection | None:
        """Reconnect, failing over across endpoints. Caller holds the lock.

        Tries endpoints starting at the active index and wrapping around, so
        the current (sticky) endpoint is preferred and failover advances to the
        next reachable one. Returns the new connection, or None if every
        endpoint is unreachable.
        """
        if self._conn is not None:
            try:
                await self._conn.close()
            except Exception:
                pass
            self._conn = None

        n = len(self._endpoints)
        for offset in range(n):
            idx = (self._active_idx + offset) % n
            ep = self._endpoints[idx]
            try:
                conn = await self._connect(ep)
            except Exception as exc:
                logger.warning(
                    "postgres_endpoint_unreachable",
                    endpoint=ep.label,
                    host=ep.host,
                    port=ep.port,
                    error=str(exc),
                )
                continue
            if idx != self._active_idx:
                logger.warning(
                    "postgres_failover",
                    host=ep.host,
                    port=ep.port,
                    **{
                        "from": self._endpoints[self._active_idx].label,
                        "to": ep.label,
                    },
                )
            else:
                logger.info(
                    "postgres_reconnected", endpoint=ep.label, host=ep.host
                )
            self._conn = conn
            self._active_idx = idx
            return conn

        logger.error(
            "postgres_all_endpoints_unreachable",
            endpoints=[e.label for e in self._endpoints],
        )
        return None

    async def _acquire_locked(self) -> psycopg.AsyncConnection | None:
        """Return a live connection, reconnecting if needed. Caller holds lock."""
        if self._is_live():
            return self._conn
        return await self._reconnect()

    async def open(self) -> psycopg.AsyncConnection | None:
        """Establish the initial connection at startup (best-effort)."""
        async with self._lock:
            return await self._acquire_locked()

    async def close(self) -> None:
        async with self._lock:
            if self._conn is not None:
                try:
                    await self._conn.close()
                except Exception as exc:
                    logger.error("postgres_router_close_error", error=str(exc))
                self._conn = None

    async def execute(self, sql: str, params: tuple | list) -> None:
        """Run a statement, failing over + retrying once on a conn-level error.

        Raises if no endpoint is reachable, or if the statement fails for a
        non-connection reason — the caller (dispatch context) turns that into
        a JSONL fallback.
        """
        async with self._lock:
            conn = await self._acquire_locked()
            if conn is None:
                raise RuntimeError("no reachable Postgres endpoint")
            try:
                async with conn.cursor() as cur:
                    await cur.execute(sql, params)
            except self._CONN_ERRORS as exc:
                logger.warning("postgres_conn_error_retrying", error=str(exc))
                conn = await self._reconnect()
                if conn is None:
                    raise
                async with conn.cursor() as cur:
                    await cur.execute(sql, params)

    async def fetch_all(
        self, sql: str, params: tuple | list = ()
    ) -> list[tuple]:
        """Read every row, failing over + retrying once on a conn-level error.

        Raises on persistent failure — the caller turns that into [].
        """
        async with self._lock:
            conn = await self._acquire_locked()
            if conn is None:
                raise RuntimeError("no reachable Postgres endpoint")
            try:
                async with conn.cursor() as cur:
                    await cur.execute(sql, params)
                    return await cur.fetchall()
            except self._CONN_ERRORS as exc:
                logger.warning("postgres_conn_error_retrying", error=str(exc))
                conn = await self._reconnect()
                if conn is None:
                    raise
                async with conn.cursor() as cur:
                    await cur.execute(sql, params)
                    return await cur.fetchall()


# --------------------------- dispatch context ------------------------------


@dataclass
class PostgresDispatchContext:
    """Context passed alongside each UNS event to a recorder handler.

    Bundles the shared infrastructure (connection manager + fallback) so a
    recorder doesn't have to know how to reach any of it — it just calls
    execute_or_fallback() with its own SQL + params + the fallback shape, and
    the context handles reconnect/failover (via the manager) and the JSONL
    sink. Created fresh per dispatch, but the manager it points at is shared
    and long-lived, so it always uses the current (possibly failed-over)
    connection.
    """

    manager: "PostgresConnectionManager"
    fallback: FailedEventsLog

    async def execute_or_fallback(
        self,
        table: str,
        sql: str,
        params: tuple | list,
        row_for_fallback: dict[str, Any],
    ) -> bool:
        """Run the parameterized INSERT, or write the row to the JSONL
        fallback if no endpoint is reachable or the INSERT raises.

        The manager reconnects / fails over transparently; the row only
        reaches the fallback when that fails too. Logs every outcome so
        operators can see events flowing without querying the table:
          - postgres_row_inserted (info)     — INSERT succeeded
          - postgres_row_to_fallback (error) — JSONL written, INSERT failed

        Returns True on a successful INSERT, False if the row went to
        fallback.
        """
        try:
            await self.manager.execute(sql, params)
        except Exception as exc:
            await self.fallback.append(table, row_for_fallback, str(exc))
            logger.error(
                "postgres_row_to_fallback",
                table=table,
                reason="insert_failed",
                error=str(exc),
                row=_json_safe(row_for_fallback),
            )
            return False
        logger.info(
            "postgres_row_inserted",
            table=table,
            row=_json_safe(row_for_fallback),
        )
        return True

    async def query_all(
        self, sql: str, params: tuple | list = ()
    ) -> list[tuple]:
        """Read-only fetch — return every row.

        Goes through the same manager (reconnect + failover) as
        execute_or_fallback, so reads and writes serialize and share the
        active connection. Returns [] (not None) if no endpoint is reachable
        or the query raises, so callers can treat "no rows" and "no DB"
        identically when that's the right call. Errors are logged loud; pick a
        different primitive if you need to distinguish them from empty result
        sets.
        """
        try:
            return await self.manager.fetch_all(sql, params)
        except Exception as exc:
            logger.error("postgres_query_failed", sql=sql, error=str(exc))
            return []


# ------------------------------ the router ---------------------------------


class PostgresRouter(OutputAdapter):
    """Central dispatcher that routes UNS events to registered recorders.

    Owns the shared resources (AsyncConnection, db_lock, fallback log)
    and a flat topic -> handler routing table. Adding a recorder that
    listens on a brand-new topic is purely a registration change — no
    code in this class needs to know about it.

    Multiple recorders may bind to the same topic — every registered
    handler runs on each event. This lets a "press summary" recorder
    and a "change log" recorder coexist on the same trigger topic
    without one shadowing the other. (OdooRouter is single-handler
    per topic because workflow side-effects are non-idempotent;
    Postgres recorders are append-only and safely composable.)
    """

    def __init__(
        self,
        config: PostgresConfig,
        recorders: list[Recorder] | None = None,
    ) -> None:
        self._config = config
        # Connection manager owns the live connection + reconnect/failover
        # across the configured endpoints (primary + optional HA standbys).
        self._manager = PostgresConnectionManager(config.endpoints())

        # Resolve fallback path relative to BASE_DIR if not absolute.
        configured = Path(config.failed_events_path)
        fallback_path = (
            configured if configured.is_absolute()
            else _BASE_DIR / configured
        )
        self._fallback = FailedEventsLog(fallback_path)

        # Default recorder list — all 4 palletize variants (production,
        # pupae, incubation, empty box pallet), each writing to its OWN
        # pair of tables (per-variant tables, mirror of the harvest depal
        # block below). Two recorder types per variant:
        #   - press summary  -> <variant summary table>   (1 row per trigger rising edge)
        #   - change log     -> <variant>_changes          (1 row per value change)
        # Per-variant DDL lives in `table_initiate/` — run those once
        # before starting the middleware to provision the tables.
        #
        # Naming note: the recorder classes are still called
        # `RearingPalletProduction*` for historical reasons. They are
        # parameterized by `topic_prefix` + `table` and have no
        # production-specific logic, so they serve all 3 variants
        # without modification.
        if recorders is not None:
            self._recorders: list[Recorder] = recorders
        else:
            # Local imports avoid a top-level cycle: the recorders
            # import from this module for typing.
            from output_adapter.postgres_routers.rearing_pallet_production_recorder import (  # noqa: E501
                RearingPalletProductionRecorder,
            )
            from output_adapter.postgres_routers.rearing_pallet_production_change_recorder import (  # noqa: E501
                RearingPalletProductionChangeRecorder,
            )
            from output_adapter.postgres_routers.depalletize_hlf_recorder import (  # noqa: E501
                DepalletizeHLFRecorder,
            )
            from output_adapter.postgres_routers.depalletize_hlf_change_recorder import (  # noqa: E501
                DepalletizeHLFChangeRecorder,
            )
            # NB: relocated to input_adapter/ (2026-06-17) — it reads the
            # UNS stream; the file lives in the input layer though it is
            # still dispatched here as a Postgres recorder.
            from input_adapter.stabilized_value_recorder import (  # noqa: E501
                StabilizedValueRecorder,
            )
            # All variants log their settled weight into ONE shared table,
            # gated on qbNextTransfer (rising edge). Differentiated by the
            # topic / topic_prefix columns. DDL: table_initiate/stabilized_values.py.
            STABILIZED_TABLE = "stabilized_values"
            from output_adapter.postgres_routers.rearing_pallet_production_change_recorder import (  # noqa: E501
                DEFAULT_TOPIC_SUFFIXES,
                STAGE_TOPIC_SUFFIXES,
            )
            # Simulated-block variants: summary row on trigger/cmd, close
            # + weight gate on next_transfer/cmd.
            SIM = ("trigger/cmd/value", "next_transfer/cmd/value", DEFAULT_TOPIC_SUFFIXES)
            # Real LWT_WS tags (start/middle/end stage model): summary row on
            # start (xRobotPalDone), close + weight gate on middle (xStrapDone).
            # end (xAGV_Complete = AGV left, station empty) is audit only.
            STAGE = ("start/cmd/value", "middle/cmd/value", STAGE_TOPIC_SUFFIXES)
            palletize_variants = (
                ("palletize",            "rearing_pallet_production", "rearing_pallet_production_changes", STAGE),
                ("palletize_pupae",      "rearing_pallet_pupae",      "rearing_pallet_pupae_changes",      SIM),
                ("palletize_incubation", "rearing_pallet_incubation", "rearing_pallet_incubation_changes", STAGE),
                ("palletize_empty_box",  "empty_box_pallet",          "empty_box_pallet_changes",          SIM),
            )
            self._recorders = []
            for suffix, summary_table, changes_table, topics in palletize_variants:
                summary_suffix, gate_suffix, change_suffixes = topics
                prefix = f"volare/volare01/op/hmi01/{suffix}"
                self._recorders.append(
                    RearingPalletProductionRecorder(
                        topic_prefix=prefix,
                        table=summary_table,
                        trigger_suffix=summary_suffix,
                    )
                )
                self._recorders.append(
                    RearingPalletProductionChangeRecorder(
                        topic_prefix=prefix,
                        table=changes_table,
                        topic_suffixes=change_suffixes,
                    )
                )
                self._recorders.append(
                    StabilizedValueRecorder(
                        topic_prefix=prefix,
                        table=STABILIZED_TABLE,
                        gate_suffix=gate_suffix,
                    )
                )
            # Real-tag palletize stations (WS1/WS2): settled weight + RFID per
            # pallet -> pallet_readings (quality log + MO pairing source for
            # PalletizeStationWorkflow). Runs regardless of ODOO_ENABLED.
            from input_adapter.pallet_reading import PALLET_STATIONS
            from input_adapter.pallet_reading_recorder import PalletReadingRecorder
            for station_cfg in PALLET_STATIONS.values():
                self._recorders.append(PalletReadingRecorder(station_cfg))
            # Harvest depalletize variants — one station each today. Add
            # more prefixes here for multi-station setups (hmi02, etc.).
            # Recorder classes are parameterized by `topic_prefix` + `table`.
            harvest_variants = (
                ("depalletize_HLF",   "depalletize_hlf",   "depalletize_hlf_changes"),
            )
            for suffix, summary_table, changes_table in harvest_variants:
                prefix = f"volare/volare01/op/hmi01/{suffix}"
                self._recorders.append(
                    DepalletizeHLFRecorder(
                        topic_prefix=prefix,
                        table=summary_table,
                    )
                )
                self._recorders.append(
                    DepalletizeHLFChangeRecorder(
                        topic_prefix=prefix,
                        table=changes_table,
                    )
                )
                self._recorders.append(
                    StabilizedValueRecorder(
                        topic_prefix=prefix,
                        table=STABILIZED_TABLE,
                    )
                )

            # Harvest Combined (HC) — a single station with TWO audit tables
            # (depal side + thermal/batch side), no per-trigger summary. The
            # HC workflow closes on the WS-session falling edge and sources
            # RFIDs back out of `depalletize_hc`. Settled weight is logged per
            # rearing pallet, gated on qbBatchDone (HC has no qbNextTransfer
            # close). See depalletize_hc_change_recorder.py.
            from output_adapter.postgres_routers.depalletize_hc_change_recorder import (  # noqa: E501
                DepalletizeHCChangeRecorder,
                DEPAL_TOPIC_SUFFIXES,
                BATCH_TOPIC_SUFFIXES,
            )
            hc_prefix = "volare/volare01/op/hmi01/depalletize_HC"
            self._recorders.append(
                DepalletizeHCChangeRecorder(
                    topic_prefix=hc_prefix,
                    table="depalletize_hc",
                    topic_suffixes=DEPAL_TOPIC_SUFFIXES,
                )
            )
            self._recorders.append(
                DepalletizeHCChangeRecorder(
                    topic_prefix=hc_prefix,
                    table="depalletize_hc_batch",
                    topic_suffixes=BATCH_TOPIC_SUFFIXES,
                )
            )
            self._recorders.append(
                StabilizedValueRecorder(
                    topic_prefix=hc_prefix,
                    table=STABILIZED_TABLE,
                    gate_suffix="batch_done/cmd/value",
                )
            )

        # Merge every recorder's triggers into a per-topic handler list.
        # A topic may have multiple handlers — they all run on each event,
        # in registration order.
        self._triggers: dict[str, list[RecordHandler]] = {}
        for rec in self._recorders:
            for topic, handler in rec.triggers.items():
                self._triggers.setdefault(topic, []).append(handler)

    async def verify_reachable(self, timeout_s: float | None = None) -> None:
        """Preflight probe — SELECT 1 across every configured endpoint.

        Mirrors MqttPublisher.verify_reachable, but HA-aware: it probes the
        primary and every configured standby with an ephemeral connection and
        succeeds if AT LEAST ONE passes. It only raises (FATAL via
        adapter_factory) when ALL endpoints are unreachable — otherwise the
        middleware would refuse to boot on a healthy standby while the primary
        is down. Does NOT touch the manager's long-lived connection.

        Intentionally does NOT verify table existence or DDL/INSERT
        permissions. Schema is the database's responsibility; the JSONL
        fallback in the dispatch context handles per-event surprises.
        """
        reachable: list[str] = []
        failures: list[tuple[str, str]] = []
        for ep in self._manager.endpoints:
            timeout = (
                timeout_s if timeout_s is not None else ep.connect_timeout_s
            )
            try:
                conn = await psycopg.AsyncConnection.connect(
                    host=ep.host,
                    port=ep.port,
                    dbname=ep.db,
                    user=ep.user,
                    password=ep.password.get_secret_value(),
                    connect_timeout=timeout,
                    autocommit=True,
                )
                try:
                    async with conn.cursor() as cur:
                        await cur.execute("SELECT 1")
                        row = await cur.fetchone()
                        if not row or row[0] != 1:
                            raise RuntimeError(
                                f"unexpected SELECT 1 result: {row!r}"
                            )
                    reachable.append(ep.label)
                finally:
                    await conn.close()
            except Exception as exc:
                failures.append((ep.label, str(exc)))
                logger.warning(
                    "postgres_preflight_endpoint_failed",
                    endpoint=ep.label,
                    host=ep.host,
                    port=ep.port,
                    error=str(exc),
                )
        if not reachable:
            raise RuntimeError(
                "no Postgres endpoint reachable: "
                + "; ".join(f"{label}: {err}" for label, err in failures)
            )
        logger.info(
            "postgres_preflight_ok",
            reachable=reachable,
            failed=[label for label, _ in failures],
        )

    async def start(self) -> None:
        conn = await self._manager.open()
        if conn is None:
            logger.error(
                "postgres_router_connect_failed",
                endpoints=[e.label for e in self._manager.endpoints],
            )
            return

        logger.info(
            "postgres_router_started",
            active_endpoint=self._manager.active_label,
            endpoints=[e.label for e in self._manager.endpoints],
            recorders=[type(r).__name__ for r in self._recorders],
            triggers=len(self._triggers),
        )

    async def handle(
        self, point: UNSDataPoint, context: DispatchContext
    ) -> None:
        handlers = self._triggers.get(point.topic)
        if not handlers:
            return
        pg_ctx = PostgresDispatchContext(
            manager=self._manager,
            fallback=self._fallback,
        )
        for handler in handlers:
            try:
                await handler(point, context, pg_ctx)
            except Exception as exc:
                logger.error(
                    "postgres_recorder_handler_error",
                    topic=point.topic,
                    handler=getattr(handler, "__qualname__", str(handler)),
                    error=str(exc),
                )

    async def flush(self) -> None:
        # Nothing buffered at the router level; recorders write
        # synchronously (per-event INSERT or JSONL append).
        pass

    async def stop(self) -> None:
        await self._manager.close()
        logger.info("postgres_router_stopped")
