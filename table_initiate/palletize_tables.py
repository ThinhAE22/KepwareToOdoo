"""Bootstrap the real-tag palletize station tables (WS1 / WS2).

    pallet_readings         — one row per settled pallet weight (+ RFID):
                              quality log + RFID/weight source for the MO.
                              Written by input_adapter/pallet_reading_recorder.py.
    palletize_cycle_events  — insert-only event log per pallet cycle; the open
                              cycles of a station ARE its physical FIFO queue.
                              Written by output_adapter/odoo_routers/workflows/
                              palletize_station_workflow.py.

Standalone — needs only psycopg + python-dotenv and a `.env` in this
directory. Runs against every configured endpoint (see db_endpoints.py):
CREATE TABLE / INDEX IF NOT EXISTS (idempotent) + SELECT/INSERT grants for
the writer user.

Usage:
    python palletize_tables.py
"""

from psycopg.sql import SQL, Identifier

import db_endpoints


TABLES = {
    "pallet_readings": """(
        id               BIGSERIAL PRIMARY KEY,
        station          TEXT NOT NULL,
        pallet_type      TEXT NOT NULL,
        weight_kg        DOUBLE PRECISION NOT NULL,
        weight_raw       DOUBLE PRECISION NOT NULL,
        weight_timestamp TIMESTAMPTZ NOT NULL,
        rfid             TEXT,
        rfid_timestamp   TIMESTAMPTZ,
        rfid_fresh       BOOLEAN NOT NULL,
        first_of_pallet  BOOLEAN NOT NULL,
        inserted_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )""",
    "palletize_cycle_events": """(
        id           BIGSERIAL PRIMARY KEY,
        timestamp    TIMESTAMPTZ NOT NULL,
        station      TEXT NOT NULL,
        cycle_id     TEXT NOT NULL,
        mo_id        BIGINT,
        mo_name      TEXT,
        product      TEXT,
        event        TEXT NOT NULL,
        value        JSONB NOT NULL DEFAULT '{}'::jsonb,
        inserted_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )""",
}

INDEXES = [
    "CREATE INDEX IF NOT EXISTS pallet_readings_station_idx "
    "ON pallet_readings (station, id)",
    "CREATE INDEX IF NOT EXISTS palletize_cycle_events_cycle_idx "
    "ON palletize_cycle_events (cycle_id)",
    "CREATE INDEX IF NOT EXISTS palletize_cycle_events_station_idx "
    "ON palletize_cycle_events (station, event)",
]


def run(endpoint: db_endpoints.Endpoint | None = None) -> None:
    """Create the tables + indexes + writer grants (every endpoint if None)."""
    if endpoint is None:
        db_endpoints.for_each_endpoint(_run_endpoint, "palletize")
    else:
        _run_endpoint(endpoint)


def _run_endpoint(ep: db_endpoints.Endpoint) -> None:
    print(
        f"[palletize] {ep.label}: connecting as "
        f"{ep.superuser}@{ep.host}:{ep.port}/{ep.dbname}"
    )
    with db_endpoints.connect(ep) as conn:
        with conn.cursor() as cur:
            writer = Identifier(ep.writer_user)
            for name, columns in TABLES.items():
                tbl = Identifier(name)
                seq = Identifier(f"{name}_id_seq")
                cur.execute(SQL("CREATE TABLE IF NOT EXISTS {} " + columns).format(tbl))
                cur.execute(
                    SQL("GRANT SELECT, INSERT ON TABLE {} TO {}").format(tbl, writer)
                )
                cur.execute(
                    SQL("GRANT USAGE, SELECT ON SEQUENCE {} TO {}").format(seq, writer)
                )
                print(f"[palletize] {ep.label}: {name} - OK (table + grants)")
            for stmt in INDEXES:
                cur.execute(stmt)
            print(f"[palletize] {ep.label}: indexes - OK")


if __name__ == "__main__":
    run()
