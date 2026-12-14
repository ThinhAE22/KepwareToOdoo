"""Bootstrap the per-variant CHANGE-LOG tables — one row per value change.

One polymorphic schema, seven tables (the recorder class is parameterized
by table name, so the DDL is identical across variants). This single
script replaces the six former per-table `_changes` scripts:

    rearing_pallet_production_changes / _pupae_changes / _incubation_changes
    empty_box_pallet_changes
    depalletize_hlf_changes
    depalletize_hc / depalletize_hc_batch      (Harvest Combined audit tables)

JSONB `value` hosts four SCADA types (bool / int / real / string) in one
column; queries use JSONB operators (->>, ::cast).

Standalone — needs only psycopg + python-dotenv and a `.env` in this
directory. Runs against EVERY configured endpoint (primary + optional
writable HA standbys `VOLARE_DB_HOST_2` / `_3` — see db_endpoints.py):
connects as the superuser, runs CREATE TABLE IF NOT EXISTS (idempotent)
for each table, and grants SELECT/INSERT on the table + USAGE/SELECT on
its BIGSERIAL sequence to the writer user.

Schema must stay in sync with the INSERT in
Kepware_Translator/output_adapter/postgres_routers/rearing_pallet_production_change_recorder.py
(and depalletize_hlf_change_recorder.py — same shape).

Usage:
    python change_tables.py
"""

from psycopg.sql import SQL, Identifier

import db_endpoints


TABLES = [
    "rearing_pallet_production_changes",
    "rearing_pallet_pupae_changes",
    "rearing_pallet_incubation_changes",
    "empty_box_pallet_changes",
    "depalletize_hlf_changes",
    # Harvest Combined (HC): two audit tables (depal side + thermal/batch
    # side) sharing this polymorphic change-log schema. See
    # output_adapter/postgres_routers/depalletize_hc_change_recorder.py.
    "depalletize_hc",
    "depalletize_hc_batch",
]

# Column block shared by every change-log table (no placeholders inside).
COLUMNS = """(
    id            BIGSERIAL PRIMARY KEY,
    topic         TEXT NOT NULL,
    value         JSONB,
    quality       TEXT NOT NULL,
    timestamp     TIMESTAMPTZ NOT NULL,
    data_type     TEXT,
    unit          TEXT,
    topic_prefix  TEXT NOT NULL,
    inserted_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
)"""


def run(endpoint: db_endpoints.Endpoint | None = None) -> None:
    """Create the change-log tables + writer grants.

    With no argument, runs against every configured endpoint;
    run_all.py passes one endpoint at a time to own the endpoint loop
    itself.
    """
    if endpoint is None:
        db_endpoints.for_each_endpoint(_run_endpoint, "changes")
    else:
        _run_endpoint(endpoint)


def _run_endpoint(ep: db_endpoints.Endpoint) -> None:
    print(
        f"[changes] {ep.label}: connecting as "
        f"{ep.superuser}@{ep.host}:{ep.port}/{ep.dbname}"
    )
    with db_endpoints.connect(ep) as conn:
        with conn.cursor() as cur:
            writer = Identifier(ep.writer_user)
            for name in TABLES:
                tbl = Identifier(name)
                seq = Identifier(f"{name}_id_seq")
                cur.execute(
                    SQL("CREATE TABLE IF NOT EXISTS {} " + COLUMNS).format(tbl)
                )
                cur.execute(
                    SQL("GRANT SELECT, INSERT ON TABLE {} TO {}").format(tbl, writer)
                )
                cur.execute(
                    SQL("GRANT USAGE, SELECT ON SEQUENCE {} TO {}").format(seq, writer)
                )
                print(f"[changes] {ep.label}: {name} - OK (table + grants)")


if __name__ == "__main__":
    run()
