"""Bootstrap the per-variant SUMMARY tables — one row per trigger press.

One schema, five tables (the recorder class is parameterized by table
name, so the DDL is identical across variants). This single script
replaces the six former per-table scripts:

    rearing_pallet_production / _pupae / _incubation
    empty_box_pallet
    depalletize_hlf

Standalone — needs only psycopg + python-dotenv and a `.env` in this
directory. Runs against EVERY configured endpoint (primary + optional
writable HA standbys `VOLARE_DB_HOST_2` / `_3` — see db_endpoints.py):
connects as the superuser, runs CREATE TABLE IF NOT EXISTS (idempotent)
for each table, and grants SELECT/INSERT on the table + USAGE/SELECT on
its BIGSERIAL sequence to the writer user.

Schema must stay in sync with the INSERT in
Kepware_Translator/output_adapter/postgres_routers/rearing_pallet_production_recorder.py
(and depalletize_hlf_recorder.py — same shape).

Usage:
    python summary_tables.py
"""

from psycopg.sql import SQL, Identifier

import db_endpoints


TABLES = [
    "rearing_pallet_production",
    "rearing_pallet_pupae",
    "rearing_pallet_incubation",
    "empty_box_pallet",
    "depalletize_hlf",
]

# Column block shared by every summary table (no placeholders inside).
COLUMNS = """(
    id            BIGSERIAL PRIMARY KEY,
    triggered_at  TIMESTAMPTZ NOT NULL,
    rfid          TEXT,
    weight        REAL,
    pallet_count  INT NOT NULL DEFAULT 1,
    topic_prefix  TEXT NOT NULL,
    inserted_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
)"""


def run(endpoint: db_endpoints.Endpoint | None = None) -> None:
    """Create the summary tables + writer grants.

    With no argument, runs against every configured endpoint;
    run_all.py passes one endpoint at a time to own the endpoint loop
    itself.
    """
    if endpoint is None:
        db_endpoints.for_each_endpoint(_run_endpoint, "summary")
    else:
        _run_endpoint(endpoint)


def _run_endpoint(ep: db_endpoints.Endpoint) -> None:
    print(
        f"[summary] {ep.label}: connecting as "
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
                print(f"[summary] {ep.label}: {name} - OK (table + grants)")


if __name__ == "__main__":
    run()
