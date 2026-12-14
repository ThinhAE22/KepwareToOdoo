"""Bootstrap the `stabilized_values` table — standalone DDL script.

One shared table for the settled analog reading captured on each
qbNextTransfer pulse across every workflow variant (palletize
production/pupae/incubation/empty box, depalletize HLF, HC). Rows are told
apart by the `topic` / `topic_prefix` columns.

This script is fully independent of the Kepware_Translator package. It
only needs psycopg + python-dotenv (see requirements.txt) and a `.env`
file in this directory (see .env.example). Run it once before starting
the middleware, or any time you wipe the database.

Usage:
    python stabilized_values.py

The script runs against EVERY configured endpoint — the primary plus
any writable HA standby (`VOLARE_DB_HOST_2` / `_3`, see
db_endpoints.py). Per endpoint it:
  1. Connects as the superuser.
  2. CREATE TABLE IF NOT EXISTS — idempotent and safe to re-run.
  3. GRANT SELECT, INSERT on the table to the writer user.
  4. GRANT USAGE, SELECT on the BIGSERIAL sequence to the writer user.

The DDL below must stay in sync with the INSERT statement in
Kepware_Translator/input_adapter/stabilized_value_recorder.py.
"""

from psycopg.sql import SQL, Identifier

import db_endpoints


TABLE_NAME = "stabilized_values"
SEQUENCE_NAME = "stabilized_values_id_seq"

CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS stabilized_values (
    id             BIGSERIAL PRIMARY KEY,
    topic          TEXT NOT NULL,
    value          DOUBLE PRECISION,
    stable         BOOLEAN NOT NULL,
    stable_seconds REAL NOT NULL,
    threshold_s    REAL NOT NULL,
    tolerance      REAL NOT NULL,
    quality        TEXT NOT NULL,
    triggered_at   TIMESTAMPTZ NOT NULL,
    topic_prefix   TEXT NOT NULL,
    inserted_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
"""

GRANT_TABLE_SQL = SQL(
    "GRANT SELECT, INSERT ON TABLE stabilized_values TO {writer}"
)
GRANT_SEQUENCE_SQL = SQL(
    "GRANT USAGE, SELECT ON SEQUENCE stabilized_values_id_seq TO {writer}"
)


def run(endpoint: db_endpoints.Endpoint | None = None) -> None:
    """Create the table + writer grants.

    With no argument, runs against every configured endpoint;
    run_all.py passes one endpoint at a time to own the endpoint loop
    itself.
    """
    if endpoint is None:
        db_endpoints.for_each_endpoint(_run_endpoint, TABLE_NAME)
    else:
        _run_endpoint(endpoint)


def _run_endpoint(ep: db_endpoints.Endpoint) -> None:
    print(
        f"[{TABLE_NAME}] {ep.label}: connecting as "
        f"{ep.superuser}@{ep.host}:{ep.port}/{ep.dbname}"
    )
    with db_endpoints.connect(ep) as conn:
        with conn.cursor() as cur:
            cur.execute(CREATE_TABLE_SQL)
            print(f"[{TABLE_NAME}] {ep.label}: CREATE TABLE IF NOT EXISTS - OK")

            writer = Identifier(ep.writer_user)
            cur.execute(GRANT_TABLE_SQL.format(writer=writer))
            print(
                f"[{TABLE_NAME}] {ep.label}: GRANT SELECT, INSERT "
                f"TO {ep.writer_user} - OK"
            )

            cur.execute(GRANT_SEQUENCE_SQL.format(writer=writer))
            print(
                f"[{TABLE_NAME}] {ep.label}: GRANT USAGE, SELECT ON SEQUENCE "
                f"{SEQUENCE_NAME} TO {ep.writer_user} - OK"
            )


if __name__ == "__main__":
    run()
