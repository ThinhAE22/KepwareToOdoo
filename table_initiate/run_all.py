"""Run every standalone bootstrap script in this folder, in order.

Usage:
    python run_all.py

Runs against EVERY configured endpoint — the primary plus any writable
HA standby (`VOLARE_DB_HOST_2` / `_3` in this folder's .env, mirroring
the middleware's failover endpoints; see db_endpoints.py). Per endpoint
the three scripts run in order and stop at that endpoint's first
failure; the remaining endpoints still run, and the process exits
non-zero if any endpoint failed. Each script is idempotent
(CREATE TABLE IF NOT EXISTS + GRANT), so re-running after a partial
failure is safe.

Three scripts, one per KIND of table (consolidated 2026-06-17 from the
old 13 per-table scripts — only three distinct schemas exist):
    summary_tables   — 6 per-variant summary tables (1 row per trigger press)
    change_tables    — 6 per-variant change-log tables (1 row per value change)
    stabilized_values — 1 shared settled-weight table (1 row per qbNextTransfer)
    palletize_tables  — pallet_readings + palletize_cycle_events (real-tag
                        palletize stations WS1/WS2: readings + FIFO queue)

To add a new table:
  - if it shares an existing schema, add its name to the relevant
    script's TABLES list;
  - if it's a new schema, drop a new script here and call its run() in
    _run_endpoint below.
"""

import change_tables
import db_endpoints
import palletize_tables
import stabilized_values
import summary_tables


def _run_endpoint(ep: db_endpoints.Endpoint) -> None:
    print(f"=== {ep.label}: {ep.host}:{ep.port}/{ep.dbname} ===")
    summary_tables.run(ep)
    print()
    change_tables.run(ep)
    print()
    stabilized_values.run(ep)
    print()
    palletize_tables.run(ep)
    print()


def main() -> None:
    db_endpoints.for_each_endpoint(_run_endpoint, "run_all")
    print("All table_initiate bootstrap scripts completed successfully.")


if __name__ == "__main__":
    main()
