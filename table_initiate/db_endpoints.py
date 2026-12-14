"""Shared endpoint discovery for the table_initiate bootstrap scripts.

The runtime middleware fails over across up to three WRITABLE PostgreSQL
endpoints (primary + optional standbys — see
Kepware_Translator/internal_logic/config.py::PostgresConfig.endpoints()).
Writable standbys are independent databases, so each one needs the
tables provisioned too. This module mirrors the middleware's endpoint
rules for the DDL scripts in this folder:

  - a standby is configured iff its VOLARE_DB_HOST_N is non-empty
    (N = 2, 3);
  - any blank per-endpoint field inherits the primary's value, so a
    standby that differs only by host needs just VOLARE_DB_HOST_2.

Superuser credentials are this folder's own concern (the runtime
middleware never sees them): VOLARE_PSQL_SUPERUSER_USER_N / _PASSWORD_N
follow the same inherit-from-primary rule.

NOTE: if your standbys are streaming replicas (Patroni etc.) rather
than independent writable databases, DDL replicates from the primary
automatically — leave the `_2` / `_3` vars out of this folder's .env
and only the primary is provisioned.
"""

import os
import sys
from pathlib import Path
from typing import Callable, NamedTuple

import psycopg
from dotenv import load_dotenv


SCRIPT_DIR = Path(__file__).resolve().parent
ENV_FILE = SCRIPT_DIR / ".env"

# override=True: .env values win over inherited process env, same
# precedence the old per-script parsers used.
load_dotenv(ENV_FILE, override=True)


class Endpoint(NamedTuple):
    """One database to provision — the primary or a writable standby."""

    label: str  # "primary" / "secondary" / "tertiary" — log lines only
    host: str
    port: int
    dbname: str
    superuser: str
    password: str
    writer_user: str


def _require(key: str) -> str:
    value = os.environ.get(key)
    if not value:
        print(
            f"ERROR: {key} must be set in {ENV_FILE.name} or the environment.",
            file=sys.stderr,
        )
        sys.exit(1)
    return value


def load_endpoints() -> list[Endpoint]:
    """Ordered endpoint list: primary first, then any configured standby."""
    primary = Endpoint(
        label="primary",
        host=os.environ.get("VOLARE_DB_HOST") or "localhost",
        port=int(os.environ.get("VOLARE_DB_PORT") or "5432"),
        dbname=os.environ.get("VOLARE_DB_NAME") or "volare_scada",
        superuser=_require("VOLARE_PSQL_SUPERUSER_USER"),
        password=_require("VOLARE_PSQL_SUPERUSER_PASSWORD"),
        writer_user=os.environ.get("VOLARE_WRITER_USER") or "volare_writer",
    )
    endpoints = [primary]
    for label, n in (("secondary", 2), ("tertiary", 3)):
        host = os.environ.get(f"VOLARE_DB_HOST_{n}") or ""
        if not host:
            continue
        endpoints.append(
            Endpoint(
                label=label,
                host=host,
                port=int(
                    os.environ.get(f"VOLARE_DB_PORT_{n}") or primary.port
                ),
                dbname=(
                    os.environ.get(f"VOLARE_DB_NAME_{n}") or primary.dbname
                ),
                superuser=(
                    os.environ.get(f"VOLARE_PSQL_SUPERUSER_USER_{n}")
                    or primary.superuser
                ),
                password=(
                    os.environ.get(f"VOLARE_PSQL_SUPERUSER_PASSWORD_{n}")
                    or primary.password
                ),
                writer_user=(
                    os.environ.get(f"VOLARE_WRITER_USER_{n}")
                    or primary.writer_user
                ),
            )
        )
    return endpoints


def connect(ep: Endpoint) -> psycopg.Connection:
    """Open a superuser connection to one endpoint (autocommit)."""
    return psycopg.connect(
        host=ep.host,
        port=ep.port,
        dbname=ep.dbname,
        user=ep.superuser,
        password=ep.password,
        connect_timeout=5,
        autocommit=True,
    )


def for_each_endpoint(fn: Callable[[Endpoint], None], tag: str) -> None:
    """Run `fn(endpoint)` against every configured endpoint.

    Endpoints are independent databases, so one being down must not
    block provisioning the others: a failure is reported and the
    remaining endpoints still run. Exits non-zero at the end if any
    endpoint failed — every script is idempotent, so re-running once
    the dead endpoint recovers is safe.
    """
    endpoints = load_endpoints()
    failures: list[str] = []
    for ep in endpoints:
        try:
            fn(ep)
        except Exception as exc:
            failures.append(ep.label)
            print(
                f"[{tag}] {ep.label} ({ep.host}:{ep.port}) FAILED: {exc}",
                file=sys.stderr,
            )
    if failures:
        print(
            f"[{tag}] {len(failures)}/{len(endpoints)} endpoint(s) failed: "
            + ", ".join(failures),
            file=sys.stderr,
        )
        sys.exit(1)
