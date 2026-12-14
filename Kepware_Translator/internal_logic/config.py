"""Environment configuration — reads from .env file.

All connection details and settings live here.
"""

from dataclasses import dataclass
from pathlib import Path

from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings

ENV_FILE = Path(__file__).resolve().parent.parent / ".env" # part of pydantic


class AppConfig(BaseSettings):
    #Top-level app settings.

    # HTTP server
    http_host: str = Field(default="127.0.0.1", alias="MIDDLEWARE_HTTP_HOST")
    http_port: int = Field(default=8080, alias="MIDDLEWARE_HTTP_PORT")

    # Security
    api_key: SecretStr = Field(default="", alias="IOT_GATEWAY_API_KEY")  # C1
    rate_limit_per_second: float = Field(default=100.0, alias="RATE_LIMIT_PER_SECOND")

    # Staleness detection (C4) — how often to scan (per-tag thresholds live in YAML)
    staleness_check_interval_s: float = Field(default=60.0, alias="STALENESS_CHECK_INTERVAL_S")

    # If no push arrives within this window, /api/health reports Kepware REST Client as not pushing.
    kepware_push_timeout_s: float = Field(default=30.0, alias="KEPWARE_PUSH_TIMEOUT_S")

    # File logging — captures WARNING+ to a rotating log file in the Kepware_Translator folder.
    log_file_path: str = Field(default="middleware.log", alias="LOG_FILE_PATH")
    log_file_max_mb: int = Field(default=10, alias="LOG_FILE_MAX_MB")
    log_file_backups: int = Field(default=5, alias="LOG_FILE_BACKUPS")

    # Shutdown
    shutdown_timeout_s: float = Field(default=30.0, alias="SHUTDOWN_TIMEOUT_S")

    model_config = {"populate_by_name": True, "extra": "ignore", "env_file": str(ENV_FILE)}


@dataclass(frozen=True, slots=True)
class PostgresEndpoint:
    """One database endpoint — the primary or a writable HA standby.

    Failover targets are writable standbys, so every endpoint carries a full,
    independent credential set (host/port/db/user/password may all differ per
    endpoint). `label` is used only for log lines (primary / secondary /
    tertiary). Built by `PostgresConfig.endpoints()`.
    """

    label: str
    host: str
    port: int
    db: str
    user: str
    password: SecretStr
    connect_timeout_s: float


class PostgresConfig(BaseSettings):
    """PostgreSQL connection settings — Volare SCADA database.

    Writer creds drive every adapter that inserts/updates data (e.g. the
    rearing-pallet-production recorder). Reader creds are intentionally
    omitted — add them only if this repo grows read-only analytics queries
    that should not run as the writer.

    High availability: the primary vars below define endpoint #1. Up to two
    optional writable standbys can be configured via the `*_2` / `*_3` vars.
    On connection loss the adapter fails over to the next reachable endpoint
    (sticky — it does not hop back to the primary on its own). Leave a
    `*_HOST_N` var empty to disable that endpoint. Any blank per-endpoint
    credential falls back to the primary's value, so "standby differs only by
    host" needs just `VOLARE_DB_HOST_2`. See the adapter's
    `PostgresConnectionManager` and docs/db-failover-and-review-notes.md.
    """

    enabled: bool = Field(default=False, alias="VOLARE_DB_ENABLED")
    host: str = Field(default="localhost", alias="VOLARE_DB_HOST")
    port: int = Field(default=5432, alias="VOLARE_DB_PORT")
    db: str = Field(default="volare_scada", alias="VOLARE_DB_NAME")
    writer_user: str = Field(default="volare_writer", alias="VOLARE_WRITER_USER")
    writer_password: SecretStr = Field(default="", alias="VOLARE_WRITER_PASSWORD")
    connect_timeout_s: float = Field(default=5.0, alias="VOLARE_DB_CONNECT_TIMEOUT_S")

    # Optional writable HA standby #2 (secondary). Empty host = not configured.
    host_2: str = Field(default="", alias="VOLARE_DB_HOST_2")
    port_2: int = Field(default=5432, alias="VOLARE_DB_PORT_2")
    db_2: str = Field(default="", alias="VOLARE_DB_NAME_2")
    writer_user_2: str = Field(default="", alias="VOLARE_WRITER_USER_2")
    writer_password_2: SecretStr = Field(default="", alias="VOLARE_WRITER_PASSWORD_2")

    # Optional writable HA standby #3 (tertiary). Empty host = not configured.
    host_3: str = Field(default="", alias="VOLARE_DB_HOST_3")
    port_3: int = Field(default=5432, alias="VOLARE_DB_PORT_3")
    db_3: str = Field(default="", alias="VOLARE_DB_NAME_3")
    writer_user_3: str = Field(default="", alias="VOLARE_WRITER_USER_3")
    writer_password_3: SecretStr = Field(default="", alias="VOLARE_WRITER_PASSWORD_3")

    # When no endpoint is reachable / the INSERT fails, the recorder
    # appends the row data + error to this JSONL file instead of
    # silently dropping the event. Resolved relative to Kepware_Translator/
    # by the recorder; absolute paths are honored as-is.
    failed_events_path: str = Field(
        default="failed_rearing_pallet_events.jsonl",
        alias="VOLARE_DB_FAILED_EVENTS_PATH",
    )

    model_config = {"populate_by_name": True, "extra": "ignore", "env_file": str(ENV_FILE)}

    def endpoints(self) -> list[PostgresEndpoint]:
        """Ordered endpoint list: primary first, then any configured standby.

        A standby counts as configured iff its `*_HOST_N` is non-empty. Each
        blank per-endpoint credential falls back to the primary's value. With
        no `*_2`/`*_3` vars set this returns just the primary — single-DB
        deployments still get reconnect from the connection manager.
        """
        eps = [
            PostgresEndpoint(
                label="primary",
                host=self.host,
                port=self.port,
                db=self.db,
                user=self.writer_user,
                password=self.writer_password,
                connect_timeout_s=self.connect_timeout_s,
            )
        ]
        standbys = (
            ("secondary", self.host_2, self.port_2, self.db_2,
             self.writer_user_2, self.writer_password_2),
            ("tertiary", self.host_3, self.port_3, self.db_3,
             self.writer_user_3, self.writer_password_3),
        )
        for label, host, port, db, user, password in standbys:
            if not host:
                continue
            eps.append(
                PostgresEndpoint(
                    label=label,
                    host=host,
                    port=port,
                    db=db or self.db,
                    user=user or self.writer_user,
                    password=(
                        password
                        if password.get_secret_value()
                        else self.writer_password
                    ),
                    connect_timeout_s=self.connect_timeout_s,
                )
            )
        return eps


class OdooConfig(BaseSettings):
    #Odoo API connection settings.

    enabled: bool = Field(default=False, alias="ODOO_ENABLED")
    base_url: str = Field(default="https://volare.beta.avoin.systems", alias="ODOO_BASE_URL")
    api_token: SecretStr = Field(default="", alias="ODOO_API_TOKEN")
    timeout_s: float = Field(default=30.0, alias="ODOO_TIMEOUT_S")
    # Real-tag palletize stations (WS1/WS2): False = dry run — MO lookups and
    # the PG queue still run, but nothing is written to Odoo (no T-ONE
    # request, no MO finish); each skipped action logs `palletize_dry_run`.
    palletize_station_odoo: bool = Field(default=False, alias="PALLETIZE_STATION_ODOO")

    model_config = {"populate_by_name": True, "extra": "ignore", "env_file": str(ENV_FILE)}


class MqttConfig(BaseSettings):
    #MQTT broker connection settings (Phase 2).

    enabled: bool = Field(default=False, alias="MQTT_ENABLED")
    broker_host: str = Field(default="localhost", alias="MQTT_BROKER_HOST")
    broker_port: int = Field(default=1883, alias="MQTT_BROKER_PORT")
    client_id: str = Field(default="bsf-middleware", alias="MQTT_CLIENT_ID")
    username: str | None = Field(default=None, alias="MQTT_USERNAME")
    password: SecretStr | None = Field(default=None, alias="MQTT_PASSWORD")

    # In-memory queue cap — oldest message is dropped when full
    buffer_size: int = Field(default=10_000, alias="MQTT_BUFFER_SIZE")

    # Reconnect backoff starts at 1s and doubles up to this cap
    reconnect_max_delay_s: int = Field(default=60, alias="MQTT_RECONNECT_MAX_DELAY_S")

    model_config = {"populate_by_name": True, "extra": "ignore", "env_file": str(ENV_FILE)}
