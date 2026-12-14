# DB Failover & Reliability Review — Notes and Decisions

_Last updated: 2026-07-16_

This document captures the July 2026 code review of the Volare BSF Middleware,
the decisions taken on each finding, the design of the PostgreSQL failover work
that was implemented, and the reliability ideas that were **deliberately
deferred** (so they aren't lost).

---

## 1. Review summary (the three headline points)

A three-dimension review (reliability, security, Odoo-workflow correctness)
surfaced three headline items. Decisions:

### Point 1 — Silent production stop on a DB blip → **FIXED (this change)**
The PostgreSQL connection was opened once in `PostgresRouter.start()` and never
re-established. A single network blip / DB restart left a dead-but-not-`None`
connection: every INSERT silently diverted to the JSONL sink and every read
returned `[]`. Because the palletize/depalletize workflows source their RFID +
weight *from* Postgres, every subsequent `qbNextTransfer` pulse then concluded
"operator staged nothing" and closed no Odoo MO — while `/api/health` still
reported healthy.

**Decision:** fail over to a second/third **writable HA** database on detected
connection loss. Implemented as `PostgresConnectionManager` (see §2).

### Point 2 — No operator feedback when a close fails → **BY DESIGN, no change**
Failed Odoo closes are log-only; there is no write-back to the HMI/OT. This is
intentional: the middleware is kept as separate from the OT layer as possible.
Not changing.

### Point 3 — Double-book / wrong-weight / recycled-RFID → **OWNED UPSTREAM, no change**
- Ordering/sequencing is enforced by the OT system + Odoo. This middleware is
  only an intermediary that transfers data to the DB and downstream systems.
- Wrong weight is reconciled by Odoo on the transport order.
- RFID is always unique.

Not changing here — these concerns live in OT/Odoo, not the middleware.

---

## 2. Implemented design — PostgreSQL reconnect + multi-endpoint failover

**Requirements (confirmed with the owner):**
1. Failover targets are **writable** HA standbys → reads *and* writes continue.
2. **Sticky** failover — stay on the active endpoint until it fails; no
   automatic hop back to primary. (Auto fail-back deferred — see §4.)
3. **Per-endpoint credentials** — each endpoint has its own host/port/db/user/
   password (blank fields inherit the primary's, so "differs only by host"
   needs just `VOLARE_DB_HOST_2`).

**Config** — `internal_logic/config.py`
- New frozen `PostgresEndpoint` dataclass (label/host/port/db/user/password/
  connect_timeout).
- `PostgresConfig` gains optional `*_2` / `*_3` endpoint vars and an
  `endpoints()` method returning `[primary, (secondary), (tertiary)]` in order.
  A standby counts as configured iff its `*_HOST_N` is non-empty.

**Connection manager** — `output_adapter/adapters/postgres_adapter.py`
- `PostgresConnectionManager` owns the live connection, the active-endpoint
  index, and the DB lock (moved off the router).
- `acquire`/`_reconnect`: liveness check (`closed`/`broken`); on failure, try
  endpoints starting at the active index and wrapping — so the active endpoint
  is preferred (sticky) and failover advances to the next reachable one.
- `execute` / `fetch_all`: run under the lock; on a **connection-level** error
  (`OperationalError` / `InterfaceError`) fail over + retry **once**. Ordinary
  query errors are re-raised untouched → caller's JSONL fallback / `[]`.
- `verify_reachable` (preflight): `SELECT 1` across every endpoint; FATAL only
  if **all** fail (so we can boot on a healthy standby with primary down).

**Call sites** — both share the one manager, so reads and writes get the same
failover:
- write path: `PostgresRouter.handle` builds `PostgresDispatchContext(manager, fallback)`.
- read path: `OdooRouter` builds the same context off `postgres_router._manager`.

**Env vars** (see `.env.example`):
```
VOLARE_DB_HOST_2 / _PORT_2 / _NAME_2 / VOLARE_WRITER_USER_2 / _PASSWORD_2
VOLARE_DB_HOST_3 / _PORT_3 / _NAME_3 / VOLARE_WRITER_USER_3 / _PASSWORD_3
```

**Key log lines:** `postgres_failover from=… to=…`, `postgres_reconnected`,
`postgres_endpoint_unreachable`, `postgres_all_endpoints_unreachable`,
`postgres_preflight_endpoint_failed`, `postgres_preflight_ok`.

**Schema provisioning (added 2026-07-17):** writable standbys are
independent databases, so the `table_initiate/` bootstrap scripts now
provision **every** configured endpoint, not just one. A shared
`table_initiate/db_endpoints.py` reads that folder's own `.env` (via
python-dotenv) and mirrors the middleware's endpoint rules —
`VOLARE_DB_HOST_2`/`_3` non-empty = configured, blank fields (including
`VOLARE_PSQL_SUPERUSER_*_N`) inherit the primary's. One endpoint failing
doesn't block the others; the run exits non-zero if any failed. Without
this, failing over to an unprovisioned standby would send every INSERT to
JSONL with "relation does not exist" — the exact silent-stop failure the
failover was built to prevent.

---

## 3. How to verify

1. **Single-endpoint regression** (no `_2/_3`): normal INSERT logs
   `postgres_row_inserted`; app boots with `postgres_router_started`.
2. **Reconnect**: restart the single PG; fire a trigger; expect a reconnect
   log and a successful INSERT (not a permanent slide to JSONL).
3. **Failover**: configure primary + `_2`; stop primary; fire a trigger; expect
   `postgres_failover from=primary to=secondary` and both the recorder INSERT
   and the workflow RFID/weight read succeeding on the standby → MO closes.
4. **Preflight**: primary down, `_2` up → app **boots** (no FATAL), logs which
   endpoint failed preflight.
5. **Query-error is not failover**: point a recorder at a missing table → row
   goes to JSONL, no endpoint thrash.

---

## 4. Deferred ideas (NOT implemented — parked here on purpose)

These came out of the review and are worth doing later; they were consciously
left out of the current change to keep it focused.

- **Auto fail-back to primary.** Today's failover is sticky. A background
  health probe could detect the primary recovering and switch back during a
  quiet window. (Chose sticky "for now" per the owner.)
- **Background liveness probe.** A periodic `SELECT 1` would catch a silent
  idle-time drop *before* the next pulse pays the reconnect latency, and would
  drive auto fail-back.
- **JSONL replay tooling.** The fallback ledger is still replayed by hand.
  A small idempotent replay script would close the loop after an outage.
- **Health endpoint honesty.** `/api/health` reflects only Kepware push
  liveness — it says "healthy" while PG/Odoo/MQTT are failing. Surface adapter
  status (active DB endpoint, MQTT connected, last Odoo error) there.
- **MQTT publish task supervision.** The publish loop can silently drop
  messages when disconnected and its task can die unsupervised (review finding
  H-5) — separate from the DB work, still open.
- **Security hardening (separate track).** Ingestion is plain HTTP with a
  static bearer key; the `/api/topics` dashboard is unauthenticated. Recommended:
  TLS at a reverse proxy, `hmac.compare_digest` for the key check, authenticate
  the dashboard. Not part of this change.

---

## 5. Program-level note

The repository currently has **no git remote, no CI, and no automated tests**
(the `claude_test/` scripts are manual harnesses against the beta Odoo). Pushing
to a backed-up remote is the single cheapest business-continuity improvement.
