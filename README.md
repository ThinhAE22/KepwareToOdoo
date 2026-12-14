# Volare BSF Middleware — UNS Gateway

Unified Namespace middleware for a Black Soldier Fly production facility. Bridges Kepware OPC-UA Server (connected to Siemens S7 PLCs) with PostgreSQL, Odoo MES, and MQTT.

## Architecture

```
Siemens S7 PLCs
      |
      v
Kepware OPC-UA Server
      |
      v  (HTTP POST /api/iot/data)
+--------------------------+
|  FastAPI Middleware       |
|  - Ingestion             |  <-- IoT Gateway push, bearer auth, rate limit
|  - Normalization         |  <-- Kepware paths -> UNS topics
|  - State Tracking        |  <-- in-memory UNSState, stability + staleness
|  - Dispatcher (asyncio)  |  <-- fan-out, all adapters in parallel
+--------------------------+
      |
      +-------------------+-------------------+-------------------+
      v                   v                   v                   v
 ConsoleAdapter      MqttPublisher       OdooRouter          PostgresRouter
 (terminal log)      (broker pub)        (workflows ->       (recorders ->
                                          Odoo REST)          historian tables)
                                                                     |
                                                                     +-- JSONL fallback
                                                                         (failed_rearing_pallet_events.jsonl)
```

The dispatcher fans out each `UNSDataPoint` to every registered adapter in parallel via `asyncio.gather`. Each adapter is independent: an Odoo failure does not block a Postgres write, and vice versa. On a lost Postgres connection the adapter reconnects and fails over across configured endpoints (primary + optional HA standbys) before giving up; only when no endpoint is reachable (or an INSERT fails for a non-connection reason) does the row fall through to a per-process JSONL ledger for manual replay — events are not silently lost.

## Repository Structure

```
Kepware_Integration/
|-- Kepware_Translator/             # Active middleware package (FastAPI + pipeline)
|   |-- main.py                     # Entry point
|   |-- pyproject.toml
|   |-- uns_mappings.yaml           # PLC tag -> UNS topic mappings (54 signals)
|   |-- input_adapter/              # PushReceiver — POST /api/iot/data, bearer auth, rate limit
|   |-- internal_logic/             # Normalizer, UNSState, models, config, logging
|   |-- output_adapter/
|   |   |-- adapter_factory.py      # Builds adapter list + runs reachability preflights
|   |   |-- adapter_interface.py    # OutputAdapter ABC + AdapterDispatcher
|   |   |-- adapters/               # ConsoleAdapter, MqttPublisher, OdooRouter, PostgresRouter
|   |   |-- localhost_endpoint/     # /api/topics dashboard
|   |   |-- odoo_routers/           # Odoo MES integration (per-stage REST primitives + workflows)
|   |   |   |-- odoo_client.py      # Shared httpx.AsyncClient factory
|   |   |   |-- box_load/           # 3-step Box-Load REST helper
|   |   |   |-- palletize/          # 10-step palletize REST sequence (one MO per pallet)
|   |   |   |-- depalletize_HLF/    # Multi-stage HLF depalletize REST primitives
|   |   |   |-- depalletize_HC/     # Multi-stage HC (BOM-004to008) depalletize REST primitives
|   |   |   +-- workflows/          # Workflow classes (palletize / depal HLF / depal HC)
|   |   +-- postgres_routers/       # Postgres historian recorders (one per table)
|   |       |-- rearing_pallet_production_recorder.py         # 1 row per palletize press
|   |       +-- rearing_pallet_production_change_recorder.py  # 1 row per topic value change
|   +-- .env                        # Local config (NOT committed)
|-- plc_simulator/                  # OPC-UA simulators
|   |-- simulator.py                # 24 PLC tags  (port 4845)
|   +-- hmi_button_simulator.py     # palletize trigger/RFID/weight  (port 4846)
|-- claude_test/                    # Integration test scripts hitting beta Odoo
|-- test/                           # Python venv (NOT a test directory — confusing name)
|-- Kepware_translator_guide.md     # Kepware configuration walkthrough
+-- CLAUDE.md                       # Project guidance for Claude Code
```

---

## Step-by-Step Setup Guide

### Prerequisites

- Python 3.10+
- Kepware server with IoT Gateway plugin
- (Optional) PLC simulator for testing without real PLCs

---

### Step 1: Clone the Repository

```powershell
git clone https://github.com/thinhtran-bsf/Kepware_Integration.git
cd Kepware_Integration
```

---

### Step 2: Set Up the PLC Simulator (Optional)

If you don't have real PLCs, use the simulator to generate test data.

```powershell
cd plc_simulator
python -m venv venv
.\venv\Scripts\Activate.ps1
pip install -r requirements.txt
python simulator.py
```

You should see:

```
OPC-UA server started at opc.tcp://0.0.0.0:4845/volare/plc-sim/
Simulating 24 tags across 9 devices
```

The simulator exposes an OPC-UA server at `opc.tcp://0.0.0.0:4845/volare/plc-sim/`.

---

### Step 3: Set Up Kepware

#### 3a: Connect Kepware to the OPC-UA Simulator (or real PLCs)

1. Open **Kepware Configuration**
2. Add a new **Channel** > choose **OPC UA Client** driver
   - Name: `Simulated` (or your preferred name)
   - Endpoint URL: `opc.tcp://127.0.0.1:4845/volare/plc-sim/`
3. Add a **Device** under the channel
   - Name: `Sim` (or your preferred name)
4. Browse and add the 24 tags from the simulator

> **Important:** Kepware uses a 2-level architecture (Channel.Device). All tag IDs sent by Kepware will be prefixed with `Channel.Device.` — for example `Simulated.Sim.Siemens_S7.FE_SAP2.MIXER1_READY`.

> **Note:** Kepware converts dots in tag names to underscores. For example, `AI_TICA131.08_PV` becomes `AI_TICA131_08_PV`. The mapping files already account for this.

#### 3b: Set Up the IoT Gateway REST Client Agent

This agent pushes tag data from Kepware to the middleware.

1. In Kepware Configuration, go to **IoT Gateway**
2. Right-click > **New Agent** > **REST Client**
3. Configure the agent:
   - **URL:** `http://127.0.0.1:8080/iot/data`
   - **Method:** POST
   - **HTTP Header:** `Authorization` = `Bearer demo-key`
   - **Publish rate:** 1000ms (or match your scan rate)
4. Add all 24 tags to the agent's tag list
5. **Enable** the agent

> **Status (2026-05-19):** The 24 simulator tags below are **NOT consumed** by the live middleware anymore — their mappings were removed from `uns_mappings.yaml` as part of the cleanup that dropped unused process-area scaffolding (feed kitchen, harvest, dryer/press/bagger, frass, silos, grinder). The `plc_simulator/simulator.py` still publishes them, so the Kepware → middleware plumbing can still be smoke-tested end-to-end, but the Normalizer will drop incoming values as `unknown_kepware_path`. For live workflow testing, use the S1500 `dbWeightStationDataSim.rearingPallet*` / `rearing*Depalletize` tags instead — they're the ones currently mapped.

The 24 simulator tags (kept for reference / re-introduction if a future workflow needs them):

| # | Tag Path |
|---|---|
| 1 | `Simulated.Sim.Siemens_S7.FE_SAP2.MIXER1_READY` |
| 2 | `Simulated.Sim.Siemens_S7.FE_SAP2.BATCH_COMPLETE` |
| 3 | `Simulated.Sim.Siemens_S7.FE_SAP2.GRAINS_ACTUAL` |
| 4 | `Simulated.Sim.Siemens_S7.FE_SAP2.SUGARBEET_ACTUAL` |
| 5 | `Simulated.Sim.Siemens_S7.FE_SAP2.WATER_ACTUAL` |
| 6 | `Simulated.Sim.Siemens_S7.BL_SAP1.BOX_FILLED` |
| 7 | `Simulated.Sim.Siemens_S7.RE_SAP1.RFID_STATION1` |
| 8 | `Simulated.Sim.Siemens_S7.RE_SAP1.SCALE1_WEIGHT` |
| 9 | `Simulated.Sim.Siemens_S7.SE_SAP1.HARVEST_READY` |
| 10 | `Simulated.Sim.Siemens_S7.SE_SAP1.HARVEST_COMPLETE` |
| 11 | `Simulated.Sim.Siemens_S7.PR_SAP1.DRYER_COMPLETE` |
| 12 | `Simulated.Sim.Siemens_S7.TEMA_SAP40.AI_TICA131_08_PV` |
| 13 | `Simulated.Sim.Siemens_S7.TEMA_SAP40.AO_TICA131_08_SP` |
| 14 | `Simulated.Sim.Siemens_S7.PR_SAP1.PRESS_COMPLETE` |
| 15 | `Simulated.Sim.Siemens_S7.PR_SAP1.AI_PIT201_01_PV` |
| 16 | `Simulated.Sim.Siemens_S7.PR_SAP1.DI_M01_RUN` |
| 17 | `Simulated.Sim.Siemens_S7.PR_SAP1.BAG_FILLED` |
| 18 | `Simulated.Sim.Siemens_S7.PR_SAP1.BAG_NAME` |
| 19 | `Simulated.Sim.Siemens_S7.PR_SAP1.BAG_WEIGHT` |
| 20 | `Simulated.Sim.Siemens_S7.FR_SAP1.FRASS_COMPLETE` |
| 21 | `Simulated.Sim.Siemens_S7.RS_SAP10.LT_KSI01_001` |
| 22 | `Simulated.Sim.Siemens_S7.RS_SAP1.VFD_LS405_1_M01_RUN` |
| 23 | `Simulated.Sim.Siemens_S7.RS_SAP1.VFD_LS405_1_M01_SPEED` |
| 24 | `Simulated.Sim.Siemens_S7.RS_SAP1.VFD_LS405_1_M01_FAULT` |

> **Tip:** You can browse the tags from the Kepware REST Server at `https://127.0.0.1:39320/iotgateway/browse` to verify the exact tag paths before adding them to the agent.

---

### Step 4: Start the Middleware

Open a new terminal:

```powershell
# From the repo root, activate the venv (the top-level `test/` folder IS a venv)
.\test\Scripts\Activate.ps1
pip install -e Kepware_Translator

# Configure via .env (copy the checked-in template, then edit):
copy Kepware_Translator\.env.example Kepware_Translator\.env
# Open Kepware_Translator\.env in an editor and set at minimum:
#   IOT_GATEWAY_API_KEY=<your secret, must match what the Kepware agent sends>
# Plus optionally toggle ODOO_ENABLED=true / MQTT_ENABLED=true and fill those
# blocks. The full set of variables is documented inline in .env.example.

python Kepware_Translator\main.py
```

You should see:

```
log_file_configured            path=...\middleware.log
console_adapter_started
mqtt_disabled                  note=MQTT_ENABLED=false — skipping MQTT adapter
odoo_disabled                  note=ODOO_ENABLED=false — skipping Odoo router
postgres_disabled              note=VOLARE_DB_ENABLED=false — skipping Postgres router
iot_gateway_server_started     host=127.0.0.1 port=8080
translator_running             host=127.0.0.1 port=8080 mappings=51
```

Set `ODOO_ENABLED=true` and `ODOO_API_TOKEN=Bearer ...` in the `.env` to also start the Odoo MES integration (palletize, depalletize HLF, depalletize HC workflows). Set `VOLARE_DB_ENABLED=true` plus `VOLARE_WRITER_PASSWORD` to start the Postgres historian — see the [Postgres Historian Integration](#postgres-historian-integration) section below.

---

### Step 5: Verify Data Is Flowing

Once the Kepware REST Client agent is enabled and the middleware is running:

**Check health:**
```
http://127.0.0.1:8080/api/health
```
Expected: rich JSON snapshot of push activity, e.g.
```json
{
  "status": "healthy",
  "kepware_pushing": true,
  "seconds_since_last_push": 1.42,
  "push_timeout_s": 30.0,
  "total_pushes": 42,
  "total_tag_updates": 168,
  "total_parse_errors": 0
}
```
`status` flips to `"degraded"` when no push has arrived within `KEPWARE_PUSH_TIMEOUT_S` (default 30s).

**Check topics (all current tag values):**
```
http://127.0.0.1:8080/api/topics
```
Expected: JSON with `"topics": [...]` and `"count": N`, where N grows toward 24 as Kepware pushes each of the configured PLC tags at least once. Slow-changing tags don't appear until they change. The full mapping file has 54 entries — the additional 30 are HMI operations tags (palletize × 3 variants, depalletize HLF, depalletize HC) which only arrive when their respective HMI station / simulator is connected.

**Manual test (without Kepware):**
```powershell
Invoke-WebRequest -Uri "http://127.0.0.1:8080/api/iot/data" `
  -Method POST `
  -ContentType "application/json" `
  -Headers @{"Authorization"="Bearer demo-key"} `
  -Body '{"values":[{"id":"Simulated.Sim.Siemens_S7.FE_SAP2.SUGARBEET_ACTUAL","v":1523.7,"q":true,"t":1713100800000}]}'
```
Expected: `{"status":"ok","processed":1,"errors":0}`

---

## Troubleshooting

| Problem | Solution |
|---------|----------|
| `{"detail":"Not Found"}` | You hit the root `/` — use `/health`, `/api/topics`, or `/iot/data` |
| `{"detail":"Missing or invalid Authorization header"}` or `"Invalid bearer token"` | Add header `Authorization: Bearer <your-key>` to your request or Kepware agent (must include the `Bearer ` prefix and exactly match `IOT_GATEWAY_API_KEY`) |
| Topics count is 0 | Kepware REST Client agent is not sending data — check the agent is enabled and tags are added |
| Some tags missing | Kepware only sends on value change — slow-changing tags (constants, rarely-toggling booleans) appear after the value changes |
| Kepware 404 error | The agent URL must be exactly `http://127.0.0.1:8080/iot/data` — not just `http://127.0.0.1:8080` |
| Kepware "invalid header" | Set the HTTP header as `Authorization` with value `Bearer demo-key` (the `Bearer ` prefix is mandatory) |
| `unmapped_tag` in middleware logs | The tag ID from Kepware doesn't match any `kepware_path` in `uns_mappings.yaml` — check for exact match (case-sensitive) |
| Tags with dots not matching | Kepware converts dots in tag names to underscores (e.g. `AI_TICA131.08_PV` becomes `AI_TICA131_08_PV`) — update the mapping file accordingly |

---

## API Endpoints

| Method | Path | Description |
|--------|------|-------------|
| `POST` | `/api/iot/data` | Receive tag updates from Kepware (requires `Authorization: Bearer <token>` header) |
| `GET` | `/api/health` | Health + inferred Kepware-agent push activity |
| `GET` | `/api/topics` | Current value of all UNS topics |

## Environment Variables

Full template lives in `Kepware_Translator/.env.example`. The minimum override most setups need is `IOT_GATEWAY_API_KEY`. Group selection (Odoo / Postgres / MQTT) is gated by the `*_ENABLED` flags.

### Core (always read)

| Variable | Default | Description |
|----------|---------|-------------|
| `IOT_GATEWAY_API_KEY` | — | Bearer token for `/api/iot/data` authentication (C1). Middleware refuses to start if empty. |
| `MIDDLEWARE_HTTP_HOST` | `127.0.0.1` | Bind address (use `0.0.0.0` for network access) |
| `MIDDLEWARE_HTTP_PORT` | `8080` | HTTP port |
| `RATE_LIMIT_PER_SECOND` | `100.0` | Token-bucket cap on `/api/iot/data` (H3) |
| `KEPWARE_PUSH_TIMEOUT_S` | `30.0` | `/api/health` flips to `degraded` if no push arrived within this window |
| `STALENESS_CHECK_INTERVAL_S` | `60.0` | Background staleness scan cadence (per-tag thresholds in YAML) |
| `LOG_FILE_PATH` | `middleware.log` | Rotating log file (WARNING+), relative to `Kepware_Translator/` |
| `LOG_FILE_MAX_MB` / `LOG_FILE_BACKUPS` | `10` / `5` | Rotation limits |
| `SHUTDOWN_TIMEOUT_S` | `30.0` | Graceful shutdown deadline |

### Postgres historian (read when `VOLARE_DB_ENABLED=true`)

| Variable | Default | Description |
|----------|---------|-------------|
| `VOLARE_DB_ENABLED` | `false` | Master toggle for `PostgresRouter` registration |
| `VOLARE_DB_HOST` | `localhost` | DB host |
| `VOLARE_DB_PORT` | `5432` | DB port |
| `VOLARE_DB_NAME` | `volare_scada` | Database name |
| `VOLARE_WRITER_USER` | `volare_writer` | INSERT-capable user; reader creds intentionally not modelled |
| `VOLARE_WRITER_PASSWORD` | — | Writer password (set in `.env`, gitignored) |
| `VOLARE_DB_CONNECT_TIMEOUT_S` | `5.0` | Connect timeout, applied per endpoint (preflight + the live connection) |
| `VOLARE_DB_HOST_2` / `_PORT_2` / `_NAME_2` / `VOLARE_WRITER_USER_2` / `_PASSWORD_2` | — | Optional writable HA standby #2. Empty `HOST_2` = disabled; blank creds inherit the primary's |
| `VOLARE_DB_HOST_3` / `_PORT_3` / `_NAME_3` / `VOLARE_WRITER_USER_3` / `_PASSWORD_3` | — | Optional writable HA standby #3, same rules as #2 |
| `VOLARE_DB_FAILED_EVENTS_PATH` | `failed_rearing_pallet_events.jsonl` | JSONL fallback path. Relative paths are resolved against `Kepware_Translator/`; absolute paths honored as-is |

The primary plus any configured standbys form an ordered failover list. On connection loss the adapter reconnects, failing over to the next reachable endpoint and staying there (**sticky** — no automatic hop back to the primary). See [Postgres Historian Integration](#postgres-historian-integration) and `docs/db-failover-and-review-notes.md`.

### Odoo MES (read when `ODOO_ENABLED=true`)

| Variable | Default | Description |
|----------|---------|-------------|
| `ODOO_ENABLED` | `false` | Master toggle for `OdooRouter` registration |
| `ODOO_BASE_URL` | `https://volare.beta.avoin.systems` | Odoo base URL |
| `ODOO_API_TOKEN` | — | Must include the literal `Bearer ` prefix |
| `ODOO_TIMEOUT_S` | `30.0` | Per-request HTTP timeout |

### MQTT (read when `MQTT_ENABLED=true`)

| Variable | Default | Description |
|----------|---------|-------------|
| `MQTT_ENABLED` | `false` | Master toggle. When true, broker reachability is preflight-checked; failure is FATAL |
| `MQTT_BROKER_HOST` / `MQTT_BROKER_PORT` | `localhost` / `1883` | Broker connection |
| `MQTT_CLIENT_ID` | `bsf-middleware` | Client identifier |
| `MQTT_USERNAME` / `MQTT_PASSWORD` | — | Optional credentials |
| `MQTT_BUFFER_SIZE` | `10000` | In-memory queue cap (oldest dropped when full) |
| `MQTT_RECONNECT_MAX_DELAY_S` | `60` | Exponential backoff cap, starts at 1s |

## Tag Mappings

51 signals total, defined in `Kepware_Translator/uns_mappings.yaml`. All are HMI operations tags routed via the Siemens S1500 PLC's `dbWeightStationDataSim` block over Kepware. An earlier scaffolding block of ~24 `Simulated.Sim.Siemens_S7.*` simulator tags (feed kitchen, box loading, rearing, harvest sieving, post-processing dryer/press/bagger, frass, silos, grinder) was removed on 2026-05-19 — those tags were never consumed by any workflow or recorder. Restore from git history if a future workflow needs them.

| Area | Signals | Examples |
|------|---------|----------|
| **HMI Operations (op)** | 51 | Palletize × 3 product variants (21), depalletize HLF (7), depalletize HC (9) |

HMI Operations breakdown:

| Sub-area | Signals | Notes |
|---|---|---|
| Palletize production / pupae / incubation | 7 each (21 total) | trigger / done / next_transfer / active / count / rfid / weight per variant. **Workflow trigger is `next_transfer` (pulse, rising edge — one pallet per pulse, since 2026-05-19)** — `trigger` / `done` / `active` / `count` are no longer consumed by the Odoo workflow; all are still recorded by the Postgres change-log for audit. |
| Depalletize harvest HLF | 7 | trigger / done / next_transfer / active / count / rfid / weight. Workflow trigger is `next_transfer` rising edge (per-pulse close); other pulses + active level are audit-only. |
| Depalletize HC (BOM-004to008) | 9 | gate + rfid + weight + 6 stage-trigger pulses (falling edge of `hc_active` closes the cycle — different model from the harvest depal workflows). |

## Odoo MES Integration

When `ODOO_ENABLED=true`, the middleware drives the Volare Odoo MES via the `OdooRouter` adapter. The router is a thin dispatcher; the actual business logic lives in `Workflow` classes registered against UNS trigger topics. Three workflow families are wired today.

### Palletize workflows (3 product variants)

| Variant | UNS topic prefix | Odoo product filter |
|---|---|---|
| Rearing pallet production | `volare/volare01/op/hmi01/palletize` | `Rearing pallet production` |
| Pupae | `volare/volare01/op/hmi01/palletize_pupae` | `Rearing pallet pupae` |
| Incubation | `volare/volare01/op/hmi01/palletize_incubation` | `Rearing pallet incubation` |

Each instance listens on **one** UNS topic — `<prefix>/next_transfer/cmd/value` (PLC `qbNextTransfer`, a pulse the operator fires once per pallet). On each rising edge, the workflow queries `rearing_pallet_production_changes` for the latest RFID + weight rows logged since the previous pulse, resolves the first confirmed MO (+ its workorder) via `find_produce_product_order`, and runs `run_palletize_sequence` to close that ONE MO with REAL per-pallet `(rfid, weight)` data. The producing `stock.lot` is find-or-created per cycle from the operator's RFID (scoped to the produced product) and the component pick is validated by the sequence itself — no manual stock-transfer prerequisite.

**One pulse = one pallet = one MO with `qty=1`** (per-pulse close since 2026-05-19; single-MO model since 2026-06-17). Each pallet is created upstream as its own `qty=1` MO — there is no multi-pallet batching and no parent-MO/backorder chain anymore (`run_palletize_sequence_per_pallet` / `find_next_pallet_backorder` were removed from the palletize module). The operator gets immediate Odoo feedback after each press. The previous falling-edge-of-`ibPalletizeActivateWS` batch-close model is replaced; `active` / `count/cmd` / `trigger/cmd` are no longer consumed by the Odoo workflow (all still recorded by the Postgres change-log for audit). Requires `VOLARE_DB_ENABLED=true` — without Postgres the per-pulse handler aborts with `palletize_no_pg_ctx`.

### Depalletize harvest workflow (HLF)

| Variant | UNS topic prefix | Odoo product (HLF) | Raw lot consumed |
|---|---|---|---|
| HLF (Harvest Larvae & Frass) | `volare/volare01/op/hmi01/depalletize_HLF` | `Harvest - larvae & frass` | `Rearing pallet production` |

**Postgres-buffered, per-pulse close on `qbNextTransfer`** (same model as palletize since 2026-05-19). Operator stages RFID + weight for one pallet, performs the physical depal + transfer, presses `qbNextTransfer` once. On each rising edge, the workflow queries the change-log table `depalletize_hlf_changes` for the latest RFID + weight rows since the previous pulse, resolves the first confirmed MO via `find_produce_product_order`, and drives all 3 stages (bind lot → finish WO → create EP lot → mark_done → validate downstream picking) atomically for that ONE MO. One pulse = one pallet = one MO (`qty=1`) — no backorder chain (single-MO model since 2026-06-17, same as palletize). The previous batch-close model (falling edge of `ibDepalletizeActivateWS` zipping N pallets) is gone; that level and the other depalletize pulses (`qbDepalletizeTrigger` / `qbDepalletizeDone`) are still recorded for audit but no longer drive workflow steps.

Important: picking validation now happens at pulse-close time, NOT after physical transfer. The operator must press `qbNextTransfer` only AFTER the transfer is physically complete.

The workflow is the `DepalletizeHLFWorkflow` class — see `output_adapter/odoo_routers/workflows/depalletize_HLF_workflow.py` and `output_adapter/odoo_routers/depalletize_HLF/depalletize_HLF_sequence.py`. It is parameterized (`topic_prefix`, `product_name`, `raw_pallet_name`, `change_log_table`, `tag`) wired in `output_adapter/adapters/odoo_adapter.py`.

### Depalletize HC (Combined Harvest, BOM-004to008) workflow

Larger multi-stage workflow (5 stages, BOM-004 through BOM-008) gated by `bHcActive`. Six operator-press trigger pulses advance through WO1 → WO2 (temp_measured) → WO3 → bulkbag_present → WO4 → WO5 → `mark_done`. The dryer-temperature QC value is logged directly in Odoo's UI by the operator before pressing `temp_measured`; the middleware only advances the WO.

UNS topic prefix: `volare/volare01/op/hmi01/depalletize_HC` — see `output_adapter/odoo_routers/workflows/depalletize_HC_workflow.py`.

### Notes on concurrency

`OdooRouter.handle()` awaits each handler to completion before dispatching the next trigger, so one slow Odoo call (~2 s) stalls every other workflow's trigger on the same adapter. This is acceptable for current operator-paced throughput but is the first thing to revisit if a second HMI station is added — see `CLAUDE.md` for the documented constraint.

### Where things live

- Workflow classes: `output_adapter/odoo_routers/workflows/`
- Per-stage REST primitives: `output_adapter/odoo_routers/{palletize,depalletize_HLF,depalletize_HC,box_load}/`
- Shared HTTP client: `output_adapter/odoo_routers/odoo_client.py`
- Integration test scripts: `claude_test/` (run against the beta Odoo `volare.beta.avoin.systems`)

## Postgres Historian Integration

When `VOLARE_DB_ENABLED=true`, the middleware registers the `PostgresRouter` adapter alongside the others. The router is a thin dispatcher with the same shape as `OdooRouter`; the actual SQL + row shape live in per-table `Recorder` classes under `output_adapter/postgres_routers/`.

### Reachability + failure handling

- **Preflight (`verify_reachable`)**: at startup, the router runs `SELECT 1` against every configured endpoint (primary + any HA standbys) on ephemeral connections. It succeeds if **at least one** endpoint answers; it logs `FATAL` and exits only when **all** endpoints are unreachable — so the middleware can still boot on a healthy standby while the primary is down. Same fail-fast philosophy as the MQTT preflight, HA-aware.
- **Reconnect + failover (`PostgresConnectionManager`)**: the live connection is repaired at point-of-use. A dropped connection (network blip, DB restart, standby promotion) triggers a reconnect; if the current endpoint is unreachable the manager fails over to the next configured one and **stays there** (sticky — no automatic hop back to the primary), logging `postgres_failover from=… to=…`. On a connection-level error the failing statement is retried once on the new connection. Ordinary query errors (missing table, schema drift) are **not** failover events — they fall straight to the JSONL ledger. This replaces the old "connect once, never re-establish" model, where a single blip silently diverted all writes to JSONL and returned no rows to the workflows for the rest of the process lifetime.
- **Schema is NOT the adapter's responsibility**. Tables are provisioned out-of-band via the `table_initiate/` bootstrap scripts (`python table_initiate/run_all.py`, superuser creds in that folder's own `.env`). Because failover standbys are independent writable databases, the scripts provision **every** configured endpoint — set the same `VOLARE_DB_HOST_2` / `_3` (plus `VOLARE_PSQL_SUPERUSER_*_N` if creds differ) in `table_initiate/.env`; blank fields inherit the primary's, and one endpoint being down doesn't block the others. Skip the `_2`/`_3` vars if your standbys are streaming replicas — those receive DDL from the primary automatically. The recorders document the expected row shape in their docstrings; the router does not issue DDL and does not verify table existence at startup.
- **Per-INSERT fallback (JSONL ledger)**: only after reconnect/failover has been exhausted (no endpoint reachable), or when an INSERT fails for a non-connection reason (schema drift, missing column, permission revoked), the row is appended to `failed_rearing_pallet_events.jsonl` (path configurable via `VOLARE_DB_FAILED_EVENTS_PATH`) with the original row, the table name, the error string, and an ISO timestamp. Replay is manual today — write a script that reads the JSONL and re-INSERTs.

### Default recorders (palletize production)

Two recorders bind to the rearing-pallet-production palletize topic prefix simultaneously — they record different views of the same operator press:

| Table | When it writes | Row content | Purpose |
|---|---|---|---|
| `rearing_pallet_production` | Once per rising edge of the palletize trigger pulse (`qbPalletizeTrigger`) | Snapshot of `triggered_at` + staged `rfid` / `weight` / `pallet_count` at that instant | Manufacturing record — one row per pallet, typed columns, easy BI queries |
| `rearing_pallet_production_changes` | Every value change on any of the 6 palletize topics (trigger, active, next_transfer, count, rfid, weight) | `topic`, `value` (JSONB), `quality`, `timestamp`, `data_type`, `unit` | Forensic change log — every staging adjustment + every pulse, polymorphic typing. `PalletizeWorkflow` queries this table on each `qbNextTransfer` pulse to derive the closing pallet's RFID + weight. |

Both fall through to the same JSONL ledger on failure. The change log is queried for "what was the operator doing leading up to a press"; the summary table is queried for "how many pallets / total weight / which RFIDs".

### Reconciling against Odoo

Because both `PostgresRouter` and `OdooRouter` fan out from the same dispatcher in parallel (not in sequence), each operator press produces both a Postgres summary row AND an Odoo MO update. Comparing the two is a useful integrity check: a Postgres row with no matching Odoo `stock.lot` (or vice versa) indicates a silent failure on one side. No reconciliation job is wired in the repo today; the two tables exist as a latent parallel record that operations can query against Odoo whenever needed.

### Adding a new table

1. Create the table in Postgres out-of-band (DDL is not the middleware's concern). If it shares an existing schema, add its name to the `TABLES` list in the matching `table_initiate/` script; otherwise add a new script there and call it from `run_all.py` — either way it is created on every configured endpoint.
2. Write a `Recorder` class under `output_adapter/postgres_routers/` whose `triggers` property maps UNS topics to handlers and whose INSERT SQL matches the table schema.
3. Register the recorder by either passing it via `PostgresRouter(config, recorders=[...])` from the adapter factory, or by adding it to the default list inside `PostgresRouter.__init__`.

## Technology Stack

- Python 3.10+ (match/case, `X | Y` unions, `slots=True`)
- FastAPI + Uvicorn (ASGI)
- Pydantic / pydantic-settings (validation, config)
- structlog (structured logging)
- prometheus_client (metrics)
- asyncua (OPC-UA simulator)
