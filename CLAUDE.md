# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

Volare BSF Middleware — a UNS (Unified Namespace) Gateway for an insect protein (Black Soldier Fly) production facility. The middleware bridges **Kepware OPC-UA Server** (connected to Siemens S7 PLCs) and downstream systems: PostgreSQL historian, Odoo MES, and MQTT broker.

```
Siemens S7 PLCs → Kepware OPC-UA → Middleware (FastAPI) → PostgreSQL / Odoo / MQTT
```

## Repository Structure

```
Kepware_Translator/          # Main application package (installed via pyproject.toml)
├── main.py                  # Entry point — defines BASE_DIR / MAPPINGS_FILE inline
├── pyproject.toml           # Package metadata + dependency pin
├── uns_mappings.yaml        # Tag mapping config (52 PLC + HMI signals, 6 of them PLACEHOLDER Openness selection BOOLs)
├── .env.example             # Environment variable template
├── input_adapter/
│   ├── push_receiver.py     # PushReceiver — FastAPI POST /iot/data endpoint
│   ├── payload.py           # IoTPayload Pydantic model
│   ├── stabilized_value_recorder.py  # StabilizedValueRecorder — settled-weight logger (PG recorder, lives here as it reads UNS)
│   ├── pallet_reading.py             # PalletReadingDetector + PALLET_STATIONS — pure settled-weight/RFID-per-pallet logic
│   └── pallet_reading_recorder.py    # PalletReadingRecorder — writes pallet_readings (PG recorder)
├── internal_logic/
│   ├── config.py            # AppConfig, PostgresConfig, OdooConfig, MqttConfig
│   ├── logging_setup.py     # Structured logging init (console + rotating file)
│   ├── models.py            # RawTagUpdate, UNSDataPoint, TagMapping, Quality
│   ├── normalizer.py        # Normalizer — tag path → UNS topic, type coercion
│   └── state.py             # UNSState — in-memory latest values, stability/staleness
├── output_adapter/
│   ├── adapter_interface.py # OutputAdapter ABC, TagBroadcaster, DispatchContext
│   ├── adapter_factory.py   # build_adapters() — preflight checks + wiring
│   ├── adapters/
│   │   ├── console_adapter.py   # ConsoleAdapter — logs to terminal (always on)
│   │   ├── mqtt_adapter.py      # MqttPublisher — publishes to MQTT broker
│   │   ├── odoo_adapter.py      # OdooRouter — dispatches to Odoo workflows
│   │   └── postgres_adapter.py  # PostgresRouter — dispatches to per-table recorders
│   ├── odoo_routers/
│   │   ├── odoo_client.py           # Odoo REST API wrapper
│   │   ├── palletize/               # Palletize REST primitives + sequence
│   │   ├── depalletize_HLF/         # HLF depalletize REST + sequence + staged
│   │   ├── depalletize_HC/          # HC depalletize REST + one-shot session close
│   │   ├── box_load/                # Box loading (placeholder)
│   │   └── workflows/               # Workflow orchestrators
│   │       ├── palletize_workflow.py           # simulated variants: pupae / empty box (per-pulse qbNextTransfer)
│   │       ├── palletize_station_workflow.py   # real-tag stations WS1/WS2: Openness selection, FIFO queue, T-ONE + MO finish
│   │       ├── depalletize_HLF_workflow.py     # 1 variant: HLF
│   │       └── depalletize_HC_workflow.py      # Harvest Combined session-bracketed close
│   ├── postgres_routers/
│   │   ├── rearing_pallet_production_recorder.py        # Palletize summary table
│   │   ├── rearing_pallet_production_change_recorder.py # Palletize audit log
│   │   ├── depalletize_hlf_recorder.py                  # Depal HLF summary table
│   │   └── depalletize_hlf_change_recorder.py           # Depal HLF audit log
│   └── localhost_endpoint/
│       └── dashboard.py     # Dashboard — FastAPI routes for /api/topics, /api/events
table_initiate/              # Standalone DDL bootstrap scripts (3 kinds, consolidated 2026-06-17)
├── run_all.py               # Runs the 3 scripts below against every configured endpoint
├── db_endpoints.py          # Shared .env loading + endpoint list (primary + HA standbys _2/_3)
├── summary_tables.py        # 7 per-variant summary tables (1 row per trigger press)
├── change_tables.py         # 7 per-variant change-log tables (1 row per value change)
├── stabilized_values.py     # 1 shared settled-weight table (1 row per gating pulse: qbNextTransfer, or qbBatchDone for HC)
└── palletize_tables.py      # pallet_readings + palletize_cycle_events (real-tag palletize stations)
plc_simulator/               # PLC tag + HMI button simulator for testing
claude_test/                 # Dev/debug test harnesses (not CI — manual Odoo tests)
demos/                       # Demo scenario scripts (palletize, depal, harvest)
Kepware_translator_guide.md  # Integration guide for PLC/Kepware engineers
```

## Architecture

### Data Flow Pipeline

1. **Ingestion** — `PushReceiver`: FastAPI HTTP server receiving `POST /iot/data` from Kepware IoT Gateway agent
2. **Normalization** — `Normalizer` maps raw Kepware tag paths to UNS topics via `uns_mappings.yaml`, performs type coercion, CCP range validation, and NaN/Inf filtering
3. **State Tracking** — `UNSState` maintains latest value per topic in-memory, provides stability detection (analog tolerance ±2.0) and staleness detection
4. **Dispatch** — `TagBroadcaster` fans out each `UNSDataPoint` to all registered `OutputAdapter` implementations via `asyncio.gather`

### Key Design Decisions

- **Immutable data models**: `RawTagUpdate`, `UNSDataPoint`, `TagMapping` are frozen dataclasses with `__slots__` for memory efficiency under high throughput
- **Kepware paths never leak past ingestion**: all downstream code works exclusively with UNS topics
- **State updated before dispatch**: routing conditions in output adapters always see the freshest state (no race conditions)
- **Observer pattern**: `OutputAdapter` ABC (`start`, `handle`, `flush`, `stop`) — implementations: ConsoleAdapter, MqttPublisher, OdooRouter, PostgresRouter

### Import Paths

All imports use package-relative paths from `Kepware_Translator/` root (added to `sys.path` by `main.py`):
- `internal_logic.models` — Quality, TagMapping, RawTagUpdate, UNSDataPoint
- `internal_logic.state` — UNSState
- `internal_logic.config` — AppConfig, PostgresConfig, OdooConfig, MqttConfig
- `internal_logic.logging_setup` — setup_logging
- `internal_logic.normalizer` — Normalizer
- `input_adapter.push_receiver` — PushReceiver
- `input_adapter.stabilized_value_recorder` — StabilizedValueRecorder (UNS-gated settled-weight logger; dispatched by PostgresRouter)
- `output_adapter.adapter_interface` — OutputAdapter, TagBroadcaster, DispatchContext
- `output_adapter.adapter_factory` — build_adapters
- `output_adapter.adapters.console_adapter` — ConsoleAdapter
- `output_adapter.adapters.mqtt_adapter` — MqttPublisher
- `output_adapter.adapters.odoo_adapter` — OdooRouter
- `output_adapter.adapters.postgres_adapter` — PostgresRouter
- `output_adapter.localhost_endpoint.dashboard` — Dashboard

### Configuration

12-factor: secrets and connection details from env vars (Pydantic `BaseSettings`), structured data from YAML files. Template at `Kepware_Translator/.env.example`.

- `AppConfig` — HTTP bind, API key (C1 — required), rate limit, staleness interval, log file rotation, shutdown timeout
- `PostgresConfig` — Volare SCADA DB writer creds, JSONL fallback path for failed INSERTs. Enable via `VOLARE_DB_ENABLED=true`
- `OdooConfig` — Odoo API base URL + token. Enable via `ODOO_ENABLED=true`
- `MqttConfig` — MQTT broker connection, in-memory buffer cap, reconnect backoff. Enable via `MQTT_ENABLED=true`

### Tag Mappings

`uns_mappings.yaml` defines 52 tags organized by workflow (palletize stations WS1 + WS2 × 6 real tags each, pupae + empty box pallet × 7 simulated each, depalletize HLF × 7, depalletize HC × 13 — real `rearingHCDepalletize` block, corrected 2026-07-21, plus 6 **PLACEHOLDER** Openness selection BOOLs under `palletize_select/`). **Real-tag palletize stations:** WS1 = `LWT_Data.LWT_dbWSData.LWT_WS.WS1` (`WS1C` control bits + `WS1G` RFID/weight) under the historical `palletize` prefix; WS2 = `LWT_WS.WS2` (`WS2CO` + `WS2G`) under the historical `palletize_incubation` prefix — the prefixes and the `rearing_pallet_production*` / `rearing_pallet_incubation*` tables hold rows of **any** product made on that station. Tags: `xRobotPalDone`→`start` (summary row), `xStrapDone`→`middle`, `xAGV_Complete`→`end`, `xStartStatus`→`active` (audit), `sRFID`, `diWeight` (DINT, raw in the UNS; **WS1 = raw/100, WS2 = raw/10**). See "Palletize stations" below for the flow. All other variants still route through the simulated `dbWeightStationDataSim` block via Kepware to UNS topics under `volare/volare01/op/hmi01/`. The `kepware_path` field must exactly match the `id` in Kepware payloads (case-sensitive). An earlier block of ~24 `Simulated.Sim.Siemens_S7.*` scaffolding entries was removed 2026-05-19 — restore from git if needed.

### Security Annotations in Code

Comments like `C1`, `C2`, `C3`, `C4`, `H2`, `H3`, `H5`, `L1`, `M2`, `M4` are traceability tags for security/compliance requirements. Preserve them when editing.

## Output Adapters

### Adapter Factory & Startup Order

`adapter_factory.build_adapters()` wires adapters in this order:
1. **ConsoleAdapter** — always active (debugging / demo)
2. **PostgresRouter** — if `VOLARE_DB_ENABLED=true`; preflight `SELECT 1` (FATAL on failure)
3. **OdooRouter** — if `ODOO_ENABLED=true`; receives `postgres_router` reference so workflows can query PG change-logs
4. **MqttPublisher** — if `MQTT_ENABLED=true`; preflight broker connect (FATAL on failure)

Postgres is built before Odoo so the PG reference is available. If Postgres is disabled, the palletize `qbNextTransfer` handler logs `palletize_no_pg_ctx` and aborts.

### PostgresRouter

Thin dispatcher at `output_adapter/adapters/postgres_adapter.py`. Per-table recorders live under `output_adapter/postgres_routers/`, each advertising `triggers: dict[str, RecordHandler]` that map UNS topics to INSERT handlers. All recorders share a JSONL fallback sink for failed INSERTs. To add a new table: (1) create the table in Postgres out-of-band (DDL scripts in `table_initiate/`); (2) write a Recorder class; (3) register it in PostgresRouter. No dispatch logic changes required.

**Connection manager + HA failover (2026-07-16):** the live connection is owned by `PostgresConnectionManager` (in `postgres_adapter.py`), not a one-time `self._conn` snapshot. It reconnects at point-of-use and fails over across the endpoints from `PostgresConfig.endpoints()` — the primary plus optional writable standbys `VOLARE_DB_*_2` / `*_3` (per-endpoint creds; blank fields inherit primary). Failover is **sticky** (stays on the active standby; no auto hop-back to primary), connection-level errors retry once + fail over, ordinary query errors go straight to JSONL. Both the write path (`PostgresRouter.handle`) and the Odoo read path (`OdooRouter` builds `PostgresDispatchContext(manager=..., fallback=...)`) share the one manager. `verify_reachable` preflight is now FATAL only if **all** endpoints fail. Design notes + deferred reliability ideas: `docs/db-failover-and-review-notes.md`.

Current recorders:
- `rearing_pallet_production_recorder.py` / `_change_recorder.py` — palletize summary + audit
- `depalletize_hlf_recorder.py` / `_change_recorder.py` — depal HLF summary + audit
- `depalletize_hc_change_recorder.py` — HC audit (added 2026-07-21). One parameterized class registered **twice**: `depalletize_hc` (depal topics) + `depalletize_hc_batch` (thermal/batch topics). No summary recorder — the HC workflow reads RFIDs back out of `depalletize_hc`.
- `stabilized_value_recorder.py` — settled-weight logger, gated on a configurable pulse (`gate_suffix`, default `qbNextTransfer`; HC uses `qbBatchDone`) rising edge (added 2026-06-17). **Lives in `input_adapter/`, not `postgres_routers/`** — it reads the UNS stream, so it was filed in the input layer; `PostgresRouter` still imports and dispatches it like any other recorder.

Pupae / incubation / empty box pallet variants share recorder classes parameterized with different table names.

**StabilizedValueRecorder** is a sibling of the Odoo workflow trigger: on each `qbNextTransfer` rising edge it snapshots the variant's weight from `UNSState`, asks `UNSState.value_stable_seconds()` how long it held within the weight tag's per-tag `stability_tolerance`, compares against that tag's `stability_seconds` (set in `uns_mappings.yaml`), and writes ONE row per pulse to the single shared `stabilized_values` table — always, with a `stable` boolean (unstable presses are logged too, plus a `stabilized_value_unstable` warning). It is read-only w.r.t. the workflow — it neither blocks nor alters the close. All 5 per-pulse variants register one instance each (gated on `qbNextTransfer`); HC also registers one, gated on `qbBatchDone` (one settled-weight row per rearing pallet consumed) via the `gate_suffix` param added 2026-07-21 — all point at `stabilized_values` (rows differentiated by `topic` / `topic_prefix`). Timing is PLC-source-timestamp based (same as `value_stable_seconds`), so it answers "was the scale settled as of the last sample before the press".

### OdooRouter extension rules

`OdooRouter` (at `Kepware_Translator/output_adapter/adapters/odoo_adapter.py`) is a thin dispatcher. Business logic lives in `Workflow` classes under `output_adapter/odoo_routers/workflows/`; the per-stage REST primitives + one-shot sequence helpers live alongside under `output_adapter/odoo_routers/<stage>/` (e.g. `palletize/`, `depalletize_HLF/`, `depalletize_HC/`, `box_load/`). Adding or extending workflows must obey these rules — the architecture supports simultaneous workflows, but only under the following constraints.

1. **Unique UNS topics per workflow.** The adapter merges every workflow's `triggers` dict into one flat routing table at `__init__`. Topic collisions are silent-ish: last-registered wins and the adapter logs `odoo_trigger_conflict topic=... kept=<ClassName>`. Each workflow must own a namespace slice (`/palletize/...`, `/depalletize/...`, `/harvest/...`). Never register two workflows on the same topic.

2. **Parameterize station-scoped workflows.** `PalletizeWorkflow` is instantiated 2x (pupae / empty box, simulated) and `PalletizeStationWorkflow` 2x (WS1 / WS2) with different parameters. `DepalletizeHLFWorkflow` is instantiated once (HLF) but takes the same parameters. Do **not** duplicate workflow classes per variant — parameterize in `__init__`.

3. **Handler execution is serialized per adapter.** `OdooRouter.handle()` awaits each handler to completion before dispatching the next trigger, so one slow Odoo call (say, 2 s) stalls every other workflow's trigger on that adapter. If concurrent execution is required, wrap the handler body in `asyncio.create_task(...)` (fire-and-forget) and return immediately. As of 2026-06-08 no handler does this — total trigger throughput is gated by the slowest Odoo call in flight.

## Technology Stack

- **Python 3.10+** (uses `match/case`, `X | Y` union types, `slots=True`)
- **FastAPI** + **Uvicorn** (ASGI HTTP server)
- **Pydantic** / **pydantic-settings** (validation, config)
- **structlog** (structured logging)
- **psycopg** (async PostgreSQL client — used by PostgresRouter)
- **aiomqtt** (async MQTT client)
- **PyYAML** (mapping/config loading)

## Running

```bash
# Required env vars
export INGESTION_MODE=push
export IOT_GATEWAY_API_KEY=your-secret-key

# Start
python Kepware_Translator/main.py

# Health check
curl http://localhost:8080/health

# Send test tag
curl -X POST http://localhost:8080/iot/data \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer YOUR_KEY" \
  -d '{"values": [{"id": "Siemens_S7.RE_SAP1.SCALE1_WEIGHT", "v": 647.3, "q": true, "t": 1713100800000}]}'

# View topics
curl http://localhost:8080/api/topics

# Live event stream (SSE)
curl http://localhost:8080/api/events
```

## Workflow Trigger Sequencing

Tag signals trigger Odoo manufacturing workflows. All live workflows use the **per-pulse close on `qbNextTransfer` rising edge** model (reworked 2026-05-19).

### Palletize stations WS1 / WS2 (real tags, 2026-12-03)

`palletize_station_workflow.PalletizeStationWorkflow` — one instance per station (WS1 on the `palletize` prefix, WS2 on `palletize_incubation`). Any palletize product can run on either station; **what** is made comes from **TIA Openness level BOOLs** (`palletize_select/product/<production|incubation|pupae|empty_box>` + `palletize_select/station/<ws1|ws2>`, PLACEHOLDER kepware paths until the tags exist). One product at a time; exactly one product BOOL + the station BOOL must be on, otherwise nothing happens (`palletize_selection_invalid` — a procedure issue).

Per pallet: MO (made + confirmed by an operator, store transfer created with it, components predefined) → `xRobotPalDone` → `xStrapDone` → RFID → weight → `xAGV_Complete`.
- **`xStrapDone`**: oldest open MO of the selected product with operation type `Palletizing (WSx)` that isn't queued yet (`PalletizingSequence.find_oldest_station_order(..., exclude_mo_ids)`), pallet appended to the station's FIFO queue (`mo_pinned`), MO's store transfer (`Store Rearing Pallet WSx`) sent to T-ONE (`request_store_transport`). No MO = planning fault: the pallet is still queued with `mo_id` NULL so the queue stays aligned.
- **RFID + weight**: `PalletReadingRecorder` (PostgresRouter, runs even with Odoo off) feeds `PalletReadingDetector` — port of the MQTT prototype `record_rfid_weight.py` (prototype WS2/WS3/WS6 = real WS1/WS2/WS3): settle within ±band for `stable_seconds` (WS1 ±0.1 kg, WS2 ±1.0 kg, 5 s), reset below 1 kg, pallet type by kg range (quality log only), RFID "before" (counts only if it differs from the previous pallet's — `sRFID` holds its value). No timer: the scale jitters, so samples keep arriving. Rows → `pallet_readings`.
- **`xAGV_Complete`**: finish the FRONT of the queue (`finish_palletize_mo`: WO start/finish, RFID lot, bind, mark done, weight **in kg**) with the oldest unclaimed first-of-pallet reading after its strap (the scale is far after the strapping; FIFO). Missing → placeholders weight `99999`, RFID `no_rfid_<MO name>`. The pallet leaves the queue whether or not Odoo succeeded.
- The queue is `palletize_cycle_events` (insert-only; open cycles = `mo_pinned` without `mo_finished`/`mo_finish_failed`/`cycle_closed`) — survives restarts, traceable by hand.
- **Safety switch `PALLETIZE_STATION_ODOO`** (default `false`): dry run — MO lookups (read-only) and queue events still run, every Odoo write (T-ONE, MO finish) is logged as `palletize_dry_run` instead. Rollout: stage 1 compare `pallet_readings` against the prototype CSV; stage 2 set the Openness paths and switch it on. In dry run the same open MO can be pinned again on the next pallet (it never gets finished) — expected.

### Palletize simulated variants (pupae / empty box)

`palletize_workflow.PalletizeWorkflow` — instantiated 2x (simulated pupae + empty box; production/incubation moved to the station workflow above) with different `topic_prefix` + `change_log_table`. The empty box pallet variant (added 2026-07-20, prefix `palletize_empty_box`, tables `empty_box_pallet` / `empty_box_pallet_changes`) targets the Odoo product **"Empty Box pallet"** (capital B — verbatim). Both the Odoo product (product.product id 71, BOM-EP1 WS3, qty 1) and the PLC struct `dbWeightStationDataSim.emptyBoxPallet` were confirmed 2026-07-20 — the product via the Odoo API, the struct against the Kepware Server 7 config. Listens on `<prefix>/next_transfer/cmd/value` — a BOOL pulse the operator fires once per physical pallet. On each rising edge, the workflow takes the **latest RFID** by table `id` from the variant's `_changes` table, and the **stabilized weight** from the shared `stabilized_values` table — that weight row is written by `StabilizedValueRecorder` on this same pulse, so the workflow first `await asyncio.sleep(stabilized_read_delay_s)` (default 1.0 s) to let the recorder's write land before reading it (Option B, 2026-06-17; both run as parallel adapters on one shared PG connection). It then resolves the first confirmed MO (+ its workorder) via `find_produce_product_order` and runs `run_palletize_sequence` to close that ONE MO. The `stable` flag is logged (`weight_stable` on `palletize_close_pulse`) but does **not** currently block the close. **Every pallet is its own MO with `qty=1`** — the parent-MO/backorder-chain + multi-pallet batching model was retired 2026-06-17 (`run_palletize_sequence_per_pallet` / `find_next_pallet_backorder` removed from the palletize module). The 10-step "new palletize workflow" (`New palletize workflow.txt`) validates the component pick (`stock.picking` action_assign + button_validate) and find-or-creates the producing lot from the operator's RFID itself — there is no longer a manual-stock-transfer prerequisite or `palletize_no_transferred_lot` abort. **Odoo API quirks (fixed 2026-06-18):** this Odoo instance exposes the MO's producing lot as the plural many2many `lot_producing_ids` — the singular `lot_producing_id` does **not** exist on `mrp.production` — so step 6b writes `{"lot_producing_ids": [[6, 0, [lot_id]]]}` and step 8 reads `lot_producing_ids` (a list; take the first). Also, `/stock.lot/create` takes `{"vals_list": [{...}]}`, not `{"vals": {...}}`. The HLF depalletize primitives already read the plural field. The window lower bound is `self._last_close_ts` (in-memory) or — on the first pulse after a restart — the most recent prior `next_transfer=true` row from PG. `ibPalletizeActivateWS` is now audit-only (still recorded for the staging-session trail; no longer drives Odoo).

### Depalletize HLF

The HRPI / HRPPu variants were removed 2026-12-02 (YAML mappings, workflow + recorder registrations, DDL entries) — restore from git if needed. Existing `depalletize_hrpi*` / `depalletize_hrppu*` tables in Postgres were not dropped.

`depalletize_HLF_workflow.DepalletizeHLFWorkflow` — same per-pulse-on-qbNextTransfer model as palletize, including the same Option B weight sourcing: latest RFID from the variant's `_changes` table + stabilized weight from `stabilized_values` after a `stabilized_read_delay_s` wait. One rising edge of `qbNextTransfer` resolves the first confirmed MO via `find_produce_product_order` and runs all 3 stages (bind lot → finish WO → create EP lot → mark_done → validate downstream picking) atomically for that ONE MO via `run_depalletize_HLF_sequence`. One pulse = one MO (`qty=1`) — the backorder chain + per-pallet driver were removed 2026-06-17, same as palletize. Other pulses (`qbDepalletizeTrigger` / `qbDepalletizeDone`) and the `ibDepalletizeActivateWS` level remain audit-only.

### Depalletize HC (Harvest Combined)

`depalletize_HC_workflow.DepalletizeHCWorkflow` — **WS-session-bracketed close** (reworked 2026-07-21; the old 7-trigger in-memory state machine is retired). The Odoo side stays ONE "Combined harvest" MO with 5 workorders. The only trigger is the session bracket `active/pv/value` (PLC `ibDepalletizeActivateWS`): the **rising edge** pins the MO (`stage_hc_active`: assign + `qty_producing=1`), then requests T-ONE for **all** the MO's inbound transfers via the dedicated `depalletize_HC/depalletize_HC_tone.py` module (`request_tone_pull_in` — one T-ONE per open transfer, since a session pulls in N pallets; a failure warns but keeps the session open), and stamps the session-start timestamp; the **falling edge** resolves the session's **(RFID, settled-weight) pairs** — **one per `qbBatchDone`** rising edge (the batch divider), latest-wins within each batch sub-window (RFID from the `depalletize_hc` change-log; weight from the `stabilized_values` row `StabilizedValueRecorder` wrote on that same `qbBatchDone`, matched on `triggered_at`) — and runs `run_depalletize_HC_sequence` (`depalletize_HC/depalletize_HC_sequence.py`) to bind **all** those rearing-pallet lots to the MO's raw move (`bind_lots_to_move`, `[[6,0,[...]]]`) and close it: WO1 → binds+`weight_end` → WO2–5 → by-product lots (PM + EP) → `mark_done`. Sourced from Postgres like palletize/HLF; requires `pg_ctx` (logs `hc_no_pg_ctx` + aborts if Postgres is disabled). **Per-pallet `weight_end` IS stamped to Odoo as of 2026-07-24** (`DepalletizingHCSequence.set_weight_end` → `/stock.lot/write`, mirroring HLF): each bound rearing-pallet lot gets its batch's settled weight; the write is best-effort (a failure warns, never aborts the close), and a batch with no positive weight leaves `weight_end` unset. The MO itself still carries no weight field. All other tags (`qbNextTransfer`, `qbDepalletizeTrigger`, `qbDepalletizeDone`, `lrThermalDrying`, `qbThermalDryingDone`, `qbPressExtractingDone`, `qbFilterDone`, `qbFrassTreatmentDone`, `iDepalletizeCount`) are audit-only. **Open (Odoo model):** the single MO's raw move must accept N rearing-pallet lots, and by-product lot counts / `qty_producing` may need to scale with N — confirm with the Odoo dev.

### Cross-cutting notes

- **One pulse = one pallet = one MO (`qty=1`)**: applies to BOTH palletize and depalletize HLF (2026-06-17). The previous batch-close model (falling edge of `ibPalletizeActivateWS`) and the per-pallet backorder chain are gone everywhere — `run_palletize_sequence_per_pallet`, `run_depalletize_HLF_sequence_per_pallet`, and `find_next_pallet_backorder` were all removed. Each pulse closes one confirmed `qty=1` MO via the single-MO entry point (`run_palletize_sequence` / `run_depalletize_HLF_sequence`); operators get immediate feedback per pallet. Dev harnesses: `claude_test/test_palletize_1284.py` (palletize single MO) and `claude_test/test_depalletize_HLF_staged.py` (HLF stages). `test_multi_palletize.py` was deleted with the multi-pallet driver.
- **OdooRouter needs PostgresRouter wired**: PalletizeWorkflow and DepalletizeHLFWorkflow require a `pg_ctx` to query their change-logs. `OdooRouter.__init__(postgres_router=...)` does this; `adapter_factory.build_adapters` constructs Postgres first so the reference is available. If Postgres is disabled, the next-transfer handler logs `palletize_no_pg_ctx` and aborts the close.
- **Harvest event logging**: harvest workflows log events prefixed by variant tag (e.g. hlf) for traceability.
- **Decommissioned scaffolding (2026-05-19)**: feed kitchen (MIXER1_READY / BATCH_COMPLETE / ingredient weights), box loading (BOX_FILLED pulse), and harvest sieving (HARVEST_READY / HARVEST_COMPLETE) trigger flows were aspirational placeholders — never wired to a workflow class. Their `Simulated.Sim.Siemens_S7.*` mappings were removed from `uns_mappings.yaml`. Restore from git history when a real workflow needs them.

## Database Schema (table_initiate/)

Standalone DDL bootstrap scripts for Postgres tables, run via `table_initiate/run_all.py`. Each workflow variant has a summary table + audit (`_changes`) table:

| Workflow | Summary table | Audit table |
|---|---|---|
| Palletize Production | `rearing_pallet_production` | `rearing_pallet_production_changes` |
| Palletize Pupae | `rearing_pallet_pupae` | `rearing_pallet_pupae_changes` |
| Palletize Incubation | `rearing_pallet_incubation` | `rearing_pallet_incubation_changes` |
| Palletize Empty Box | `empty_box_pallet` | `empty_box_pallet_changes` |
| Depalletize HLF | `depalletize_hlf` | `depalletize_hlf_changes` |

**Depalletize HC is different** — no per-trigger summary table. It has **two audit tables** (both the polymorphic `_changes` schema, added to `table_initiate/change_tables.py` 2026-07-21): `depalletize_hc` (depal-side: rfid, weight, next_transfer, active, trigger, done, count) and `depalletize_hc_batch` (thermal/batch-side: thermal_drying, thermal_drying_done, press_done, filter_done, frass_done, batch_done). The workflow reads RFIDs back out of `depalletize_hc` at the session-falling-edge close; `qbBatchDone` rows in `depalletize_hc_batch` are the batch dividers. Written by the parameterized `DepalletizeHCChangeRecorder` (one instance per table).

Real-tag palletize stations (`table_initiate/palletize_tables.py`): `pallet_readings` (settled weight + RFID per pallet, quality log) and `palletize_cycle_events` (per-station FIFO queue / pallet cycle trail).

Plus one **shared, cross-variant** table (not per-variant): `stabilized_values` — settled-weight rows from `StabilizedValueRecorder`, one per gating pulse (`qbNextTransfer` for the 5 per-pulse variants; `qbBatchDone` for HC), keyed by `topic` / `topic_prefix`. DDL: `table_initiate/stabilized_values.py`.

Schema is provisioned out-of-band (DBA / init script). The middleware never runs DDL — it only INSERTs.

**HA provisioning (2026-07-17):** the scripts run against **every** configured endpoint, not just one — `table_initiate/db_endpoints.py` reads this folder's own `.env` via python-dotenv and mirrors the middleware's failover-endpoint rules (`VOLARE_DB_HOST_2`/`_3` non-empty = configured; blank per-endpoint fields — incl. `VOLARE_PSQL_SUPERUSER_*_N` — inherit the primary's). Needed because failover standbys are independent writable databases. One endpoint failing doesn't block the others (exit code is still non-zero). Skip the `_2`/`_3` vars for streaming replicas — those get DDL via replication.

## Project Status & Session Handoff

Claude's auto-memory is per-machine, so durable working context lives here (checked in) to continue on any computer.

### Release / branching (2026-12-03)

- **Phase: beta** — feature work continues; not production-complete.
- Tag **`v0.1.0-beta`** (annotated, on commit `f39644f`) = the beta-entry snapshot. Version matches `Kepware_Translator/pyproject.toml` (`0.1.0`).
- Branch **`beta`** created from that same commit and pushed (`origin/beta`). `master` also continues; decide per change which branch to commit to (default so far: `master`). On a new machine: `git fetch --all --tags && git switch beta` (or stay on `master`).

### Working conventions (user preferences)

- **List every changed file path** whenever making changes (in the closing summary at minimum).
- **No local test environment**: the Windows dev machine has no Kepware, no PostgreSQL, and no runtime deps (psycopg, fastapi...). Don't run the middleware, DDL scripts, or smoke tests locally and don't pip-install to simulate. Verify with `python -m py_compile` + review; tell the user which log lines / outputs to check on the server after they push.
- **Odoo is reachable from the dev machine** (remote HTTPS, REST base `/json/2`, `POST {base_url}/json/2/<model>/<method>`) — useful for checking product names. It requires `Authorization: Bearer <token>`; `odoo_client.py` sends `ODOO_API_TOKEN` verbatim, so the server `.env` must contain `ODOO_API_TOKEN=Bearer <token>` (prefix in the value, not the code).

### Open items

- **Palletize stations:** Openness tag paths (placeholders in `uns_mappings.yaml`); WS2 RFID order + pallet-type ranges are prototype TODOs; first live test of T-ONE on a not-yet-done MO's store transfer.

- **HC Odoo-model risk (confirm with Odoo dev):** does the single "Combined harvest" MO's raw move accept N rearing-pallet lots, and must by-product lot counts / `qty_producing` scale with N? Logging path is safe regardless.
- The HC design was settled 2026-07-21 (single MO / 5 WOs, close on `ibDepalletizeActivateWS` falling edge, two audit tables, real block `rearingHCDepalletize`) and is implemented — see "Depalletize HC" above.
- Palletize `validate_picking` backslash-URL bug (flagged 2026-07-20) — **verified fixed** 2026-12-03 (`/stock.picking/button_validate`).
