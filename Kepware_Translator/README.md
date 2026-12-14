# Kepware Translator

UNS Gateway for Volare BSF facility. Bridges Kepware OPC-UA Server (Siemens S7 PLCs) to downstream systems.

```
Siemens S7 PLCs -> Kepware OPC-UA -> Translator (FastAPI) -> Postgres / Odoo / MQTT
```

## Status

Live with 39 PLC + HMI tags across 8 process areas (fe, bl, re, se, pr, fr, rs, op) at ~10% CPU on a single Xeon core.

## Architecture

```
input_adapter/      PushReceiver — POST /iot/data
internal_logic/     Normalizer, UNSState, models, config, logging_setup
output_adapter/
  adapter_factory.py    Builds the adapter list at startup, runs preflight checks
  adapter_interface.py  OutputAdapter ABC + TagBroadcaster (parallel fan-out)
  adapters/             ConsoleAdapter, MqttPublisher, OdooRouter
  localhost_endpoint/   Dashboard — /api/topics snapshot
  odoo_routers/       Odoo MES integration
    odoo_client.py      Shared httpx.AsyncClient factory
    box_load/           One-shot REST helper (start WO -> finish WO -> mark MO done)
    palletize/
      palletize_workflow.py        HMI-trigger orchestration (one class, 3 product variants)
      palletize_sequence.py        One-shot 10-step REST runner (one MO per pallet, qty=1)
      palletize_functions.py       PalletizingSequence — REST primitive layer
```

## Endpoints

| Route            | Method | Description                                                             |
|------------------|--------|-------------------------------------------------------------------------|
| `/api/iot/data`  | POST   | Receives Kepware IoT Gateway push (requires `Authorization: Bearer <token>`) |
| `/api/health`    | GET    | Health + inferred Kepware REST Client agent status (see below)          |
| `/api/topics`    | GET    | JSON snapshot of all UNS topics                                         |

### `/api/health` response

`status` flips to `"degraded"` when no push has arrived within `KEPWARE_PUSH_TIMEOUT_S` (default 30s) — proxy for "is Kepware's REST Client agent still pushing?"

```json
{
  "status": "healthy",
  "kepware_pushing": true,
  "seconds_since_last_push": 1.42,
  "push_timeout_s": 30.0,
  "total_pushes": 842,
  "total_tag_updates": 20114,
  "total_parse_errors": 0
}
```

## Environment file

Copy the checked-in template and edit:

```bash
cp .env.example .env
```

`.env` is gitignored; `.env.example` is the reference. Settings map to four
`pydantic-settings` classes in `internal_logic/config.py`:

| Class | Prefix | Used by |
|---|---|---|
| `AppConfig` | `MIDDLEWARE_*`, `IOT_GATEWAY_API_KEY`, `STALENESS_*`, `KEPWARE_PUSH_TIMEOUT_S`, `LOG_FILE_*`, `RATE_LIMIT_*`, `SHUTDOWN_TIMEOUT_S` | always loaded |
| `OdooConfig` | `ODOO_*` | only when `ODOO_ENABLED=true` |
| `MqttConfig` | `MQTT_*` | only when `MQTT_ENABLED=true` (preflight-checks broker reachability) |
| `PostgresConfig` | `VOLARE_DB_*`, `VOLARE_WRITER_*` | only when `VOLARE_DB_ENABLED=true` (preflight across all endpoints; reconnect + sticky failover to HA standbys `*_2`/`*_3`) |

Two settings are load-bearing:
- **`IOT_GATEWAY_API_KEY`** — non-empty value required, the middleware refuses to start without it.
- **`ODOO_API_TOKEN`** — must include the `Bearer ` prefix when set.

## Running

```bash
# Activate venv, then:
python main.py
```

Toggle adapters in `.env`:
- `MQTT_ENABLED=true` — enables MQTT publisher (broker preflight-check at startup)
- `ODOO_ENABLED=true` + `ODOO_API_TOKEN=Bearer ...` — enables OdooRouter (drives palletize/mix/box-load workflows)

## Odoo workflows

OdooRouter constructs three `PalletizeWorkflow` instances by default — one per product variant (production, pupae, incubation). Each owns a unique UNS namespace slice and an Odoo `product_id.name` filter. Operator stages weight + RFID on the HMI, fires the `qbNextTransfer` pulse, and the workflow runs the 10-step Odoo sequence on the first confirmed MO for that variant.

The producing `stock.lot` is **find-or-created from the operator's RFID** (`/stock.lot/search_read` + `/stock.lot/create`, scoped to the produced product) and bound via the MO's plural `lot_producing_ids` many2many before mark_done. The sequence also validates the component pick itself (`/stock.picking/action_assign` + `/button_validate`). There is no manual-stock-transfer prerequisite and no `palletize_no_transferred_lot` abort (the old discover-the-pre-bound-lot model was retired 2026-06-17).

One pulse = one pallet = one MO with `qty=1`. There is no multi-pallet batching and no parent-MO/backorder chain — each pallet is created upstream as its own MO, and each `qbNextTransfer` press closes the next confirmed one found via `find_produce_product_order`.

Add a fourth product variant by appending one line to OdooRouter's default `workflows` list:

```python
PalletizeWorkflow(
    topic_prefix="volare/volare01/op/hmi02/palletize",
    product_name="Some other rearing pallet",
)
```

See `output_adapter/odoo_routers/workflows/palletize_workflow.py` for the class and `palletize_sequence.py` for the one-shot runner exercised by `claude_test/test_palletize_1284.py`.

## Future Optimizations (non-blocking, add when needed)

| Issue | When it matters | Effort |
|---|---|---|
| Per-tag object allocation (3 dataclasses per update) | Hundreds of tags | Medium |
| `datetime.fromtimestamp()` per tag | Thousands of tags/sec | Small |
| Pydantic `conlist` validation overhead | Very large batches | Small |
| Batch DB writes | When PostgresWriter is added | Built into adapter design |
| Backpressure (queue with max size) | When DB/MQTT slower than ingestion | Medium |
| Prometheus metrics | Production monitoring | Small |
| Retry / dead-letter for failed writes | When adapter failures need recovery | Medium |
| Concurrent OdooRouter handlers | When one slow Odoo call stalls others | Small (`asyncio.create_task`) |
| Real unit tests with mocked `httpx.AsyncClient` | Before any major refactor | Ongoing |

Note: deadband / change filtering is configured at the Kepware IoT Gateway level (closest to source), not in the middleware.

## Debug toggles

In `output_adapter/adapters/console_adapter.py`, the per-datapoint `logger.info(...)`
block in `handle()` is commented out by default. Uncomment it to print every
incoming UNS update to stdout — useful when wiring up Kepware for the first
time, but CPU-heavy under high throughput.
