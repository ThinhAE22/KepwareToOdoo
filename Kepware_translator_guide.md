# Kepware / IoT Gateway Integration Guide

**For:** PLC & Kepware configuration engineer
**System:** Volare BSF Middleware — UNS Gateway
**Version:** 2026-04-20

---

## What This Middleware Does

The middleware sits between Kepware Server (connected to Siemens S7 PLCs) and downstream systems (PostgreSQL historian, Odoo MES, MQTT broker). It receives raw PLC tag values, normalizes them into a Unified Namespace (ISA-95 topic hierarchy), and routes them to downstream subscribers.

```
Siemens S7 PLCs → Kepware OPC-UA Server → Middleware → PostgreSQL / Odoo / MQTT
```

---

## How To Connect Kepware

### Option A: IoT Gateway Push (preferred)

Kepware's IoT Gateway agent pushes tag updates to the middleware via HTTP POST.

**Endpoint:** `POST http://<middleware-host>:8080/api/iot/data`

All HTTP routes are grouped under a unified `/api/` prefix for consistency.

**Authentication:** Header `Authorization: Bearer <configured key>` (standard RFC 6750 bearer token)

**Payload format:**

```json
{
  "timestamp": 1713100800000,
  "values": [
    {
      "id": "Simulated.Sim.Siemens_S7.RE_SAP1.RFID_STATION1",
      "v": "PLT-0042",
      "q": true,
      "t": 1713100800000
    },
    {
      "id": "Simulated.Sim.Siemens_S7.RE_SAP1.SCALE1_WEIGHT",
      "v": 647.3,
      "q": true,
      "t": 1713100800123
    }
  ]
}
```

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `timestamp` | int | No | Batch timestamp (unix epoch ms), ignored if per-value `t` is set |
| `values` | array | Yes | Array of tag updates (max 10,000 per request) |
| `values[].id` | string | Yes | Kepware tag path (max 256 chars) |
| `values[].v` | any | Yes | Tag value (int, float, bool, or string) |
| `values[].q` | bool | No | Quality flag (default: true). Set false if PLC reports bad quality |
| `values[].t` | int | Yes | Timestamp in milliseconds (unix epoch, must be > 0) |

**Response:**

```json
{"status": "ok", "processed": 2, "errors": 0}
```

**Error responses:**

| Code | Reason |
|------|--------|
| 401 | Invalid or missing `Authorization: Bearer <token>` header |
| 422 | Payload validation failed (bad field types, missing required fields) |
| 429 | Rate limit exceeded (default: 100 req/s) |

**Kepware IoT Gateway agent configuration:**
- URL: `http://<middleware-ip>:8080/api/iot/data`
- Method: POST
- Content-Type: application/json
- Add custom header: `Authorization: Bearer <your-key>`
- Publish interval: match PLC scan rate (typically 100-1000ms)
- Include quality and timestamp

### Option B: Polling (deferred — not implemented in v0.1)

An earlier draft of this guide described a polling mode (`INGESTION_MODE=poll`) that would have the middleware call Kepware's REST Server at `POST https://<kepware-host>:57412/iotgateway/read` with Basic auth. **This mode is not built in v0.1** and is not a meaningful availability fallback for this deployment:

- Push (IoT Gateway agent) and poll (REST Server) are **both** licensed PTC add-ons — poll is not a free alternative to push.
- Both paths terminate at the same Kepware instance on the same host. If Kepware stops, push and poll fail together. Redundancy belongs at the Kepware/PLC layer, not the middleware.

The only deployment scenario that would justify building poll mode is a **firewall topology constraint** — e.g. OT-zone rules that forbid Kepware from initiating outbound HTTP to the middleware, while allowing the middleware to initiate inbound connections to Kepware. If that constraint appears, poll mode can be added as a sibling input adapter alongside `PushReceiver`, reusing the same normalizer, state, and dispatch pipeline.

Until then, configure Kepware's IoT Gateway agent (Option A) and ignore the poll-mode env vars.

---

## Tag Mapping Table

The middleware only processes tags listed in `config/uns_mappings.yaml`. Tags not in this table are silently dropped with a one-time warning in the log.

**The `id` field in the payload must exactly match the `kepware_path` below.**

**Naming conventions:**
- All paths are prefixed with `Simulated.Sim.` — this is the active Kepware channel/device namespace. Tags are added manually to `uns_mappings.yaml` to mirror the tag layout configured in KEPServerEX.
- Dots (`.`) are reserved by KEPServerEX as hierarchy separators and cannot appear inside a tag name. Tags that would contain a dot in the PLC symbol (e.g. `TICA131.08`, `LS405.1`) are rewritten with underscores (`TICA131_08`, `LS405_1`) at the Kepware layer.

### Feed Kitchen (fe)

| # | Kepware Path | UNS Topic | Type | Unit | Purpose |
|---|-------------|-----------|------|------|---------|
| 1 | `Simulated.Sim.Siemens_S7.FE_SAP2.MIXER1_READY` | `volare/volare01/fe/kmx01/tank01/ready/status/value` | BOOL | — | Mixer ready for batch |
| 2 | `Simulated.Sim.Siemens_S7.FE_SAP2.BATCH_COMPLETE` | `volare/volare01/fe/kmx01/tank01/batch_complete/status/value` | BOOL | — | Batch finished |
| 3 | `Simulated.Sim.Siemens_S7.FE_SAP2.GRAINS_ACTUAL` | `volare/volare01/fe/kmx01/tank01/grains_actual/pv/value` | REAL | kg | Actual grains weight (0-5000) |
| 4 | `Simulated.Sim.Siemens_S7.FE_SAP2.SUGARBEET_ACTUAL` | `volare/volare01/fe/kmx01/tank01/sugarbeet_actual/pv/value` | REAL | kg | Actual sugar beet weight (0-5000) |
| 5 | `Simulated.Sim.Siemens_S7.FE_SAP2.WATER_ACTUAL` | `volare/volare01/fe/kmx01/tank01/water_actual/pv/value` | REAL | kg | Actual water weight (0-5000) |

### Box Loading (bl)

| # | Kepware Path | UNS Topic | Type | Unit | Purpose |
|---|-------------|-----------|------|------|---------|
| 6 | `Simulated.Sim.Siemens_S7.BL_SAP1.BOX_FILLED` | `volare/volare01/bl/kpl01/boxloader/box_filled/status/value` | BOOL | — | One box filled (pulse, 48 per pallet) |

### Rearing / Palletizing (re)

| # | Kepware Path | UNS Topic | Type | Unit | Purpose |
|---|-------------|-----------|------|------|---------|
| 7 | `Simulated.Sim.Siemens_S7.RE_SAP1.RFID_STATION1` | `volare/volare01/re/kre01/station1/rfid_scan/pv/value` | STRING | — | RFID tag scanned at palletizing station |
| 8 | `Simulated.Sim.Siemens_S7.RE_SAP1.SCALE1_WEIGHT` | `volare/volare01/re/kre01/scale1/weight/pv/value` | REAL | kg | Scale reading at palletizing (0-1500) |

### Harvesting / Sieving (se)

| # | Kepware Path | UNS Topic | Type | Unit | Purpose |
|---|-------------|-----------|------|------|---------|
| 9 | `Simulated.Sim.Siemens_S7.SE_SAP1.HARVEST_READY` | `volare/volare01/se/khv01/line1/ready/status/value` | BOOL | — | Harvest line ready |
| 10 | `Simulated.Sim.Siemens_S7.SE_SAP1.HARVEST_COMPLETE` | `volare/volare01/se/khv01/line1/complete/status/value` | BOOL | — | Harvest complete |

### Post-Processing (pr)

| # | Kepware Path | UNS Topic | Type | Unit | Purpose |
|---|-------------|-----------|------|------|---------|
| 11 | `Simulated.Sim.Siemens_S7.PR_SAP1.DRYER_COMPLETE` | `volare/volare01/pr/kdr1/dryer1/complete/status/value` | BOOL | — | Dryer cycle complete |
| 12 | `Simulated.Sim.Siemens_S7.TEMA_SAP40.AI_TICA131_08_PV` | `volare/volare01/pr/kdr1/tica131-08/pv/value` | REAL | degC | **CCP** Dryer temperature (0-200) |
| 13 | `Simulated.Sim.Siemens_S7.TEMA_SAP40.AO_TICA131_08_SP` | `volare/volare01/pr/kdr1/tica131-08/sp/value` | REAL | degC | Dryer setpoint (0-200) |
| 14 | `Simulated.Sim.Siemens_S7.PR_SAP1.PRESS_COMPLETE` | `volare/volare01/pr/kop1/press1/complete/status/value` | BOOL | — | Press cycle complete |
| 15 | `Simulated.Sim.Siemens_S7.PR_SAP1.AI_PIT201_01_PV` | `volare/volare01/pr/kop1/pit201-01/pv/value` | REAL | bar | Press pressure (0-10) |
| 16 | `Simulated.Sim.Siemens_S7.PR_SAP1.DI_M01_RUN` | `volare/volare01/pr/kop1/m01/status/value` | BOOL | — | Press motor running |
| 17 | `Simulated.Sim.Siemens_S7.PR_SAP1.BAG_FILLED` | `volare/volare01/pr/kbg01/bagger1/bag_filled/status/value` | BOOL | — | Protein bag filled (pulse) |
| 18 | `Simulated.Sim.Siemens_S7.PR_SAP1.BAG_NAME` | `volare/volare01/pr/kbg01/bagger1/bag_name/pv/value` | STRING | — | Bag barcode/name |
| 19 | `Simulated.Sim.Siemens_S7.PR_SAP1.BAG_WEIGHT` | `volare/volare01/pr/kbg01/bagger1/weight/pv/value` | REAL | kg | Bag weight (0-1500) |

### Frass Treatment (fr)

| # | Kepware Path | UNS Topic | Type | Unit | Purpose |
|---|-------------|-----------|------|------|---------|
| 20 | `Simulated.Sim.Siemens_S7.FR_SAP1.FRASS_COMPLETE` | `volare/volare01/fr/kft01/frass1/complete/status/value` | BOOL | — | Frass treatment complete |

### Raw Materials / Silos (rs)

| # | Kepware Path | UNS Topic | Type | Unit | Purpose |
|---|-------------|-----------|------|------|---------|
| 21 | `Simulated.Sim.Siemens_S7.RS_SAP10.LT_KSI01_001` | `volare/volare01/rs/ksi01/lt001/pv/value` | REAL | % | Silo 1 level (0-100) |
| 22 | `Simulated.Sim.Siemens_S7.RS_SAP1.VFD_LS405_1_M01_RUN` | `volare/volare01/rs/ls405-1/m01/run/pv/value` | BOOL | — | Conveyor motor running |
| 23 | `Simulated.Sim.Siemens_S7.RS_SAP1.VFD_LS405_1_M01_SPEED` | `volare/volare01/rs/ls405-1/m01/speed/pv/value` | REAL | rpm | Conveyor motor speed |
| 24 | `Simulated.Sim.Siemens_S7.RS_SAP1.VFD_LS405_1_M01_FAULT` | `volare/volare01/rs/ls405-1/m01/fault/alarm/value` | BOOL | — | Conveyor motor fault |

---

## What The Middleware Does With Each Tag

### Type conversion

| PLC Data Type (YAML) | Accepted Input | Normalized To |
|----------------------|----------------|---------------|
| REAL | Float / int / string "25.3" | IEEE 754 double (`float`) |
| INT, DINT, WORD | Int / float / string "42" | Signed integer (`int`) |
| BOOL | Bool / int 0/1 / string "true" | Boolean (`bool`) |
| STRING | Any | UTF-8 string (`str`) |

If conversion fails (e.g., string "abc" for a REAL tag), the original value is retained and quality is set to **BAD**.

### Quality rules

The middleware assigns quality `GOOD` or `BAD` based on:

1. **Source quality** — if Kepware reports `"q": false`, quality = BAD
2. **Conversion failure** — if the value cannot be converted to the declared data type, quality = BAD
3. **NaN / Infinity** — if a float value is NaN or Inf, quality = BAD
4. **CCP range violation** — tag #12 (TICA131_08) is flagged `ccp: true` with valid range 0–200. Out of range = BAD

### Stability detection

For analog tags that drive workflow triggers, the middleware tracks a dead-band around the last reported value and flags the tag as "stable" when incoming values stay within that band. The tolerance is **configured per tag** in `uns_mappings.yaml` via the `stability_tolerance` field, because each instrument has a different noise floor.

Current YAML values (excerpt):

| Tag | `stability_tolerance` |
|-----|-----------------------|
| #3 `GRAINS_ACTUAL` | 0.8 kg |
| #8 `SCALE1_WEIGHT` (palletizing scale) | 0.9 kg |

Adjust these in `uns_mappings.yaml` if instrument calibration changes — do not hard-code a global tolerance.

### Staleness detection

Each tag has a per-tag `max_stale_s` field in `uns_mappings.yaml`. If no update arrives within that window, the middleware emits a `stale_topic` warning. Values vary by signal — a mixer-ready boolean (180 s) tolerates longer gaps than a dosing weight (60 s) — so there is **no global staleness env var**; edit the YAML per tag.

`STALENESS_CHECK_INTERVAL_S` (env) controls how often the check runs; the threshold itself is per-tag.

---

## Workflow Trigger Signals

These signals initiate Odoo manufacturing order (MO) workflows. Sequencing and timing are critical.

### Palletizing workflow (produces one rearing pallet)

```
1. RFID_STATION1 changes → "PLT-0042"     (action: locate MO, assign pallet serial)
2. SCALE1_WEIGHT stabilizes at 647 kg     (action: record net weight, dispatch to T-ONE)
   (stability band configured per tag in uns_mappings.yaml; currently ±0.9 kg for this scale)
```

**Sequence constraint:** the RFID event must be received BEFORE weight stabilization. The RFID handler records the produced lot ID, which the weight handler subsequently reads.

### Feed kitchen workflow

```
1. MIXER1_READY = true                     (action: fetch recipe from Odoo, read-only)
2. GRAINS_ACTUAL / SUGARBEET / WATER       (continuous update during batch mixing)
3. BATCH_COMPLETE = true                   (action: record actual quantities, close MO)
```

### Box loading workflow

```
1. BOX_FILLED = true (pulse, 48 per pallet) (action: increment qty_producing on MO)
```

### Harvest workflow

```
1. HARVEST_READY = true                    (action: start first work order)
2. HARVEST_COMPLETE = true                 (action: close all work orders, mark MO done)
```

### Post-processing workflow

```
1. DRYER_COMPLETE = true                   (action: close drying MO)
2. PRESS_COMPLETE = true                   (action: close press MO)
3. BAG_FILLED = true                       (action: assign lot ID and net weight to protein bag)
4. FRASS_COMPLETE = true                   (action: close frass treatment MO)
```

---

## Testing

### Health check

```bash
curl http://localhost:8080/api/health
```

The health endpoint infers Kepware REST Client agent health from observed push traffic. Example response after pushes are flowing:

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

| Field | Meaning |
|---|---|
| `status` | `"healthy"` if Kepware pushed within `push_timeout_s`, else `"degraded"` |
| `kepware_pushing` | Boolean — same inference as `status` |
| `seconds_since_last_push` | Time since the most recent successful push batch (`null` if none yet) |
| `push_timeout_s` | Threshold that determines healthy vs degraded (set by `KEPWARE_PUSH_TIMEOUT_S`, default 30s) |
| `total_pushes` | Count of accepted push batches since middleware start |
| `total_tag_updates` | Count of individual tag values processed |
| `total_parse_errors` | Count of tag values that failed validation |

**Interpreting `"degraded"`:** the middleware hasn't received a push within the timeout. Likely causes: REST Client agent disabled or crashed in Kepware, network path broken, or auth/port misconfigured on the Kepware agent side.

**Before any push arrives** (fresh boot): `status: "degraded"`, `kepware_pushing: false`, `seconds_since_last_push: null`. This is expected — it flips to `"healthy"` as soon as the first push lands.

### Send a test tag update

```bash
curl -X POST http://localhost:8080/api/iot/data \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer YOUR_KEY" \
  -d '{
    "values": [{
      "id": "Simulated.Sim.Siemens_S7.RE_SAP1.SCALE1_WEIGHT",
      "v": 647.3,
      "q": true,
      "t": 1713100800000
    }]
  }'
# → {"status":"ok","processed":1,"errors":0}
```

### Verify it arrived

```bash
curl http://localhost:8080/api/topics
# Should show the topic with its current value
```

### Send an unmapped tag (expect it to be dropped)

```bash
curl -X POST http://localhost:8080/api/iot/data \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer YOUR_KEY" \
  -d '{
    "values": [{
      "id": "Some.Unknown.Tag",
      "v": 123,
      "q": true,
      "t": 1713100800000
    }]
  }'
# → {"status":"ok","processed":1,"errors":0}
# BUT: check logs for "unmapped_tag" warning — tag was received but dropped
```

### Check logs directly

For live troubleshooting, tail the middleware's `structlog` output on the host (stdout or configured log file). A browser-friendly SSE event stream is **not** exposed by v0.1 — continuously streaming every tag update over HTTP adds measurable CPU and socket-buffer load for no operational gain, since the same events are already in the structured log.

---

## Environment Variables (for the middleware)

Set these before starting the middleware:

```bash
# Required
IOT_GATEWAY_API_KEY=your-secret-key         # Bearer token for /api/iot/data authentication

# Optional (defaults shown)
MIDDLEWARE_HTTP_HOST=127.0.0.1              # Bind address (use 0.0.0.0 for network access)
MIDDLEWARE_HTTP_PORT=8080                   # HTTP port
STALENESS_CHECK_INTERVAL_S=60               # How often the staleness sweep runs (seconds).
                                            # Per-tag thresholds live in uns_mappings.yaml (max_stale_s).
```

Poll-mode env vars (`INGESTION_MODE`, `KEPWARE_HOST`, `KEPWARE_PORT`, `KEPWARE_USER`, `KEPWARE_PASSWORD`, `KEPWARE_POLL_INTERVAL_MS`, `KEPWARE_CA_BUNDLE`) are **not** consumed in v0.1 — see §Option B below.

---

## Adding New Tags

To add a new PLC signal:

1. Edit `config/uns_mappings.yaml`
2. Add an entry:

```yaml
- kepware_path: "Simulated.Sim.Siemens_S7.NEW_SAP.NEW_TAG"
  uns_topic: "volare/volare01/<area>/<equipment>/<device>/pv/value"
  data_type: "REAL"        # REAL, INT, BOOL, or STRING
  unit: "degC"             # optional
  codex_tag: "=XX-TAG"     # optional, for documentation
  plc_tag: "NEW_TAG"       # optional, original PLC name
  area: "pr"               # process area code
  equipment: "kdr1"        # equipment ID
  device: "new-tag"        # device/point ID
  ccp: false               # true only for food safety critical points
  valid_min: 0.0           # optional range validation
  valid_max: 200.0         # optional range validation
```

3. Restart the middleware
4. Configure Kepware IoT Gateway agent to include the new tag path

**Topic naming convention (ISA-95):**
```
volare/volare01/<area>/<equipment>/<device>/<signal_type>/value

Areas: fe (feed), bl (box loading), re (rearing), se (sieving/harvest),
       pr (post-processing), fr (frass), rs (raw materials/silos)
```

---

## Troubleshooting

| Symptom | Check |
|---------|-------|
| Tag not showing in `/api/topics` | Verify `id` in payload matches `kepware_path` in YAML exactly (case-sensitive) |
| `{"status":"ok","processed":0}` | Empty `values` array in payload |
| `401 Unauthorized` | Missing or invalid `Authorization: Bearer <token>` header |
| `422 Validation Error` | Timestamp `t` must be > 0; `id` limited to 256 chars |
| "unmapped_tag" in logs | Tag path not present in `config/uns_mappings.yaml` — add the mapping or correct the path |
| "coerce_failed" in logs | Value cannot be converted to the declared data type (e.g., string supplied for a REAL tag) |
| "stale_topic" in logs | PLC / Kepware has not published updates for this tag within its configured `max_stale_s` window (per-tag, set in `uns_mappings.yaml`) |
| Quality = BAD | Check: source quality false? Type conversion failed? CCP out of range? NaN / Inf? |
