# HC (Combined Harvest) depalletize — "Batch Divider" idea

**Status: RESOLVED & IMPLEMENTED 2026-07-21.** This note is kept for history.
The direction that shipped differs from the speculation below — see the
resolution banner. Captured 2026-07-20.

---

## RESOLUTION (2026-07-21)

User answers settled the open questions; the implemented design is in
`.claude/plans/ok-here-the-tag-zazzy-rain.md` and CLAUDE.md (Depalletize HC).

- **Odoo stays ONE "Combined harvest" MO with 5 workorders** — NOT the
  separate-MO DAG speculated below. The existing `DepalletizingHCSequence`
  primitives are reused; a new one-shot `run_depalletize_HC_sequence` closes
  the MO.
- **Batch Divider = `qbBatchDone`** (open question #3 answered — it's a real
  PLC tag in the `rearingHCDepalletize` block, confirmed from the Kepware
  screenshot). One rising edge per rearing pallet consumed.
- **Close is REAL-TIME on the `ibDepalletizeActivateWS` FALLING edge**, not a
  deferred/downstream assign step. "Log everything, close on the WS session
  bracket." Rising edge pins the MO + T-ONE pull-in; falling edge reads the
  session's RFIDs (one per `qbBatchDone`) out of `depalletize_hc` and binds
  ALL of them to the MO's raw move, then runs WO1–5 + by-products + mark_done.
- **Two audit tables**: `depalletize_hc` (depal side) + `depalletize_hc_batch`
  (thermal/batch side). No `mo_id` in the log; RFID is the correlation key,
  read back at close. No separate summary table.
- **Prerequisite done**: `uns_mappings.yaml` corrected to the real
  `rearingHCDepalletize` block (13 tags).
- **Still open (Odoo model, not middleware)**: does the single MO's raw move
  accept N rearing-pallet lots, and do by-product-lot counts / `qty_producing`
  scale with N? Flagged in the plan; the logging path is safe regardless.

Everything below is the original (superseded) speculation.

---

This note records a proposed rework of the Harvest Combined (HC) depalletize
flow. It is deliberately an *ideas* doc, not a spec — the premises shifted a
lot during discussion, so treat everything below as "leading candidate," not
a decision.

---

## Why the current HC code needs reworking

1. **It doesn't fire in production.** `uns_mappings.yaml` maps a PLC block
   `dbWeightStationDataSim.depalletizeHC` with invented tags (`bHcActive`,
   `ibStartPress`, `ibTempMeasured`, `ibWo3Done`, `ibBulkbagPresent`,
   `ibWo4Done`, `ibWo5Done`). The **real** Kepware block (confirmed from the
   Server 7 config) is `dbWeightStationDataSim.rearingHCDepalletize` with a
   different tag set (below). So every real HC tag currently hits
   `unmapped_tag` and is dropped — the workflow never runs.
2. **The model doesn't match the plant.** The current code is a 7-stage,
   in-memory state machine that forces a sequential order and holds one MO
   from trigger → `mark_done`. The real process is *parallel*, and (see graph)
   is a set of *separate* MOs, not one MO with 5 workorders.

## Real PLC tags (`rearingHCDepalletize` block)

| Tag | Type | Note |
|---|---|---|
| `ibDepalletizeActivateWS` | BOOL | WS on/off level — **the session bracket** |
| `iDepalletizeCount` | Short | count |
| `lrDepalletizeWeight` | Double | weight (kg) |
| `lrThermalDrying` | Double | thermal-drying QC value (temp) |
| `qbDepalletizeTrigger` | BOOL | start / disassemble pulse |
| `qbThermalDryingDone` | BOOL | drying done |
| `qbPressExtractingDone` | BOOL | press & extract done |
| `qbFilterDone` | BOOL | filter done |
| `qbFrassTreatmentDone` | BOOL | frass done |
| `qbDepalletizeDone` | BOOL | overall depal done |
| `qbNextTransfer` | BOOL | transfer pulse |
| `sDepalletizeRFID` | String | RFID |

## The MO graph (Odoo side — separate MOs, a DAG)

```
HC Depal Order (×N, flexible)  ──┬──►  HC Dry Order  ──►  HC Press  ──►  HC Filter
                                 └──►  HC Frass
```

- `HC Depal Order` — one per rearing pallet, **flexible count N**.
- The depal orders feed **both** `HC Dry Order` and `HC Frass` (they consume
  the *combined* depal output — the "Combined" in Combined Harvest).
- `HC Dry Order → HC Press → HC Filter` is a linear chain; `HC Frass` is a
  terminal branch.
- Each rectangle is a **separate MO**. The middleware should be able to close
  every MO **independently** (no batch/state binding them together; one
  failure must not block the others).

> Caveat: this MO structure "should be remade from the Odoo side" — it is not
> confirmed yet. The whole idea below assumes it.

---

## The idea: middleware = logger + a **Batch Divider**

Instead of a stateful workflow that drives Odoo in real time (which locks the
WS and needs fragile pulse→MO correlation), make the middleware mostly a
**logger**, and introduce one delimiter concept:

**Batch Divider** — a signal/event that marks *the end of one batch* in the
log and stamps it with that batch's **RFID + weight** pair. It divides the
continuous log stream into cleanly separated, identifiable batches. (This is
the role we had been wrongly calling `mark_done` — renamed here to avoid
confusion with Odoo's `button_mark_done` action, which is a *different*,
downstream thing.)

### Three signal roles

1. **Session bracket** — `ibDepalletizeActivateWS` on/off level. Rising =
   session start, falling = session end. Groups which logged rows belong to
   one pallet's activity.
2. **Stage pulses** — `qbDepalletizeTrigger`, `qb*Done`, weight, RFID, etc.
   Just **logged** as they happen. No Odoo call, no in-memory state, WS never
   blocked.
3. **Batch Divider** — a separate signal that closes off a batch and records
   the paired `{rfid, weight}` for it. It is a **log marker**, not a
   real-time Odoo close.

### Assign-to-Odoo is a separate downstream step

A distinct reconciliation step (end-of-day cron, an operator "commit" button,
or a script) walks the batch-divided log and does the actual Odoo work
(resolve MO by RFID, assign, `button_mark_done`). It can dry-run / preview
before committing. This keeps the record→commit boundary as one clear,
auditable, retryable event.

### Tables

| Table | Status | Contents |
|---|---|---|
| `stabilized_values` | exists | settled weight per pulse (raw, unpaired) |
| `depalletize_hc_changes` | NEW | continuous session audit (raw tag events, bracketed by the on/off level) |
| `depalletize_hc` (summary) | NEW | **one paired row per Batch Divider**: `{rfid, weight, stable, divided_at}`. **No `mo_id` at log time** — the log path never calls Odoo. |

**The log needs NO MO id.** The **RFID is the correlation key**; the MO id is
resolved *downstream* at the assign step (RFID → MO in Odoo), never written
during logging. This is what keeps the logging path 100% Odoo-free.

- Depal order: clean, 1 RFID → 1 depal MO.
- Consolidation MO (Dry/Press/Filter/Frass): consumes *many* pallets, so the
  **batch** (the set of RFIDs the divider grouped) maps to it — the reason the
  Batch Divider matters.
- **Condition:** RFID must reliably resolve to the right MO at assign time —
  an Odoo-structure dependency (the "does Odoo own material flow" question).
- **Optional:** the assign step MAY stamp the resolved `mo_id` back into the
  summary row *after* resolving, so the committed record is MO-linked without
  the live log ever touching Odoo.
- **Caveat:** deferred resolution means a missing/duplicate RFID isn't caught
  until assign time — needs RFID hygiene + a dry-run/preview before commit.

DDL goes in `table_initiate/` and must run on the primary **and** both HA
standbys (per the HA-provisioning rule).

---

## Open questions (must answer before building)

1. **Odoo MO structure** *(for the Odoo dev)* — is it truly separate MOs in
   the DAG above, and **does Odoo own the material flow between MOs** so the
   middleware only has to close each one? (Option A = simple per-MO closer;
   Option B = middleware wires lots across MOs = much more logic. Likely A.)
2. **Real tag semantics** *(from PLC / operator)* — confirm what each
   `rearingHCDepalletize` tag means operationally.
3. **Which signal is the Batch Divider** — `qbDepalletizeDone`? the on/off
   falling edge? a dedicated end-of-day trigger? Depends on whether *one batch
   = one session* or *one batch = a day of sessions*.
4. **WS3 dedicated?** — if WS3 is always used for HC depal (not shared), the
   original stateful design's WS-lock problem largely disappears, and stateful
   vs. this logger approach is reopened. (User leaned toward WS3 being
   dedicated late in the discussion.)

## Prerequisite regardless of approach

Fix `uns_mappings.yaml` to the real `rearingHCDepalletize` block + tags —
nothing HC works until that's corrected.
