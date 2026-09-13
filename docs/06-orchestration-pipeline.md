# 06 — Orchestrating the Medallion: Pipelines + Schedule (CORE)

## Objective

Tie the medallion layers together into **scheduled Data Factory pipelines** so the platform runs itself: Bronze incremental load → Silver incremental (CDF) → data-quality gate, every night, with failure alerting. You'll build **two** pipelines that reflect a real CDC lifecycle:

- **`pl_medallion_bootstrap`** — the one-time / on-demand **full rebuild** (baseline overwrite + arm CDF).
- **`pl_medallion_recurring`** — the **scheduled incremental** chain that runs every day thereafter.

This closes the loop on the JD's *"build and orchestrate scalable data pipelines using Fabric Data Factory"* — not just moving data, but operating it reliably and idempotently.

## JD requirements satisfied

- *Build and **orchestrate** scalable data pipelines using Fabric Data Factory* → the two orchestrators chaining Copy + Notebook activities.
- *Monitor platform performance, troubleshoot issues, and optimize workflows ensuring reliability* → per-step Teams alerting + Fail re-raise (no silent-green), a DQ gate that hard-stops on bad data.
- *Enable modern data patterns* → the full CDC lifecycle: snapshot-once baseline, then change-capture (watermark on Bronze, CDF on Silver) forever.

## Prerequisites

- Guide 03 complete — `pl_migrate_onprem` exists and loads Bronze incrementally.
- Guide 04 complete — the three Silver notebooks exist and their **default lakehouse is bound to `lh_metals`**:
  - `nb_bronze_to_silver` (baseline, overwrite)
  - `nb_silver_incremental_cdf` (incremental CDF, now with a `run_mode` parameter)
  - `nb_silver_quality` (DQ gate)
- Blueprint files (build in the UI using these as the spec; artifact/connection IDs are tenant-specific):
  - [`fabric/pipelines/pl_medallion_bootstrap.json`](../fabric/pipelines/pl_medallion_bootstrap.json)
  - [`fabric/pipelines/pl_medallion_recurring.json`](../fabric/pipelines/pl_medallion_recurring.json)

## Why two pipelines (the core idea)

CDF only captures changes made **after** it's enabled — it can't reach back and load the 10M rows already sitting in Bronze. So every CDC platform needs two modes:

| Pipeline | Trigger | Silver notebook | Write mode |
|---|---|---|---|
| **Bootstrap** | Manual / on-demand | `nb_bronze_to_silver` → then `nb_silver_incremental_cdf` (`run_mode=seed`) | `overwrite` → then arm CDF |
| **Recurring** | Scheduled (e.g. nightly) | `nb_silver_incremental_cdf` (`run_mode=incremental`) | `MERGE` (upsert) |

You run **bootstrap once** to snapshot Silver and stamp the CDF watermarks at "now"; from then on the **recurring** pipeline carries every change. You only re-run bootstrap when you deliberately want a clean rebuild.

> ⚠️ **Order matters in bootstrap.** Baseline **then** seed. The baseline loads Bronze up to its current version; seeding immediately after stamps that same version into `silver.cdf_control`, so the first incremental run starts from "now" and doesn't re-process what the baseline already loaded. (Re-processing wouldn't corrupt anything — the MERGE is idempotent — but it's wasted work.)

## How idempotency is guaranteed at every layer

The whole platform is safe to retry — a failed run can be re-run from the start with no duplicates and no drift:

| Layer | Mechanism | Why it's idempotent |
|---|---|---|
| **Bronze** | Watermark + **delete-range-before-append** | A retry deletes the `(old, new]` key range before re-appending it. |
| **Silver baseline** | `mode("overwrite")` | N runs land on the same state as 1 run — a full rebuild. |
| **Silver recurring** | `DeltaTable.merge` on the business key | Re-merging the same rows updates in place, never inserts duplicates. |
| **CDF seed** | `MERGE` into `cdf_control` + `ALTER TABLE … SET TBLPROPERTIES` | Re-running just re-asserts CDF and re-stamps the version. |

**The baseline notebook is idempotent by construction** — `overwrite` *is* the idempotency. You don't add anything; you rely on full-replace + deterministic dedupe (`Window.row_number()==1`, `dropDuplicates`) producing the same output for the same Bronze snapshot.

## Steps

### 1. Parameterize the CDF notebook (one edit, already in the artifact)

`nb_silver_incremental_cdf` now has a **parameters cell** defining `run_mode = "incremental"`. In Fabric, select that cell → **… menu → Toggle parameter cell** (it gets a small *Parameters* tag). This is what lets a pipeline override it. Cell 5 branches:

- `run_mode = "incremental"` → merge new Bronze commits into Silver (the recurring path).
- `run_mode = "seed"` → run `one_time_setup()`: enable CDF on the Bronze facts + record their current versions (the bootstrap path).

Re-run the notebook interactively once to confirm the parameter cell is recognized (it should still default to `incremental`).

### 2. Build `pl_medallion_bootstrap`

`Metals-Dev` → **New item → Data pipeline** → name **`pl_medallion_bootstrap`**. Add three **Notebook** activities chained **on success**, each with a Teams + Fail failure handler (same pattern as guide 03):

1. **`Silver_Baseline`** — Notebook activity → `nb_bronze_to_silver`. No parameters.
2. **`Seed_CDF_Watermarks`** — Notebook activity → `nb_silver_incremental_cdf`, **Base parameters:** `run_mode` = `seed`. Depends on `Silver_Baseline` **Succeeded**.
3. **`Silver_Quality`** — Notebook activity → `nb_silver_quality`. Depends on `Seed_CDF_Watermarks` **Succeeded**.

For each of the three, drag its **red (Failed) output** to a **Teams "Post message"** activity (`Notify_Failure_<Step>`), then that Teams activity's **green** output to a **Fail** activity (`Raise_Failure_<Step>`). The Fail re-raises so a handled failure still marks the pipeline Failed. See the blueprint for exact names, subjects, and the `@{activity('…').output.error.message}` bindings.

> Leave `pl_medallion_bootstrap` **unscheduled** — it's a manual "rebuild" button.

### 3. Run bootstrap once

Ensure Bronze is populated first (run `pl_migrate_onprem`, or the recurring pipeline's migration step). Then **Run** `pl_medallion_bootstrap`. On success: Silver holds 15 clean tables, `silver.cdf_control` has a version row per fact, and `silver.dq_results` shows all critical checks passed.

### 4. Build `pl_medallion_recurring`

New Data pipeline → **`pl_medallion_recurring`**. Three activities, chained on success, each with a Teams + Fail handler:

1. **`Invoke_Migration`** — **Invoke pipeline** activity → `pl_migrate_onprem`, **Wait on completion = true**. This loads Bronze incrementally by reusing guide 03.
   - ⚠️ The Invoke Pipeline activity has its **own OAuth connection** — the source of the `DMTS_OAuthTokenRefreshFailedError` in guide 03. For unattended scheduled runs, set this pipeline's identity to a **Workspace Identity / service principal** rather than your personal token, which expires.
2. **`Silver_Incremental`** — Notebook → `nb_silver_incremental_cdf`, **Base parameters:** `run_mode` = `incremental`. Depends on `Invoke_Migration` **Succeeded**.
3. **`Silver_Quality`** — Notebook → `nb_silver_quality`. Depends on `Silver_Incremental` **Succeeded**.

### 5. Schedule the recurring pipeline

On `pl_medallion_recurring` → **Schedule** → e.g. daily at 02:00. That's the only scheduled pipeline; bootstrap stays manual.

> **Concurrency guard:** in the schedule/settings, keep a single concurrent run (don't let tomorrow's run start if today's is still going) so two runs can't touch the watermark tables at once.

## A note on failure fan-out (why one handler per step)

Data Factory **ANDs** all of an activity's `dependsOn` conditions. So a *single* "notify on any failure" activity depending on `[A:Failed, B:Failed, C:Failed]` would only fire if **all three** failed — wrong. To alert on *any* step failing, each activity gets its **own** `Notify_Failure_<Step>` → `Raise_Failure_<Step>` pair, named per step (you also can't reuse an activity name within a pipeline). That's the same convention guide 03 uses for its branches.

## Verification checkpoint

Run `pl_medallion_recurring` manually once (outside the schedule):

```sql
-- lakehouse SQL endpoint / warehouse
SELECT * FROM silver.cdf_control;                          -- one row per fact, versions advancing
SELECT * FROM silver.dq_results ORDER BY run_ts DESC;      -- latest run, critical checks passed=true
SELECT COUNT(*) FROM silver.fact_trade;                    -- grows only by genuinely new trades
```

You're done when: bootstrap rebuilds Silver + arms CDF; the recurring pipeline runs Bronze→Silver→DQ green on a schedule; a forced failure (e.g. a bad DQ check) posts a Teams alert **and** marks the pipeline Failed.

## Troubleshooting

- **`run_mode` not overridable from the pipeline** → the parameters cell isn't toggled. Select it → **… → Toggle parameter cell**; the variable must be defined in *that* cell.
- **Invoke_Migration fails with `DMTS_OAuthTokenRefreshFailedError` / `AADSTS…`** → the Invoke Pipeline connection's token is stale (see guide 03). Recreate the connection, or move to a Workspace Identity / SPN for the scheduled run.
- **Pipeline reports Succeeded even though a step failed** → the failed step's failure path leads to a Teams activity that succeeded, so the failure looks "handled." Add the **Fail** activity after Teams to re-raise (already in the blueprint).
- **Second incremental run re-processes everything** → you re-ran the baseline without re-seeding. Re-run `pl_medallion_bootstrap` (baseline → seed) so `cdf_control` is stamped to the current version; then resume the schedule.
- **Notebook cold-start dominates runtime** → expected on the first activity; consider a **high-concurrency** notebook session or keeping the Starter Pool warm if runs are frequent.

## Interview talking points

- **"How do you orchestrate a medallion end-to-end?"** Two pipelines for the two CDC modes: a manual **bootstrap** (overwrite baseline → arm CDF → DQ) and a scheduled **recurring** chain (Bronze incremental → Silver CDF merge → DQ gate). Baseline-then-seed ordering is deliberate so incremental starts from "now."
- **"How is the whole thing idempotent?"** Every layer: Bronze uses delete-range-before-append, the Silver baseline uses overwrite, the Silver recurring uses MERGE-on-key, and the CDF seed re-stamps a control table. Any run can be safely retried from the start.
- **"How do you avoid silent failures?"** Each step has a Teams alert *and* a Fail activity that re-raises — because a handled failure path would otherwise mark the pipeline green. The DQ notebook raises on critical checks, so bad data hard-stops the pipeline instead of flowing to Gold.
- **"Why one failure handler per step, not one for the pipeline?"** ADF ANDs dependency conditions, so a shared handler would need *all* steps to fail. Per-step handlers give true OR-of-failures alerting.
- **"How do you schedule and protect against overlap?"** A single daily trigger on the recurring pipeline with concurrency capped at one, so two runs never contend for the watermark/control tables.
- **"When would you ever run the overwrite baseline again?"** A deliberate full rebuild — schema redesign, a backfill correction, or recovering from corruption — always paired with a re-seed so CDF re-arms cleanly.
