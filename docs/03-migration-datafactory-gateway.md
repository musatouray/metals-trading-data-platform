# 03 — Migration: Data Factory + On-Prem Gateway → Bronze (CORE)

## Objective

Migrate the legacy `MetalsDW` tables from your **local SQL Server** into the Fabric lakehouse **`lh_metals` (bronze schema)** using a **Fabric Data Factory pipeline** that connects through your **on-premises data gateway**. You'll implement the core migration pattern: **dimensions full-reload, facts incremental by watermark, and the large `FactTrade` copied with parallel partitioned reads.**

This is the heart of the JD: *"migrate from our SQL-based data warehouse to a Microsoft Fabric Lakehouse … build and orchestrate scalable data pipelines using Fabric Data Factory."*

## JD requirements satisfied

- *Build and orchestrate scalable data pipelines using Fabric Data Factory* → this pipeline.
- *Proven track record building scalable data pipelines and cloud-based data solutions* → incremental + partitioned copy at 10M+ rows through a gateway.
- *Enable modern data patterns including near real-time streaming, schema evolution, efficient serialization* → lands as Delta/Parquet in bronze.

## Prerequisites

- Guide 01 complete (`MetalsDW` loaded on local SQL Server).
- Guide 02 complete (`Metals-Dev` workspace, `lh_metals`, `wh_metals`).
- Your **on-premises data gateway** installed, running, and registered to your tenant.
- Blueprint files (references showing exact activities, queries, and settings to replicate; connection/artifact IDs are tenant-specific, so build in the UI using these as the spec):
  - [`fabric/pipelines/pl_migrate_onprem.json`](../fabric/pipelines/pl_migrate_onprem.json) — the **parent** orchestrator.
  - [`fabric/pipelines/pl_child_incremental_fact.json`](../fabric/pipelines/pl_child_incremental_fact.json) — a **reusable child** that incrementally loads one fact table (watermark lookup → delta Append → watermark update), called once per fact by the parent.

## Steps

### 1. Create the on-prem SQL Server connection (through the gateway)

In the Fabric portal → **Settings ⚙ → Manage connections and gateways → Connections → New**:

- **Connection type:** On-premises data gateway → select your gateway cluster.
- **Data source type:** SQL Server.
- **Server:** your local instance (e.g. `localhost` or `MACHINE\SQLEXPRESS`), **Database:** `MetalsDW`.
- **Authentication:** Windows or Basic (a SQL login with read on `MetalsDW`).
- Save, and note the **connection name/ID** — this is `<ONPREM_SQL_GATEWAY_CONNECTION_ID>` in the blueprint.

> On-prem SQL connections are created in the portal, not via the CLI: the gateway encrypts the credential with its own public key during setup, which the interactive flow handles for you.

### 2. Create the pipeline

You'll build **two** pipelines: the reusable child **`pl_child_incremental_fact`** (build this first — steps in **f** below), then the **`pl_migrate_onprem`** parent that orchestrates everything. Create the parent via `Metals-Dev` → **New item → Data pipeline** → name it **`pl_migrate_onprem`**, and build its activities to match the blueprint:

**a. `Init_Watermark_Control` (Script activity → `wh_metals`)** — creates the control table that remembers how far each fact has been loaded:

```sql
IF SCHEMA_ID('ctl') IS NULL EXEC('CREATE SCHEMA ctl');
IF OBJECT_ID('ctl.LoadWatermark') IS NULL
CREATE TABLE ctl.LoadWatermark (
    TableName      VARCHAR(128) NOT NULL,
    WatermarkValue BIGINT       NOT NULL,
    LoadedAtUtc    DATETIME2     NOT NULL
);
```

**b. `ForEach_Dimension_FullLoad`** — iterate the 9 dimension tables (parameter `DimensionTables`), each a **Copy** activity:
- Source: SQL Server, query `SELECT * FROM dw.@{item()}`, via the gateway connection.
- Sink: Lakehouse table `bronze.@{item()}`, **table action = Overwrite** (dimensions are small; full reload is simplest and always correct).
- **Bronze metadata columns (best practice):** every Copy adds ingestion-tracking columns via the source's *Additional columns* setting — `_ingested_at_utc` (`@utcnow()`), `_source_system` (`OnPrem-MetalsDW`), `_source_table`, and `_pipeline_run_id` (`@pipeline().RunId`). These give Bronze an audit trail (when/where/which run each row came from) without touching source data — a requirement of the medallion pattern, and the basis for reprocessing and lineage.

**c. `Lookup_FactTrade_Watermarks`** then **`Lookup_Source_MaxTradeKey`** — read the last-loaded `TradeKey` from `ctl.LoadWatermark` **(in `wh_metals`, via the Warehouse connection — not the gateway; the control table lives in Fabric, not on SQL Server)**, and the current `MAX(TradeKey)` from source **(via the gateway)**, to bound the incremental window.

**d. `Copy_FactTrade_Incremental`** — the important one:
- Source query: `SELECT * FROM dw.FactTrade WHERE TradeKey > <old> AND TradeKey <= <new>`.
- **Partition option: Dynamic range** on `TradeKey`, with lower/upper bounds from the lookups, and **Degree of copy parallelism = 8**. This splits the large read into parallel range queries so the gateway isn't a single-threaded bottleneck.
- Sink: `bronze.FactTrade`, **table action = Append**.

**e. `Update_FactTrade_Watermark` (Script → `wh_metals`)** — advance the watermark to the new max:

```sql
DELETE FROM ctl.LoadWatermark WHERE TableName='FactTrade';
INSERT INTO ctl.LoadWatermark (TableName, WatermarkValue, LoadedAtUtc)
VALUES ('FactTrade', <NewWatermark>, SYSUTCDATETIME());
```

**f. `ForEach_OtherFacts_Incremental`** — the remaining facts (`FactShipment`, `FactInventory`, `FactMarketPrice`, `FactFxRate`, `FactPnL`), loaded with a **metadata-driven** pattern:
- The ForEach iterates the `IncrementalFacts` parameter (each entry = `{table, watermarkColumn}`) and, for each, runs an **Execute Pipeline** activity that calls the reusable child **`pl_child_incremental_fact`**, passing `TableName` and `WatermarkColumn`.
- The child does the real incremental work per table: `GetOldWatermark` (from `ctl.LoadWatermark` in `wh_metals`) → `GetNewWatermark` (`MAX(key)` from source via gateway) → `Copy_Incremental_Append` (`WHERE key > old AND key <= new`, **sink action = Append**) → `UpdateWatermark`.
- **Build the child pipeline first** (`pl_child_incremental_fact`, two parameters `TableName`/`WatermarkColumn`, four chained activities per the blueprint), then reference it from the parent's Execute Pipeline activity.

> **Why a child pipeline and not inline?** Two production reasons. (1) **Reuse + correctness** — one tested incremental loader drives every fact, instead of copy-pasted logic that drifts. (2) **Decoupling** — this loop depends only on `Init_Watermark_Control`, *not* on `FactTrade`, so the 10M-row `FactTrade` timing out no longer blocks the five independent facts. `FactTrade` keeps its own branch only because it's the one table large enough to benefit from DynamicRange partitioning.
>
> **Append, not Overwrite:** because the child's source is watermark-*filtered* (only new rows), the sink must **Append**. Overwriting with a filtered extract would replace the whole Bronze table with just the delta — that *would* be data loss. (Dimensions use Overwrite because their extract is the *full* table.)

### 3. First run (full migration)

With the watermark at 0, the first run copies **all** `FactTrade` rows (the initial migration). Run the pipeline (**Run**), and watch the monitoring view: the `Copy_FactTrade_Incremental` activity should show multiple parallel partitions and rows-copied ≈ your source count.

### 4. Incremental run (validate the pattern)

Add a few rows to the source and re-run:

```sql
-- on SQL Server, MetalsDW
INSERT INTO dw.FactTrade SELECT TOP 5 (SELECT MAX(TradeKey) FROM dw.FactTrade)+ROW_NUMBER() OVER(ORDER BY (SELECT 1)),
  TradeDateKey, MetalKey, CounterpartyKey, TraderKey, ContractKey, IncotermKey, LoadPortKey,
  DischargePortKey, CurrencyKey, BuySell, QuantityMT, PriceUSDPerMT, LMEPriceUSDPerMT,
  PremiumUSDPerMT, TradeValueUSD, Status
FROM dw.FactTrade;
```

Re-run the pipeline — only the 5 new rows should copy (watch rows-copied = 5), proving the watermark works.

## Verification checkpoint

- In `lh_metals`, the **bronze** schema now contains all 9 dimensions + 6 facts as Delta tables.
- `bronze.FactTrade` row count matches the source `dw.FactTrade` count.
- `ctl.LoadWatermark` in `wh_metals` has a `FactTrade` row equal to the source max `TradeKey`.
- The incremental re-run copied only the new rows.

Quick check via CLI:

```powershell
fab ls "Metals-Dev.Workspace/lh_metals.Lakehouse/Tables/bronze"
```

## Troubleshooting

- **Gateway offline / source unreachable** → confirm the gateway service is running and the connection test passes in *Manage connections and gateways*.
- **`DynamicRange` errors** → the partition column must be numeric/date and non-null; `TradeKey` (BIGINT surrogate) is ideal. Reduce parallelism if the local box is CPU-bound.
- **Slow copy** → raise parallel copies gradually; the bottleneck is usually the gateway host's CPU/network, not Fabric. Copy into bronze as-is (no transforms) — cleansing happens in Silver (guide 04).
- **Type mismatches on sink** → let the Lakehouse sink auto-create the Delta table on first load; verify with `fab table schema`.

## Production best-practices applied (per Fabric medallion guidance)

- **Genuinely incremental facts (Append + watermark)** — every fact loads only rows newer than its stored watermark and **appends**; no full re-scan, no accidental overwrite of history.
- **Metadata-driven child pipeline** — one reusable `pl_child_incremental_fact` loads all incremental facts from a parameter list, so the logic is written and tested once (DRY), not copy-pasted per table.
- **Independent fact loads decoupled** — the other-facts loop depends only on `Init_Watermark_Control`, so a `FactTrade` failure can't block the five smaller facts.
- **Watermark state in `wh_metals`** — the control table lives in Fabric (queried over the Warehouse connection), not on the legacy source; the migration never writes to SQL Server.
- **Bronze carries ingestion metadata** (`_ingested_at_utc`, `_source_system`, `_source_table`, `_pipeline_run_id`) — audit trail + reprocessing lineage.
- **Raw land, no transforms** — cleansing/conformance is deferred to Silver (guide 04), so a source change never breaks the migration.
- **Watermark advanced only after a successful copy** — the load is idempotent; a failed run doesn't move the watermark, so a re-run resumes correctly.
- **No hardcoded IDs** — connection/workspace/lakehouse IDs are placeholders resolved per environment.
- *Optional hardening:* partition `bronze.FactTrade` by an ingestion-date column for faster incremental reprocessing; add a Teams/email failure alert on the pipeline (see guide 11).

## Interview talking points

- **"How did you migrate a large fact through a gateway without it taking forever?"** Dynamic-range partitioning on the `TradeKey` surrogate splits the read into N parallel range queries; with `parallelCopies=8` the gateway saturates its link instead of streaming single-threaded. Dimensions full-reload; facts are watermark-incremental so re-runs move only deltas.
- **"Where do you keep the watermark?"** A `ctl.LoadWatermark` table in the Warehouse — durable, queryable, transactional, and updated only after a successful copy so a failed run doesn't advance it (idempotent restart).
- **"Why land raw into bronze with no transforms?"** Separation of concerns: bronze is a faithful, replayable copy of source; all cleansing/conformance is centralized in Silver. A source change never breaks the migration step.
- **"Full vs incremental?"** Small dims: full reload (simpler, always consistent). Large facts: incremental by monotonic key to keep re-run cost proportional to change, not table size.
- **"How is the incremental framework structured?"** Metadata-driven: a parameter list of `{table, watermarkColumn}` drives a `ForEach` that calls one reusable child pipeline per fact. Adding a new fact is a one-line parameter change, not a new pipeline. The child does lookup-old → lookup-new → filtered **Append** → update-watermark, and advances the watermark only on success.
- **"What happens if the biggest table fails?"** Nothing downstream breaks — `FactTrade` is on its own branch and the other facts depend only on the control-table init, so they load independently and in parallel. Overwrite is reserved for full-extract dimensions; filtered fact extracts always Append, so a partial extract can never wipe Bronze history.
