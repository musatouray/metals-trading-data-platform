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
  - [`fabric/pipelines/pl_child_incremental_fact.json`](../fabric/pipelines/pl_child_incremental_fact.json) — a **reusable child** that incrementally loads one fact table (watermark lookup → range delete → delta Append → watermark update), called once per fact by the parent.
  - [`fabric/notebooks/nb_bronze_delete_range.py`](../fabric/notebooks/nb_bronze_delete_range.py) — a small parameterized Spark notebook that deletes a key-range from a Bronze table before the append (retry-safety). **Create this notebook first** and bind its default lakehouse to `lh_metals`; both pipelines reference it.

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

> 📋 **For exact clicks** — every activity, dropdown, and field value for both pipelines — see **[Appendix A — Click-by-click UI build](#appendix-a--click-by-click-ui-build-both-pipelines)** at the end of this guide. The steps below are the conceptual overview; the appendix is the build sheet.

**a. `Init_Watermark_Control` (Script activity → `wh_metals`)** — creates the control table that remembers how far each fact has been loaded:

```sql
IF SCHEMA_ID('ctl') IS NULL EXEC('CREATE SCHEMA ctl');
IF OBJECT_ID('ctl.LoadWatermark') IS NULL
CREATE TABLE ctl.LoadWatermark (
    TableName      VARCHAR(128) NOT NULL,
    WatermarkValue BIGINT       NOT NULL,
    LoadedAtUtc    DATETIME2(6)  NOT NULL
);
```

**b. `Dimensions_FullLoad`** — iterate the 9 dimension tables (parameter `DimensionTables`), each a **Copy** activity:
- Source: SQL Server, query `SELECT * FROM dw.@{item()}`, via the gateway connection.
- Sink: Lakehouse table `bronze.@{item()}`, **table action = Overwrite** (dimensions are small; full reload is simplest and always correct).
- **Bronze metadata columns (best practice):** every Copy adds ingestion-tracking columns via the source's *Additional columns* setting — `_ingested_at_utc` (`@utcnow()`), `_source_system` (`OnPrem-MetalsDW`), `_source_table`, and `_pipeline_run_id` (`@pipeline().RunId`). These give Bronze an audit trail (when/where/which run each row came from) without touching source data — a requirement of the medallion pattern, and the basis for reprocessing and lineage.

**c. `Lookup_FactTrade_Watermarks`** then **`Lookup_Source_MaxTradeKey`** — read the last-loaded `TradeKey` from `ctl.LoadWatermark` **(in `wh_metals`, via the Warehouse connection — not the gateway; the control table lives in Fabric, not on SQL Server)**, and the current `MAX(TradeKey)` from source **(via the gateway)**, to bound the incremental window.

**d. `Copy_FactTrade_Incremental`** — the important one:
- Source query: `SELECT * FROM dw.FactTrade WHERE TradeKey > <old> AND TradeKey <= <new> AND ?DfDynamicRangePartitionCondition`.
- **Partition option: Dynamic range** on `TradeKey`, with lower/upper bounds from the lookups, and **Degree of copy parallelism = 8**. This splits the large read into parallel range queries so the gateway isn't a single-threaded bottleneck. **The `?DfDynamicRangePartitionCondition` token is mandatory** in the query whenever you combine a custom query with Dynamic range — Fabric replaces it with each partition's `TradeKey` range at runtime.
- Sink: `bronze.FactTrade`, **table action = Append**.

**e. `Update_FactTrade_Watermark` (Script → `wh_metals`)** — advance the watermark to the new max:

```sql
DELETE FROM ctl.LoadWatermark WHERE TableName='FactTrade';
INSERT INTO ctl.LoadWatermark (TableName, WatermarkValue, LoadedAtUtc)
VALUES ('FactTrade', <NewWatermark>, SYSUTCDATETIME());
```

**f. `OtherFacts_IncrementalLoad`** — the remaining facts (`FactShipment`, `FactInventory`, `FactMarketPrice`, `FactFxRate`, `FactPnL`), loaded with a **metadata-driven** pattern:
- The ForEach iterates the `IncrementalFacts` parameter (each entry = `{table, watermarkColumn}`) and, for each, runs an **Execute Pipeline** activity that calls the reusable child **`pl_child_incremental_fact`**, passing `TableName` and `WatermarkColumn`.
- The child does the real incremental work per table: `GetOldWatermark` (from `ctl.LoadWatermark` in `wh_metals`) → `GetNewWatermark` (`MAX(key)` from source via gateway) → `Copy_Incremental_Append` (`WHERE key > old AND key <= new`, **sink action = Append**) → `UpdateWatermark`.
- **Build the child pipeline first** (`pl_child_incremental_fact`, two parameters `TableName`/`WatermarkColumn`, four chained activities per the blueprint), then reference it from the parent's Execute Pipeline activity.

> **Why a child pipeline and not inline?** Two production reasons. (1) **Reuse + correctness** — one tested incremental loader drives every fact, instead of copy-pasted logic that drifts. (2) **Decoupling** — this loop depends only on `Init_Watermark_Control`, *not* on `FactTrade`, so the 10M-row `FactTrade` timing out no longer blocks the five independent facts. `FactTrade` keeps its own branch only because it's the one table large enough to benefit from DynamicRange partitioning.
>
> **Append, not Overwrite:** because the child's source is watermark-*filtered* (only new rows), the sink must **Append**. Overwriting with a filtered extract would replace the whole Bronze table with just the delta — that *would* be data loss. (Dimensions use Overwrite because their extract is the *full* table.)

### Observability — failure alerts (Teams + a Fail activity)

Each critical Copy has a failure path that posts to a Teams channel **and then re-raises**:

`Copy_* —(on fail)→ Notify_Teams_OnFail —(on success)→ Raise_Failure`

- **Teams "Post message"** activity → your Fabric Platform channel, with a subject/message that self-identifies the table, the error, the watermark bounds, and the run id.
- **The `Fail` activity after the Teams post is mandatory.** Without it, Fabric treats the failure as *handled* (the Teams activity succeeded) and can mark the **whole pipeline Succeeded** — a silent failure that leaves the watermark un-advanced while monitoring shows green. The `Fail` activity re-raises so the pipeline correctly reports **Failed**.

Three notifications, placed where failures actually happen:

- **Dimensions** — `Notify_Teams_OnFail_Dim` sits **inside** `Dimensions_FullLoad`, on `Copy_Dimension`'s fail node (so `@item()` and `activity('Copy_Dimension')` resolve). Subject: *Table @{item()} failed during full reload* (full reload, not "incremental append").
- **FactTrade** — `Notify_Teams_OnFail_FactTrade` at parent top level on `Copy_FactTrade_Incremental`'s fail node; the message includes the watermark bounds.
- **Other facts** — handled **inside the child** (`Notify_Teams_OnFail` + `Raise_Failure` on `Copy_Incremental_Append`). The child's `Fail` propagates up through the Invoke Pipeline activity and fails the parent, so there's no duplicate parent-level alert and each message carries the specific `TableName`.

Triage-friendly message tail (add to every alert):
```
<p>Pipeline: @{pipeline().Pipeline} | Run: @{pipeline().RunId} | @{utcnow()}</p>
```

> The Teams activity uses an Office 365 / Teams **connection** (OAuth) — same personal-token-expiry caveat as the Invoke Pipeline connection. For unattended runs prefer a service principal / workspace identity where the connector allows it.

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
- **`An integer precision value between 0 and 6 must be specified` (Init_Watermark_Control)** → Fabric Warehouse requires an explicit precision on `DATETIME2`. Use `DATETIME2(6)`, not bare `DATETIME2`. (This applies to all Warehouse DDL, including the Gold star schema in guide 06.)
- **`SqlParallelIncorrectRangePartitionQueryReceived … should contain ?DfDynamicRangePartitionCondition`** → with Dynamic range partitioning + a custom source query, the query's `WHERE` clause must include the literal token `?DfDynamicRangePartitionCondition`; Fabric substitutes the per-partition range there. Add it (e.g. `… AND ?DfDynamicRangePartitionCondition`).
- **`DMTS_OAuthTokenRefreshFailedError` / `AADSTS9002313 … MsalUiRequiredException` on the Invoke/Execute Pipeline activity** → the *Invoke pipeline* activity calls the child through an OAuth (organizational-account) **connection** set under its **Settings → Connection**, and that connection's refresh token has gone stale. Tell-tale: the **child runs fine standalone** (it never uses this connection) but the **parent fails** at `Invoke_Child_…`. Because `AADSTS9002313` on a refresh usually means the refresh token is unrecoverable, **recreate** the connection rather than just editing it: open the Invoke activity → **Settings → Connection → ＋ New →** sign in fresh (or delete the stale connection in *Manage connections and gateways* and make a new one), point the activity at it, Save, re-run. Prefer **Workspace Identity** or a **Service Principal** over a personal OAuth token for unattended runs (guide 11). (The same re-auth applies to any cloud connection showing this error, e.g. `wh_metals`/`lh_metals`; it never applies to the on-prem gateway connection, which uses Basic/Windows auth.)

## Production best-practices applied (per Fabric medallion guidance)

- **Genuinely incremental facts (Append + watermark)** — every fact loads only rows newer than its stored watermark and **appends**; no full re-scan, no accidental overwrite of history.
- **Idempotent, retry-safe batches (delete-range-before-append)** — a Spark notebook (`nb_bronze_delete_range`) deletes the `(old, new]` key range from the Bronze table before the Append. If a Copy dies mid-transfer, the retry removes the partial rows first, so re-running never duplicates — closing the one gap a plain Append + watermark leaves open.
- **Metadata-driven child pipeline** — one reusable `pl_child_incremental_fact` loads all incremental facts from a parameter list, so the logic is written and tested once (DRY), not copy-pasted per table.
- **Independent fact loads decoupled** — the other-facts loop depends only on `Init_Watermark_Control`, so a `FactTrade` failure can't block the five smaller facts.
- **Watermark state in `wh_metals`** — the control table lives in Fabric (queried over the Warehouse connection), not on the legacy source; the migration never writes to SQL Server.
- **Failure alerting that doesn't lie** — each critical Copy posts to Teams on failure and then hits a **`Fail` activity** to re-raise, so a handled failure path can't leave the pipeline falsely green.
- **Consistent activity naming** — containers named by intent (`Dimensions_FullLoad`, `OtherFacts_IncrementalLoad`); leaf activities by action + subject (`Copy_FactTrade`, `Update_Watermark`); no spaces; names stable once referenced by `@activity('…')`.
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
- **"How do you alert on failure without hiding it?"** Each Copy's fail node posts to Teams, then a **Fail activity** re-raises. That last step matters: in Data Factory, an activity whose only failure successor *succeeds* is considered handled, and the pipeline can report **Succeeded** — a silent failure. The Fail activity keeps the pipeline honest (reports Failed) while still sending the alert.
- **"How is the append made idempotent?"** Before each Append I delete the same `(old, new]` key range from the Bronze Delta table via a Spark notebook (the lakehouse SQL endpoint is read-only, so DELETE must run in Spark). A Copy that fails mid-transfer leaves partial rows; the retry deletes them first, then re-appends — so re-running is always safe. The watermark still advances only after a fully successful copy.

---

## Appendix A — Click-by-click UI build (both pipelines)

The Fabric UI resolves GUIDs for you: wherever the blueprint JSON shows a `<..._ID>` placeholder, you **select from a dropdown** instead of typing. Build order: **(1)** create the on-prem SQL connection (Step 1 above) → **(2)** build the child → **(3)** build the parent.

**Conventions used below**
- *"Connection: Workspace → Warehouse → `wh_metals`"* means: in the activity's connection picker, choose the Fabric workspace data store, item type Warehouse, item `wh_metals`.
- *"Connection: On-prem SQL"* means the gateway connection you created in Step 1.
- Fields marked **dynamic** are entered via **Add dynamic content**; plain values are typed literally.
- Wire activities with the green **On success** arrow in the order listed.

---

### A.1 — Child pipeline: `pl_child_incremental_fact`

Handles **one** fact table. It is a straight 4-activity chain — **no ForEach** (the loop is in the parent).

**Parameters** (bottom panel → **Parameters** → ＋New):

| Name | Type | Default |
|---|---|---|
| `TableName` | String | *(leave blank)* |
| `WatermarkColumn` | String | *(leave blank)* |

**Activity 1 — `GetOldWatermark`** (Lookup)
- Connection: **Workspace → Warehouse → `wh_metals`**
- Use query: **Query**
- Query (dynamic):
  ```
  SELECT CAST(ISNULL((SELECT WatermarkValue FROM ctl.LoadWatermark WHERE TableName='@{pipeline().parameters.TableName}'),0) AS BIGINT) AS OldWatermark
  ```
- **First row only:** ✅

**Activity 2 — `GetNewWatermark`** (Lookup) — arrow from Activity 1
- Connection: **On-prem SQL** (gateway)
- Use query: **Query**
- Query (dynamic):
  ```
  SELECT CAST(ISNULL(MAX(@{pipeline().parameters.WatermarkColumn}),0) AS BIGINT) AS NewWatermark FROM dw.@{pipeline().parameters.TableName}
  ```
- **First row only:** ✅

**Activity 3 — `Copy_Incremental_Append`** (Copy data) — arrow from Activity 2
- **Source** → Connection: **On-prem SQL** (gateway); Use query: **Query**:
  ```
  SELECT * FROM dw.@{pipeline().parameters.TableName} WHERE @{pipeline().parameters.WatermarkColumn} > @{activity('GetOldWatermark').output.firstRow.OldWatermark} AND @{pipeline().parameters.WatermarkColumn} <= @{activity('GetNewWatermark').output.firstRow.NewWatermark}
  ```
- **Source → Additional columns** (＋ four rows):

  | Name | Value | Kind |
  |---|---|---|
  | `_ingested_at_utc` | `@utcnow()` | dynamic |
  | `_source_system` | `OnPrem-MetalsDW` | plain |
  | `_source_table` | `@pipeline().parameters.TableName` | dynamic |
  | `_pipeline_run_id` | `@pipeline().RunId` | dynamic |

- **Destination** → Connection: **Workspace → Lakehouse → `lh_metals`**; **Schema** `bronze`; **Table name** (dynamic) `@{pipeline().parameters.TableName}`; **Table action: Append**
- **Settings** (optional): Degree of copy parallelism = `4`

**Activity 3b — `Delete_Range_Bronze`** (Notebook) — insert **between** GetNewWatermark and the Copy; arrow from Activity 2
- Notebook: **`nb_bronze_delete_range`**
- **Base parameters:**
  | Name | Value | Kind |
  |---|---|---|
  | `table_name` | `@pipeline().parameters.TableName` | dynamic |
  | `key_column` | `@pipeline().parameters.WatermarkColumn` | dynamic |
  | `low` | `@activity('GetOldWatermark').output.firstRow.OldWatermark` | dynamic (int) |
  | `high` | `@activity('GetNewWatermark').output.firstRow.NewWatermark` | dynamic (int) |
- Then repoint **Activity 3 (`Copy_Incremental_Append`)** so its incoming arrow comes from `Delete_Range_Bronze` (not directly from GetNewWatermark).

**Activity 4 — `UpdateWatermark`** (Script) — arrow from the Copy
- Connection: **Workspace → Warehouse → `wh_metals`**
- Script type: **NonQuery**
- Script (dynamic):
  ```sql
  DELETE FROM ctl.LoadWatermark WHERE TableName='@{pipeline().parameters.TableName}';
  INSERT INTO ctl.LoadWatermark (TableName, WatermarkValue, LoadedAtUtc)
  VALUES ('@{pipeline().parameters.TableName}', @{activity('GetNewWatermark').output.firstRow.NewWatermark}, SYSUTCDATETIME());
  ```

**Chain:** `GetOldWatermark → GetNewWatermark → Delete_Range_Bronze → Copy_Incremental_Append → UpdateWatermark`. Save.

---

### A.2 — Parent pipeline: `pl_migrate_onprem`

**Parameters** (bottom panel → **Parameters** → ＋New; type **Array**; paste the default):

| Name | Type | Default value |
|---|---|---|
| `DimensionTables` | Array | `["DimDate","DimMetal","DimCounterparty","DimLocation","DimPort","DimCurrency","DimIncoterm","DimTrader","DimContract"]` |
| `IncrementalFacts` | Array | `[{"table":"FactShipment","watermarkColumn":"ShipmentKey"},{"table":"FactInventory","watermarkColumn":"InventoryKey"},{"table":"FactMarketPrice","watermarkColumn":"PriceKey"},{"table":"FactFxRate","watermarkColumn":"FxKey"},{"table":"FactPnL","watermarkColumn":"PnLKey"}]` |

**Activity 1 — `Init_Watermark_Control`** (Script) — first activity, no incoming arrow
- Connection: **Workspace → Warehouse → `wh_metals`**
- Script type: **NonQuery**
- Script:
  ```sql
  IF SCHEMA_ID('ctl') IS NULL EXEC('CREATE SCHEMA ctl');
  IF OBJECT_ID('ctl.LoadWatermark') IS NULL
  CREATE TABLE ctl.LoadWatermark (
      TableName      VARCHAR(128) NOT NULL,
      WatermarkValue BIGINT       NOT NULL,
      LoadedAtUtc    DATETIME2(6)  NOT NULL
  );
  ```

**Activity 2 — `Dimensions_FullLoad`** (ForEach) — arrow from Activity 1
- **Settings** → Items (dynamic): `@pipeline().parameters.DimensionTables`
- Sequential: **unchecked**; Batch count: `4`
- **Inside** the ForEach (click the pencil/edit icon), add one **Copy data** named **`Copy_Dimension`**:
  - **Source** → Connection: **On-prem SQL**; Use query: **Query**: `SELECT * FROM dw.@{item()}`
  - **Source → Additional columns**: same four as the child, but `_source_table` = `@item()`
  - **Destination** → **Workspace → Lakehouse → `lh_metals`**; Schema `bronze`; Table name (dynamic) `@{item()}`; **Table action: Overwrite** (full reload — dims are small)

**Activity 3 — `Lookup_FactTrade_Watermarks`** (Lookup) — arrow from Activity 1
- Connection: **Workspace → Warehouse → `wh_metals`** *(not the gateway — the control table lives in Fabric)*
- Use query: **Query**: `SELECT CAST(ISNULL((SELECT WatermarkValue FROM ctl.LoadWatermark WHERE TableName='FactTrade'),0) AS BIGINT) AS OldWatermark`
- **First row only:** ✅

**Activity 4 — `Lookup_Source_MaxTradeKey`** (Lookup) — arrow from Activity 3
- Connection: **On-prem SQL** (gateway)
- Use query: **Query**: `SELECT CAST(ISNULL(MAX(TradeKey),0) AS BIGINT) AS NewWatermark FROM dw.FactTrade`
- **First row only:** ✅

**Activity 4b — `Delete_Range_Bronze_FactTrade`** (Notebook) — arrow from Activity 4
- Notebook: **`nb_bronze_delete_range`**
- **Base parameters:** `table_name` = `FactTrade` (plain), `key_column` = `TradeKey` (plain), `low` = `@activity('Lookup_FactTrade_Watermarks').output.firstRow.OldWatermark` (dynamic), `high` = `@activity('Lookup_Source_MaxTradeKey').output.firstRow.NewWatermark` (dynamic)

**Activity 5 — `Copy_FactTrade_Incremental`** (Copy data) — arrow from Activity 4b (`Delete_Range_Bronze_FactTrade`)
- **Source** → Connection: **On-prem SQL**; Use query: **Query**:
  ```
  SELECT * FROM dw.FactTrade WHERE TradeKey > @{activity('Lookup_FactTrade_Watermarks').output.firstRow.OldWatermark} AND TradeKey <= @{activity('Lookup_Source_MaxTradeKey').output.firstRow.NewWatermark} AND ?DfDynamicRangePartitionCondition
  ```
  *(The `?DfDynamicRangePartitionCondition` token is required with Dynamic range + custom query. Match every `@activity('…')` name to the names you actually gave your activities.)*
- **Source → Additional columns**: same four; `_source_table` = `FactTrade` (plain)
- **Source → Partition option: Dynamic range**
  - Partition column: `TradeKey`
  - Lower bound (dynamic): `@{activity('Lookup_FactTrade_Watermarks').output.firstRow.OldWatermark}`
  - Upper bound (dynamic): `@{activity('Lookup_Source_MaxTradeKey').output.firstRow.NewWatermark}`
- **Destination** → **Workspace → Lakehouse → `lh_metals`**; Schema `bronze`; Table `FactTrade`; **Table action: Append**
- **Settings** → Degree of copy parallelism: `8`

**Activity 6 — `Update_FactTrade_Watermark`** (Script) — arrow from Activity 5
- Connection: **Workspace → Warehouse → `wh_metals`**; Script type: **NonQuery**:
  ```sql
  DELETE FROM ctl.LoadWatermark WHERE TableName='FactTrade';
  INSERT INTO ctl.LoadWatermark (TableName, WatermarkValue, LoadedAtUtc)
  VALUES ('FactTrade', @{activity('Lookup_Source_MaxTradeKey').output.firstRow.NewWatermark}, SYSUTCDATETIME());
  ```

**Activity 7 — `OtherFacts_IncrementalLoad`** (ForEach) — **arrow from Activity 1** (`Init_Watermark_Control`), *not* from FactTrade
- **Settings** → Items (dynamic): `@pipeline().parameters.IncrementalFacts`
- Sequential: **unchecked**; Batch count: `3`
- **Inside** the ForEach, add one **Execute pipeline** named **`Execute_Child_Fact_Load`**:
  - Invoked pipeline: **`pl_child_incremental_fact`**
  - **Wait on completion:** ✅
  - Parameters:
    - `TableName` (dynamic): `@item().table`
    - `WatermarkColumn` (dynamic): `@item().watermarkColumn`

**Wiring summary (parent):**

```
Init_Watermark_Control ─┬─▶ Dimensions_FullLoad
                        ├─▶ Lookup_FactTrade_Watermarks ─▶ Lookup_Source_MaxTradeKey
                        │        ─▶ Delete_Range_Bronze_FactTrade ─▶ Copy_FactTrade_Incremental
                        │        ─▶ Update_FactTrade_Watermark
                        └─▶ OtherFacts_IncrementalLoad (─▶ Execute_Child_Fact_Load)
```

The child pipeline chain (inside `Execute_Child_Fact_Load`) is: `GetOldWatermark → GetNewWatermark → Delete_Range_Bronze → Copy_Incremental_Append → UpdateWatermark`.

**Failure paths (add to each Copy):** `Copy_* —(fail)→ Notify_Teams_OnFail_* —(success)→ Raise_Failure_*`. The `Dim` alert lives inside `Dimensions_FullLoad`; the `FactTrade` alert is top-level; the child owns its own alert (which propagates up through the Invoke). The trailing `Fail` activity is what keeps the pipeline from falsely reporting Succeeded.

Three branches fan out from `Init_Watermark_Control` and run in parallel: dimensions, the FactTrade chain, and the other-facts loop. Save, then **Run**.

> **First run = full migration:** watermarks start at 0, so every fact copies in full. Re-runs copy only new rows. Validate with the checks in *Verification checkpoint* above.
