# 04 — Medallion Notebooks: Bronze → Silver (CORE)

## Objective

Transform the raw `bronze` tables into cleansed, conformed **`silver`** tables in `lh_metals` using **PySpark notebooks**, then validate them with a **data-quality notebook**. This is where the deliberate legacy dirtiness (missing status, missing credit ratings, duplicate codes, mixed casing) gets fixed — the reason the Silver layer exists.

## JD requirements satisfied

- *Build and orchestrate scalable data pipelines using Fabric Data Factory, PySpark, and Spark SQL* → PySpark transforms.
- *Develop transformations and data models optimized for performance using columnar formats like Parquet* → Delta + **V-Order** + OPTIMIZE.
- *Enable modern data patterns including schema evolution and efficient serialization* → `mergeSchema`/`overwriteSchema`, partitioned Delta.
- *Monitor platform performance … ensuring reliability* → the DQ notebook + `silver.dq_results`.

## Prerequisites

- Phase B complete — `bronze` holds 9 dims + 6 facts.
- Notebook artifacts:
  - [`fabric/notebooks/nb_bronze_to_silver.py`](../fabric/notebooks/nb_bronze_to_silver.py) — the transform.
  - [`fabric/notebooks/nb_silver_quality.py`](../fabric/notebooks/nb_silver_quality.py) — the checks.

## Steps

### 1. Create the notebooks

In `Metals-Dev` → **New item → Notebook**, create **`nb_bronze_to_silver`** and paste the cells from the artifact (the `# --- Cell N ---` comments mark cell boundaries — use one Fabric cell per block). Repeat for **`nb_silver_quality`**.

### 2. Bind the default lakehouse

On each notebook, add **`lh_metals`** as the **default lakehouse** (Explorer pane → *Add lakehouse* → `lh_metals`). This is what lets `spark.table("bronze.X")` and `saveAsTable("silver.X")` resolve schema names without fully-qualified paths.

### 3. Run `nb_bronze_to_silver`

The notebook is **explicit PySpark, one block per table** — the interesting transforms (`DimCounterparty`, `FactTrade`, `FactShipment`) are written out in full so you can read and defend every line; only the purely-mechanical bits (snake_case rename, dropping Bronze metadata, the trivial trim-and-write of clean tables) share small helpers. Run all cells. It first **creates the `silver` schema** (`CREATE SCHEMA IF NOT EXISTS silver`) — Phase B only made `bronze` — then processes every dimension and fact:

- **Cleansing:** trims strings, converts empty/whitespace to `NULL`.
- **Snake_case:** every column is renamed (`TradeKey` → `trade_key`, `LMEPriceUSDPerMT` → `lme_price_usd_per_mt`); tables become `dim_counterparty`, `fact_trade`, etc.
- **Deduplication:** keeps the row with the highest surrogate key per business key — this fixes the planted duplicate `CounterpartyCode` values.
- **Legacy-gap standardization:** missing `CreditRating` → `NR` (Not Rated); missing trade `Status` → `Unknown`; counterparty name/country `initcap`'d.
- **Lineage:** keeps `_ingested_at_utc` as `bronze_ingested_at_utc`; drops the other ingestion-metadata columns.
- **Performance:** Silver Spark session sets **V-Order** + **optimizeWrite** on; the large facts (`fact_trade`, `fact_shipment`) are partitioned by a derived `event_year` and get an explicit `OPTIMIZE` after write. The small dims/facts rely on `optimizeWrite` alone (it already packs + V-Orders them on write), so no separate `OPTIMIZE` — running it on tiny tables just adds cost for no gain.

### 4. Run `nb_silver_quality`

Run all cells. It asserts, and writes results to **`silver.dq_results`**:

- **Critical:** every table non-empty; surrogate keys unique + non-null; **no blank status**, **no null credit rating** (proves the cleanse worked).
- **Warn:** `fact_trade` foreign keys resolve to their dimensions; no non-positive quantity/price.

It **raises** if any *critical* check fails, so you can wire it into a pipeline that must stop on bad data.

### 5. (Optional) Incremental Silver with Change Data Feed

`nb_bronze_to_silver` full-rebuilds Silver each run. To make **Silver incremental too** — processing only the trades appended to Bronze since the last run — use **Delta Change Data Feed (CDF)** with [`fabric/notebooks/nb_silver_incremental_cdf.py`](../fabric/notebooks/nb_silver_incremental_cdf.py). Facts only; dimensions stay full-reload (CDF on an overwritten table is meaningless).

**How it works:**
1. **Enable CDF** on the Bronze fact tables (`ALTER TABLE bronze.FactTrade SET TBLPROPERTIES (delta.enableChangeDataFeed = true)`) — CDF captures only changes made *after* this point.
2. **Baseline + seed:** run `nb_bronze_to_silver` once (loads everything to date), then run the notebook's `one_time_setup()` once to record each fact's current Bronze version in `silver.cdf_control`.
3. **Recurring:** the notebook reads only the new commits (`spark.read.format("delta").option("readChangeFeed","true").option("startingVersion", last+1)`), keeps the `insert` rows, applies the same transform, and **MERGEs** on the business key (idempotent), then advances the version watermark.

The CDF plumbing (read → filter → MERGE → version-track) is one reusable function; each fact's transform stays explicit — the same "one mechanism, explicit business logic" split as the migration's parent/child pipelines.

**Gotchas:** CDF only sees post-enablement changes (baseline covers the rest); change data is subject to `VACUUM` retention (don't let the incremental lag past it); MERGE-on-key keeps re-runs safe. **Dedupe the batch before the MERGE:** because Bronze uses delete-range-before-append for retry-idempotency, a retried load can emit the *same* business key as an `insert` across multiple commits in one CDF window (`insert@v5, delete@v6, insert@v7`). The notebook keeps only the latest insert per key (`row_number()` over `_commit_version desc`) so the MERGE source is unique — otherwise it would crash on a multi-match (existing key) or double-insert (new key).

> End-to-end this makes the medallion fully incremental: `source → (watermark) → Bronze → (CDF) → Silver`.

> **Orchestrating these notebooks:** running the baseline vs. the incremental notebook on a schedule (and arming CDF in the right order) is covered in **[guide 06 — Orchestrating the Medallion](06-orchestration-pipeline.md)**.

## Verification checkpoint

```sql
-- lakehouse SQL endpoint
SELECT COUNT(*) FROM silver.fact_trade;                 -- ~10,000,000
SELECT COUNT(*) FROM silver.fact_trade WHERE status IS NULL OR status='';   -- 0
SELECT COUNT(*) FROM silver.dim_counterparty WHERE credit_rating IS NULL;   -- 0
SELECT DISTINCT credit_rating FROM silver.dim_counterparty;                 -- includes 'NR'
-- DQ results (most recent run):
SELECT * FROM silver.dq_results ORDER BY run_ts DESC;
```

You're done when: silver has 15 snake_case tables, the dirtiness counts are **0**, and `dq_results` shows all critical checks `passed = true`.

## Troubleshooting

- **`Table or view not found: bronze.X`** → the default lakehouse isn't bound, or the lakehouse isn't schema-enabled. Bind `lh_metals` (Step 2) and confirm it has `bronze`/`silver` schemas.
- **Slow `fact_trade` write** → expected at 10M rows; `optimizeWrite` + partitioning + `OPTIMIZE` trade a bit of write time for much faster downstream reads. First run is the slow one.
- **`event_year` partition explosion** → we partition by *year* (≈11 values), not by the daily date key (≈4,000 values), specifically to avoid small-file/partition explosion.

## Interview talking points

- **"What does Silver actually do here?"** It's the one place legacy problems are fixed: dedupe on business keys, standardize missing values, conform names to snake_case, and enforce types — so every downstream consumer sees clean, consistent data instead of each report re-cleaning it.
- **"How do you handle schema evolution?"** Silver rebuilds with `overwriteSchema`; incremental patterns use `mergeSchema`. New source columns flow through without breaking the write, and I coordinate Gold/semantic-model updates deliberately.
- **"Why V-Order and partition by year?"** V-Order sorts the Parquet for fast Direct Lake / SQL-endpoint reads; year partitioning gives cheap partition pruning on the big facts without the small-file penalty of daily partitions.
- **"How is quality observable?"** The DQ notebook writes every check to `silver.dq_results` with severity and a timestamp — so quality is a queryable time series I can dashboard or alert on, and critical failures hard-stop the pipeline.
- **"Notebooks vs Materialized Lake Views for Silver?"** Both are valid on a schema-enabled lakehouse. I used notebooks for the imperative dedupe/standardization logic; an MLV (Spark SQL, declarative incremental refresh) is a good fit where the transform is expressible in SQL — a natural next step for some of these tables.
- **"Walk me through a transformation in PySpark."** Pick `DimCounterparty`: `spark.table("bronze.DimCounterparty")` → `withColumn` + `F.trim`/`F.when(...).otherwise(...)` to trim and null-standardize → `F.initcap` for casing → a `Window.partitionBy(code).orderBy(key.desc())` + `row_number() == 1` to keep one row per duplicated business code → snake_case `select` with aliases → `write.format("delta").mode("overwrite").partitionBy(...).saveAsTable(...)`. The Window dedupe is the idiom I reach for most — "latest row per key."
- **"How would you make Silver incremental, not a full rebuild?"** Delta **Change Data Feed** on the Bronze facts: enable CDF, baseline once, then each run reads only the new commits (`readChangeFeed` from a tracked version) and **MERGE**s them into Silver on the business key. That's "capture at the source vs propagate through the lakehouse" — the source side is my Bronze watermark; CDF is the lakehouse side. Dimensions stay full-reload (they're small and overwrite, so CDF adds nothing).
- **"Why explicit code over a generic framework?"** For a transform layer I want each table's business rules visible and independently changeable, not buried in a config loop. I factor only the mechanical repetition (renaming, metadata) into helpers and keep the real logic explicit — easier to review, test, and reason about.
