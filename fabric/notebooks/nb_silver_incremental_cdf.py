# Fabric notebook: nb_silver_incremental_cdf
# ===========================================================================
# ROLE: Incremental load for the FACT tables, using CDF.
# - Instead of re-reading all of Bronze every run, this reads only the rows
#   COMMITTED to Bronze since the last run and MERGEs them into Silver.
# - The CDF read + MERGE + version tracking, parameterized per fact.
# - Transform logic written EXPLICITLY per table.
# ===========================================================================


# --- Config ---
import re
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable

spark.conf.set("spark.sql.parquet.vorder.default", "true")
spark.conf.set("spark.databricks.delta.optimizeWrite.enabled", "true")


# --- CDF control table ---
# A small control table for the per-table CDF
spark.sql("CREATE TABLE IF NOT EXISTS silver.cdf_control (table_name STRING, last_version LONG) USING delta")

def current_version(table):
    """Latest committed Delta version of a table."""
    return spark.sql(f"DESCRIBE HISTORY {table}").agg(F.max("version").alias("v")).first()["v"]

def get_last_version(table):
    row = spark.table("silver.cdf_control").where(F.col("table_name") == table).first()
    return row["last_version"] if row else None

def set_last_version(table, version):
    spark.sql(f"""
        MERGE INTO silver.cdf_control t
        USING (SELECT '{table}' AS table_name, {version} AS last_version) s
        ON t.table_name = s.table_name
        WHEN MATCHED THEN UPDATE SET last_version = s.last_version
        WHEN NOT MATCHED THEN INSERT *
    """)


# --- Helper functions ---
# Helper functions for column renaming and metadata handling
def rename_columns_to_snake_case(df):
    def s(c):
        if c.startswith("_") or c.islower():
            return c
        return re.sub(r'(?<=[a-z0-9])(?=[A-Z])|(?<=[A-Z])(?=[A-Z][a-z])', '_', c).lower()
    return df.select([F.col(c).alias(s(c)) for c in df.columns])

def keep_lineage(df):
    return (df.withColumnRenamed("_ingested_at_utc", "bronze_ingested_at_utc")
              .drop("_source_system", "_source_table", "_pipeline_run_id"))


# --- Define the fact tables ---
# Bronze fact tables
BRONZE_FACTS = ["FactTrade", "FactShipment", "FactInventory", "FactMarketPrice", "FactFxRate", "FactPnL"]

# Parameterize run mode
run_mode = "incremental"


# --- One-time setup ---
# ONE-TIME setup — enable CDF + seed versions
# Invoked by the run-mode section ONLY when run_mode == "seed" (the bootstrap
# pipeline), or run it manually once if you're not orchestrating. NEVER run it on
# the recurring path: it stamps the watermark to Bronze's CURRENT version WITHOUT
# processing the rows in between, so firing it after new data has landed would jump
# the watermark past those rows and silently skip them. Safe only right after a
# baseline rebuild.
def one_time_setup():
    for t in BRONZE_FACTS:
        spark.sql(f"ALTER TABLE bronze.{t} SET TBLPROPERTIES (delta.enableChangeDataFeed = true)")
        set_last_version(f"bronze.{t}", current_version(f"bronze.{t}"))
        print(f"CDF enabled + seeded: bronze.{t} @ version {current_version(f'bronze.{t}')}")


# --- Clean up facts ---
# Explicit per-fact transformations
def transform_fact_trade(df):
    df = keep_lineage(df)
    status = F.trim(F.col("Status"))
    status = F.when(status == "", None).otherwise(status)
    df = df.withColumn("Status", F.coalesce(status, F.lit("Unknown")))
    df = (df.withColumn("event_date", F.to_date(F.col("TradeDateKey").cast("string"), "yyyyMMdd"))
            .withColumn("event_year", (F.col("TradeDateKey") / F.lit(10000)).cast("int")))
    return rename_columns_to_snake_case(df)

def transform_fact_shipment(df):
    df = keep_lineage(df).withColumn("Status", F.trim(F.col("Status")))
    df = (df.withColumn("event_date", F.to_date(F.col("ShipDateKey").cast("string"), "yyyyMMdd"))
            .withColumn("event_year", (F.col("ShipDateKey") / F.lit(10000)).cast("int")))
    return rename_columns_to_snake_case(df)

def transform_small_fact(date_key_col):
    def _t(df):
        df = keep_lineage(df).withColumn("event_date", F.to_date(F.col(date_key_col).cast("string"), "yyyyMMdd"))
        return rename_columns_to_snake_case(df)
    return _t

FACT_SPEC = {
    "FactTrade":       ("fact_trade",        "trade_key",     transform_fact_trade),
    "FactShipment":    ("fact_shipment",     "shipment_key",  transform_fact_shipment),
    "FactInventory":   ("fact_inventory",    "inventory_key", transform_small_fact("DateKey")),
    "FactMarketPrice": ("fact_market_price", "price_key",     transform_small_fact("DateKey")),
    "FactFxRate":      ("fact_fx_rate",      "fx_key",        transform_small_fact("DateKey")),
    "FactPnL":         ("fact_pnl",          "pnl_key",       transform_small_fact("DateKey")),
}


# --- CDF incremental logic ---
# The reusable CDF incremental mechanism
def incremental_load(bronze_name):
    bronze_tbl = f"bronze.{bronze_name}"
    silver_tbl, key_col, transform_fn = FACT_SPEC[bronze_name]

    last_v = get_last_version(bronze_tbl)
    if last_v is None:
        print(f"{bronze_tbl}: no CDF watermark — run 'one_time_setup' after the baseline. Skipping.")
        return
    latest_v = current_version(bronze_tbl)
    if latest_v <= last_v:
        print(f"{bronze_tbl}: no new commits (at v{last_v}).")
        return

    # Read ONLY the changes committed after the last processed version
    changes = (spark.read.format("delta")
               .option("readChangeFeed", "true")
               .option("startingVersion", last_v + 1)
               .table(bronze_tbl))

    # Bronze is append-only, so we expect inserts. A mutating source would also
    # emit update_postimage / delete — you'd branch the MERGE on _change_type.
    inserts = changes.filter(F.col("_change_type") == "insert")

    if inserts.limit(1).count() == 0:
        set_last_version(bronze_tbl, latest_v)
        print(f"{bronze_tbl}: changes v{last_v+1}..{latest_v} contained no inserts.")
        return

    # Transform first (renames to snake_case; the _-prefixed CDF metadata columns
    # pass straight through the rename), so key_col resolves below.
    transformed = transform_fn(inserts)

    # Dedupe the batch to the LATEST insert per business key. Our Bronze idempotency
    # (delete-range-before-append on a retried load) can emit the same key as an
    # insert in more than one commit inside this CDF window — e.g. insert@v5,
    # delete@v6, insert@v7. Filtering on 'insert' alone would keep BOTH v5 and v7,
    # and the MERGE would then crash on a multi-match (existing key) or double-insert
    # (new key). Keeping the newest commit's insert per key makes the source unique.
    latest_insert_per_key = Window.partitionBy(key_col).orderBy(
        F.col("_commit_version").desc(), F.col("_commit_timestamp").desc())
    silver_new = (transformed
                  .withColumn("_rn", F.row_number().over(latest_insert_per_key))
                  .filter(F.col("_rn") == 1)
                  .drop("_rn", "_change_type", "_commit_version", "_commit_timestamp"))

    # MERGE (upsert) on the business key — idempotent, so a re-run never duplicates.
    tgt = DeltaTable.forName(spark, silver_tbl)
    (tgt.alias("t")
        .merge(silver_new.alias("s"), f"t.{key_col} = s.{key_col}")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute())

    set_last_version(bronze_tbl, latest_v)
    print(f"{silver_tbl}: merged incremental changes v{last_v+1}..{latest_v}.")


# --- Run mode ---
# Run the load mode chosen by the run_mode parameter
if run_mode == "seed":
    # One-time bootstrap: enable CDF + stamp current versions
    one_time_setup()
    print("CDF seed complete — incremental runs will start from these versions.")
elif run_mode == "incremental":
    for fact in BRONZE_FACTS:
        incremental_load(fact)
    print("Incremental Silver (CDF) complete.")
else:
    raise ValueError(f"Unknown run_mode '{run_mode}' — expected 'incremental' or 'seed'.")
