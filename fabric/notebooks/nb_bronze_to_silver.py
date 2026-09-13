# Fabric notebook: nb_bronze_to_silver
# ===========================================================================
# ROLE: Baseline One-time full-load
# - Every table is written as mode("overwrite"),
# - It fully REBUILDS Silver from the current Bronze snapshot.
# - Run it once to bootstrap Silver (then seed the CDF watermarks via
#   nb_silver_incremental_cdf's one_time_setup), or any time you want a clean rebuild.
# - RECURRING/scheduled runs should use nb_silver_incremental_cdf (MERGE on new Bronze commits).
# - The overwrite is what makes this notebook safely idempotent: N runs == 1 run.
#
# What it does:
# - Cleanse legacy dirtiness, standardize missing values,
# - Deduplicate on business keys, snake_case columns, keep ingested_at_utc bronze
#   metadata column and drop the others,
# - Write read-optimized (V-Order) Delta — partitioning the large facts.
# ===========================================================================


# --- Session Config ---
import re
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# Silver is read-optimized: V-Order sorts the Parquet for fast Direct Lake
# SQL-endpoint reads; optimizeWrite coalesces small files; AQE tunes joins.
spark.conf.set("spark.sql.parquet.vorder.default", "true")
spark.conf.set("spark.databricks.delta.optimizeWrite.enabled", "true")
spark.conf.set("spark.sql.adaptive.enabled", "true")

# The `silver` schema must exist before saveAsTable("silver.*").
spark.sql("CREATE SCHEMA IF NOT EXISTS silver")


# --- Helper Functions ---
# Helper functions for column renaming and metadata handling
def rename_columns_to_snake_case(df):
    """Rename columns PascalCase -> snake_case. 'LMEPriceUSDPerMT' -> 'lme_price_usd_per_mt'."""
    def s(c):
        if c.startswith("_") or c.islower():
            return c
        return re.sub(r'(?<=[a-z0-9])(?=[A-Z])|(?<=[A-Z])(?=[A-Z][a-z])', '_', c).lower()
    return df.select([F.col(c).alias(s(c)) for c in df.columns])


def keep_lineage(df):
    """Keep one ingestion-lineage column; drop the rest of the Bronze metadata."""
    return (df.withColumnRenamed("_ingested_at_utc", "bronze_ingested_at_utc")
              .drop("_source_system", "_source_table", "_pipeline_run_id"))


# --- Clean DimCounterparty ---
# mixed casing, trailing spaces, missing & duplicate values
# DimCounterparty cleanup
# Load DimCounterparty
df_counterparty = spark.table("bronze.DimCounterparty")

# Clean Bronze metadata columns
df_counterparty = keep_lineage(df_counterparty)

# 1. Trim every text column and turn empty strings into real NULLs.
columns_to_trim = ["CounterpartyCode", "CounterpartyName", "Type", "Country", "Region", "CreditRating"]
for c in columns_to_trim:
    trimmed = F.trim(F.col(c))
    df_counterparty = df_counterparty.withColumn(c, F.when(trimmed == "", None).otherwise(trimmed))

# 2. Standardize the missing CreditRating gap -> 'NR' (Not Rated).
df_counterparty = df_counterparty.withColumn("CreditRating",
                   F.coalesce(F.col("CreditRating"), F.lit("NR")))

# 3. Normalize CounterpartyName and Country casing.
df_counterparty = (df_counterparty.withColumn("CounterpartyName", F.initcap("CounterpartyName"))
        .withColumn("Country", F.initcap("Country")))

# 4. Deduplicate the CounterpartyCode business codes: keep the highest surrogate key.
# Window + row_number is the idiomatic "keep one row per key" pattern.
newest_code = Window.partitionBy("CounterpartyCode").orderBy(F.col("CounterpartyKey").desc())
df_counterparty = df_counterparty.withColumn("_rn", F.row_number().over(newest_code)).filter(F.col("_rn") == 1).drop("_rn")

# 5. Rename columns to snake_case + write V-Ordered Delta, then compact.
rename_columns_to_snake_case(df_counterparty).write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("silver.dim_counterparty")
print("silver.dim_counterparty:", spark.table("silver.dim_counterparty").count())


# --- Clean the Dimension Tables ---
# They require light transformation - trim and rename columns
def clean_dim(bronze_name, silver_name, columns_to_trim):
    df = keep_lineage(spark.table(f"bronze.{bronze_name}"))
    for c in columns_to_trim:
        trimmed = F.trim(F.col(c))
        df = df.withColumn(c, F.when(trimmed == "", None).otherwise(trimmed))
    rename_columns_to_snake_case(df).write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"silver.{silver_name}")
    print(f"silver.{silver_name}:", spark.table(f"silver.{silver_name}").count())

clean_dim("DimDate",     "dim_date",     ["MonthName", "DayName"])
clean_dim("DimMetal",    "dim_metal",    ["MetalCode", "MetalName", "Category", "Unit"])
clean_dim("DimLocation", "dim_location", ["LocationCode", "LocationName", "City", "Country", "Region"])
clean_dim("DimPort",     "dim_port",     ["PortCode", "PortName", "Country", "Region"])
clean_dim("DimCurrency", "dim_currency", ["CurrencyCode", "CurrencyName"])
clean_dim("DimIncoterm", "dim_incoterm", ["IncotermCode", "IncotermName"])
clean_dim("DimTrader",   "dim_trader",   ["TraderCode", "TraderName", "Desk", "Book", "Region"])
clean_dim("DimContract", "dim_contract", ["ContractNumber", "PricingBasis", "ContractType"])


# --- Clean FactTrade ---
# standardize, derive date and partition
# Drop bronze metadata columns
df_trade = keep_lineage(spark.table("bronze.FactTrade"))

# ~Standardize null status to 'Unknown'.
status = F.trim(F.col("Status"))
status = F.when(status == "", None).otherwise(status)
df_trade = df_trade.withColumn("Status", F.coalesce(status, F.lit("Unknown")))

# Dedupe on the surrogate key.
df_trade = df_trade.dropDuplicates(["TradeKey"])

# Derive a real date + a coarse year partition from the yyyymmdd date key.
df_trade = (df_trade.withColumn("event_date", F.to_date(F.col("TradeDateKey").cast("string"), "yyyyMMdd"))
        .withColumn("event_year", (F.col("TradeDateKey") / F.lit(10000)).cast("int")))

# Rename columns and partition by year on 'write'
(rename_columns_to_snake_case(df_trade).write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    .partitionBy("event_year").saveAsTable("silver.fact_trade"))

# Optimize
spark.sql("OPTIMIZE silver.fact_trade")
print("silver.fact_trade:", spark.table("silver.fact_trade").count())


# --- Clean FactShipment ---
# Drop bronze metadata columns
df_shipment = keep_lineage(spark.table("bronze.FactShipment"))

# Trim Status column and dedupe shipment key
df_shipment = df_shipment.withColumn("Status", F.trim(F.col("Status"))).dropDuplicates(["ShipmentKey"])

# Derive real date from shipdatekey
df_shipment = (df_shipment.withColumn("event_date", F.to_date(F.col("ShipDateKey").cast("string"), "yyyyMMdd"))
        .withColumn("event_year", (F.col("ShipDateKey") / F.lit(10000)).cast("int")))

# Rename columns and partition by year on 'write'
(rename_columns_to_snake_case(df_shipment).write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    .partitionBy("event_year").saveAsTable("silver.fact_shipment"))

# Optimize
spark.sql("OPTIMIZE silver.fact_shipment")
print("silver.fact_shipment:", spark.table("silver.fact_shipment").count())


# --- Clean the other facts (smaller in size) ---
# The other small facts (dedupe -> derive date -> write)
# Small enough that partitioning would just create tiny files, so no partitionBy.
def clean_fact(bronze_name, silver_name, key_col, date_key_col):

    # Drop bronze metadata columns
    df = keep_lineage(spark.table(f"bronze.{bronze_name}")).dropDuplicates([key_col])

    # Derive date
    df = df.withColumn("event_date", F.to_date(F.col(date_key_col).cast("string"), "yyyyMMdd"))

    # Rename columns
    rename_columns_to_snake_case(df).write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"silver.{silver_name}")
    print(f"silver.{silver_name}:", spark.table(f"silver.{silver_name}").count())

clean_fact("FactInventory",   "fact_inventory",    "InventoryKey", "DateKey")
clean_fact("FactMarketPrice", "fact_market_price", "PriceKey",     "DateKey")
clean_fact("FactFxRate",      "fact_fx_rate",      "FxKey",        "DateKey")
clean_fact("FactPnL",         "fact_pnl",          "PnLKey",       "DateKey")

print("Bronze -> Silver complete.")
