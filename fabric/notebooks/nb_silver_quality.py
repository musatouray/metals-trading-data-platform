# Fabric notebook: nb_silver_quality
# ===========================================================================
# ROLE: Data-quality checks over the `silver` schema of lh_metals.
# - Runs a set of assertions, prints a summary, and persists results to
#   silver.dq_results (Delta) so quality is observable over time and can feed a
#   monitoring dashboard or an Activator alert later.
# ===========================================================================


# --- Run checks ---
from pyspark.sql import functions as F
from datetime import datetime, timezone

# Check, table, severity, metric_value, passed
run_ts = datetime.now(timezone.utc)
results = []


def add(check, table, severity, value, passed):
    results.append((check, table, severity, int(value), bool(passed)))
    flag = "PASS" if passed else ("FAIL" if severity == "critical" else "WARN")
    print(f"[{flag}] {table:<20} {check:<32} value={value}")


DIM_KEYS = {
    "dim_date": "date_key",
    "dim_metal": "metal_key",
    "dim_counterparty": "counterparty_key",
    "dim_location": "location_key",
    "dim_port": "port_key",
    "dim_currency": "currency_key",
    "dim_incoterm": "incoterm_key",
    "dim_trader": "trader_key",
    "dim_contract": "contract_key",
}
FACT_KEYS = {
    "fact_trade": "trade_key",
    "fact_shipment": "shipment_key",
    "fact_inventory": "inventory_key",
    "fact_market_price": "price_key",
    "fact_fx_rate": "fx_key",
    "fact_pnl": "pnl_key",
}

# 1. Checks non-empty tables, surrogate keys are unique and non-null.
for t, k in {**DIM_KEYS, **FACT_KEYS}.items():
    m = (
        spark.table(f"silver.{t}")
        .select(
            F.count("*").alias("total"),
            F.count(F.col(k)).alias("non_null"),
            F.count_distinct(F.col(k)).alias("distinct"),
        )
        .first()
    )
    add("row_count_gt_0", t, "critical", m["total"], m["total"] > 0)
    add(
        "pk_unique",
        t,
        "critical",
        m["non_null"] - m["distinct"],
        m["non_null"] == m["distinct"],
    )
    add(
        "pk_not_null",
        t,
        "critical",
        m["total"] - m["non_null"],
        m["total"] == m["non_null"],
    )

# 2. No empty status, no null credit rating.
ft = spark.table("silver.fact_trade")
bad_status = ft.filter(F.col("status").isNull() | (F.col("status") == "")).count()
add("no_blank_status", "fact_trade", "critical", bad_status, bad_status == 0)

cp = spark.table("silver.dim_counterparty")
bad_rating = cp.filter(
    F.col("credit_rating").isNull() | (F.col("credit_rating") == "")
).count()
add(
    "no_null_credit_rating", "dim_counterparty", "critical", bad_rating, bad_rating == 0
)


# 3. Referential integrity: fact_trade FKs resolve to dimensions.
def orphan_count(fact, fk, dim, dk):
    f = spark.table(f"silver.{fact}").select(F.col(fk).alias("k")).distinct()
    d = spark.table(f"silver.{dim}").select(F.col(dk).alias("k"))
    return f.join(d, "k", "left_anti").count()


for fk, dim, dk in [
    ("metal_key", "dim_metal", "metal_key"),
    ("counterparty_key", "dim_counterparty", "counterparty_key"),
    ("trader_key", "dim_trader", "trader_key"),
    ("trade_date_key", "dim_date", "date_key"),
]:
    o = orphan_count("fact_trade", fk, dim, dk)
    add(f"fk_resolves_{fk}", "fact_trade", "warn", o, o == 0)

# 4. Business sanity: no negative quantities/prices in fact_trade.
neg = ft.filter((F.col("quantity_mt") <= 0) | (F.col("price_usd_per_mt") <= 0)).count()
add("positive_qty_price", "fact_trade", "warn", neg, neg == 0)


# --- Persist results ---
# Persist results + fail on any critical breach
schema = ["check_name", "table_name", "severity", "metric_value", "passed"]
dq = spark.createDataFrame(results, schema).withColumn("run_ts", F.lit(run_ts))
dq.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(
    "silver.dq_results"
)

critical_failures = [r for r in results if r[2] == "critical" and not r[4]]
passed = sum(1 for r in results if r[4])
print(
    f"\nDQ summary: {passed}/{len(results)} checks passed; "
    f"{len(critical_failures)} critical failures."
)

if critical_failures:
    raise Exception(
        f"Silver DQ failed {len(critical_failures)} CRITICAL check(s): "
        f"{[(r[0], r[1]) for r in critical_failures]}"
    )
print("Silver DQ passed.")
