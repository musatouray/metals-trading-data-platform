# Fabric notebook: nb_bronze_delete_range
# ---------------------------------------------------------------------------
# Idempotency helper for the incremental migration (guide 03).
# Deletes a watermark key-range from a Bronze Delta table BEFORE the Copy
# activity appends that same range. This makes each incremental batch safe to
# retry: if a Copy fails mid-transfer (some rows appended, watermark not yet
# advanced), the retry first deletes the partially-loaded range, then re-appends
# cleanly -> no duplicates.
#
# Why a notebook and not a Script activity: the Bronze tables live in the
# lakehouse, whose SQL analytics endpoint is READ-ONLY. Row-level DELETE on a
# Delta table requires Spark, so we do it here.
#
# Bind this notebook's default lakehouse to lh_metals (schema-enabled), so the
# two-part name bronze.<table> resolves.
#
# Called once per fact per run by the pipelines, with these parameters.
# ---------------------------------------------------------------------------

# --- Cell 1: PARAMETERS CELL (mark this cell as the parameters cell in Fabric) ---
table_name = ""     # e.g. "FactTrade" or "FactShipment"
key_column = ""     # e.g. "TradeKey" or "ShipmentKey"
low = 0             # exclusive lower bound (OldWatermark)
high = 0            # inclusive upper bound (NewWatermark)

# --- Cell 2: delete the (low, high] range if the table already exists ---
low = int(low)
high = int(high)
full_name = f"bronze.{table_name}"

if not table_name or not key_column:
    raise ValueError("table_name and key_column are required parameters.")

if high <= low:
    # Nothing new to load this run -> nothing to clean up.
    print(f"[delete-range] No new range for {full_name} (low={low}, high={high}); skipping.")
elif spark.catalog.tableExists(full_name):
    spark.sql(
        f"DELETE FROM {full_name} "
        f"WHERE {key_column} > {low} AND {key_column} <= {high}"
    )
    print(f"[delete-range] Cleared ({low}, {high}] from {full_name} before append.")
else:
    # First load: the Copy will create the table, nothing to delete.
    print(f"[delete-range] {full_name} does not exist yet (first load); nothing to delete.")
