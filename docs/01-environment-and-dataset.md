# 01 — Environment & Dataset (CORE)


## Objective

Stand up the **legacy source system**: generate a realistic, large physical-metals-trading dataset and bulk-load it into your local SQL Server as database **`MetalsDW`**. By the end you have a legacy warehouse to migrate — exactly what the JD's "SQL-based data warehouse" refers to.

## JD requirements satisfied

- *Transformations and data models optimized using columnar formats like Parquet* → the source uses **clustered columnstore** on facts (the on-prem equivalent), which we later migrate to Delta/Parquet.
- *Background in commodities trading / physical trading operations* → the data model is a genuine physical-metals-trading schema (trades, shipments, inventory, LME prices, FX, P&L).

## Prerequisites

- **Local SQL Server** (Developer/Express/Standard) running, with a login that can `CREATE DATABASE` and run `BULK INSERT`.
- **SSMS** or **`sqlcmd`** (comes with the SQL Server command-line tools).
- **Python 3.11+** and either `pip` or `uv`.
- ~2–4 GB free disk for the `large` dataset output.
- The SQL Server **service account must be able to read the output folder** (see Step 4 note).

## Steps

### 1. Install the generator dependencies

```bash
pip install -r data/requirements.txt
```

Or with uv (no manual venv needed):

```bash
uv run --with numpy --with faker python data/generate_metals_warehouse.py --help
```

### 2. Generate the dataset

Smoke-test first (seconds), then the real run.

```bash
# quick check
python data/generate_metals_warehouse.py --scale small --out ./_smoke

# the real, large dataset (10M+ FactTrade rows, ~11 years) -> ./out
python data/generate_metals_warehouse.py --scale large --out ./out
```

Scales: `small` (~10k trades), `demo` (~300k), `large` (~10M). Override the trade count with `--trades N` if your box is tight. The run prints row counts per table; note them — you'll validate against these after loading.

> The output is **pipe-delimited** (`|`) with a header row, one file per table (`DimDate.csv`, `FactTrade.csv`, …). Files are written incrementally so the large run stays within bounded memory. Output is git-ignored.

### 3. Create the database and tables

Run these **in order** (SSMS: open each and Execute; or `sqlcmd`):

```bash
sqlcmd -S localhost -i data/sql/01_create_database.sql
sqlcmd -S localhost -d MetalsDW -i data/sql/02_create_dimensions.sql
sqlcmd -S localhost -d MetalsDW -i data/sql/03_create_facts.sql
```

Tables are created as **heaps** on purpose — we bulk-load into heaps, then build the columnstore indexes afterward for speed.

### 4. Bulk-load the data

`data/sql/05_bulk_insert.sql` uses **SQLCMD variables** (`:setvar` / `$(DataPath)`) to point at your data folder. That means it must be run in **SQLCMD mode**, and you set the folder in one place near the top of the file:

```sql
:setvar DataPath "C:\dev\metals-trading-data-platform\_smoke"   -- or ...\out for the full load
```

**Tip — load `_smoke` first.** For your first run, point `DataPath` at the small `_smoke` dataset, load it end-to-end, verify, *then* regenerate at `--scale large --out ./out`, change `DataPath` to `...\out`, and re-run. Faster feedback loop.

Run it **one of two ways**:

- **SSMS:** open the script, turn on **Query → SQLCMD Mode**, then Execute. (Without SQLCMD Mode you get `Incorrect syntax near ':'`.)
- **sqlcmd.exe** (processes `:setvar` automatically):
  ```bash
  sqlcmd -S localhost -d MetalsDW -i data/sql/05_bulk_insert.sql
  ```

`BULK INSERT` runs **inside SQL Server**, so the folder must be readable by the **SQL Server service account** (not just your Windows user). This loads all 15 tables and prints a row-count summary. `BATCHSIZE=500000` on the big facts keeps the transaction log bounded (the DB is in SIMPLE recovery from script 01).

> **Permission error (`Cannot bulk load. Operating system error code 5 / Access is denied`)?** The service account can't read the file. Grant the SQL Server service account (e.g. `NT SERVICE\MSSQLSERVER`) Read on the data folder, or move it somewhere it can read.

### 5. Build indexes and constraints (AFTER loading)

```bash
sqlcmd -S localhost -d MetalsDW -i data/sql/04_indexes_and_constraints.sql
```

This adds dimension primary keys, a **clustered columnstore index** on every fact, and foreign keys (declared `WITH NOCHECK` to model a legacy DW that assumes—rather than enforces—referential integrity).

### 6. Reloading with a different dataset (e.g. switching from `_smoke` to `large`)

Reloading is a **drop + reload**, not an append — the surrogate keys are identical across scales (both start at 1), so loading `large` on top of `_smoke` would collide with the primary keys from `04`. To switch datasets cleanly:

```bash
# 1. Generate the large dataset (tens of minutes, ~2-4 GB)
uv run --with numpy --with faker python data/generate_metals_warehouse.py --scale large --out ./out

# 2. Drop the database, then reload from scratch — pick ONE method below.
```

**Method A — PowerShell / cmd terminal** (NOT SSMS). These launch the `sqlcmd.exe` program, so they belong in a terminal window:

```bash
sqlcmd -S localhost -i data/sql/00_reset_database.sql
sqlcmd -S localhost -i data/sql/01_create_database.sql
sqlcmd -S localhost -d MetalsDW -i data/sql/02_create_dimensions.sql
sqlcmd -S localhost -d MetalsDW -i data/sql/03_create_facts.sql
sqlcmd -S localhost -d MetalsDW -i data/sql/05_bulk_insert.sql
sqlcmd -S localhost -d MetalsDW -i data/sql/04_indexes_and_constraints.sql
```

**Method B — SSMS (no terminal).** Turn on **Query → SQLCMD Mode**, open **`data/sql/run_all.sql`**, and Execute. It `:r`-includes all six scripts in the right order. (Edit the `$(SqlDir)` line if your repo isn't at `C:\dev\metals-trading-data-platform`.)

> **Do not paste the Method A `sqlcmd -S localhost ...` lines into SSMS** — those are shell commands, not T-SQL. In SSMS you'd get `Incorrect syntax near 'S'`. Use `run_all.sql` (Method B) instead.

The `05` script's `:setvar DataPath` now defaults to `...\out`; confirm that line points at your large-dataset folder.

## Verification checkpoint

Run in SSMS against `MetalsDW`:

```sql
SELECT COUNT(*) AS FactTradeRows FROM dw.FactTrade;          -- ~10,000,000 at large scale
SELECT TOP 5 * FROM dw.FactTrade;
-- confirm the deliberate legacy dirtiness exists:
SELECT COUNT(*) AS NullStatus FROM dw.FactTrade WHERE [Status] = '' OR [Status] IS NULL;   -- ~1%
SELECT COUNT(*) AS NullRating FROM dw.DimCounterparty WHERE CreditRating = '' OR CreditRating IS NULL;  -- ~4%
-- confirm columnstore is in place:
SELECT OBJECT_NAME(object_id) AS TableName, type_desc
FROM sys.indexes WHERE type_desc = 'CLUSTERED COLUMNSTORE';
```

You're done when: `FactTrade` has your target row count, `TOP 5` shows realistic trades, the dirtiness counts are non-zero, and six clustered columnstore indexes exist.

## Troubleshooting

- **`Incorrect syntax near ':'` on the bulk-load script** → you ran it as plain T-SQL. It needs SQLCMD mode: in SSMS turn on **Query → SQLCMD Mode**, or run it with `sqlcmd.exe`. Also make sure the `:setvar DataPath` line points at a folder that actually exists (`_smoke` or `out`).
- **`sqlcmd` not found** → install "SQL Server command-line tools" (`sqlcmd`/`bcp`) or use SSMS to run each script.
- **`BULK INSERT` row-terminator errors** → the files use LF (`0x0a`). If you edited/opened them and they became CRLF, re-generate rather than editing.
- **Slow load** → ensure SIMPLE recovery (script 01 sets it), keep `TABLOCK`, and load into heaps before building the CCI (this order is already correct in the scripts).

## Interview talking points

- **"How did you handle 10M+ rows on a laptop?"** Vectorized generation in numpy, streamed to disk in chunks; SIMPLE recovery + `TABLOCK` + `BATCHSIZE` for minimally-logged bulk load; heap-load-then-build-columnstore for well-compressed rowgroups.
- **"Why columnstore on the source?"** It's the on-prem analogue of the Delta/Parquet columnar storage we move to in Fabric — same analytical benefits (compression, batch-mode, segment elimination), so the migration is conceptually continuous, not a rewrite.
- **"What legacy problems did you plant, and why?"** Mixed casing, trailing spaces, ~4% missing credit ratings, ~1% missing trade status, and a few duplicate counterparty codes — so the Silver layer has real cleansing/conformance work to justify its existence (not a pass-through).
