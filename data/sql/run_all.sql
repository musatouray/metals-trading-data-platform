/* =============================================================================
   run_all.sql   — SSMS SQLCMD-MODE DRIVER
   Runs the full reset + reload in order from inside SSMS, so you don't need a
   terminal. This file uses :r (include) directives, which require SQLCMD MODE.

   HOW TO RUN:
     1. SSMS menu: Query > SQLCMD Mode  (must be ON, or you get "Incorrect syntax")
     2. Open THIS file (run_all.sql) and press Execute.

   It includes each script in the correct order. Each included script sets its own
   database context (USE master / USE MetalsDW) and the bulk-load path.
   Edit $(SqlDir) below if your repo lives elsewhere, and confirm the DataPath
   inside 05_bulk_insert.sql points at your data folder (defaults to ...\out).

   NOTE: These are SQLCMD directives, NOT the `sqlcmd -S localhost ...` shell
   commands. Do not paste shell `sqlcmd` commands into SSMS.
   ============================================================================= */
:on error exit
:setvar SqlDir "C:\dev\metals-trading-data-platform\data\sql"

:r $(SqlDir)\00_reset_database.sql
:r $(SqlDir)\01_create_database.sql
:r $(SqlDir)\02_create_dimensions.sql
:r $(SqlDir)\03_create_facts.sql
:r $(SqlDir)\05_bulk_insert.sql
:r $(SqlDir)\04_indexes_and_constraints.sql
