/* =============================================================================
   00_reset_database.sql   (OPTIONAL)
   Drops MetalsDW so you can reload from scratch — e.g. after validating with the
   small _smoke dataset and switching to the large out/ dataset.

   Why drop rather than append: the dimension/fact surrogate keys are the same
   across scales (both start at 1), so re-loading on top would collide with the
   primary keys created in 04. A clean drop + reload is correct and also fastest
   (bulk-load into fresh heaps, then build the columnstore).

   After running this, run the normal sequence again:
     01_create_database -> 02_create_dimensions -> 03_create_facts
       -> 05_bulk_insert (DataPath -> your out\ folder) -> 04_indexes_and_constraints
   ============================================================================= */
USE master;
GO
IF DB_ID('MetalsDW') IS NOT NULL
BEGIN
    ALTER DATABASE MetalsDW SET SINGLE_USER WITH ROLLBACK IMMEDIATE;  -- kick other sessions
    DROP DATABASE MetalsDW;
END
GO
PRINT 'MetalsDW dropped. Re-run 01 -> 02 -> 03 -> 05 -> 04 to reload.';
GO
