/* =============================================================================
   01_create_database.sql
   Creates the legacy on-premises metals-trading data warehouse database.
   Run first, as a login with permission to create databases.
   ============================================================================= */
IF DB_ID('MetalsDW') IS NULL
BEGIN
    CREATE DATABASE MetalsDW;
END
GO

ALTER DATABASE MetalsDW SET RECOVERY SIMPLE;   -- minimal logging for bulk load
GO

USE MetalsDW;
GO

/* Landing schema for dimensions + facts (mirrors a real legacy DW).            */
IF SCHEMA_ID('dw') IS NULL
    EXEC('CREATE SCHEMA dw');
GO
