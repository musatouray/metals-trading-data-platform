/* =============================================================================
   05_bulk_insert.sql
   Bulk-load the generated pipe-delimited files into MetalsDW.
   RUN THIS BEFORE 04_indexes_and_constraints.sql (load into heaps first).

   The files were written by data/generate_metals_warehouse.py with:
       field terminator = '|'      row terminator = '\n' (0x0a)
       header on line 1  (so FIRSTROW = 2)   encoding = UTF-8 (CODEPAGE 65001)

   This script uses SQLCMD variables (:setvar / $(DataPath)). It MUST be run one
   of these two ways, or you get "Incorrect syntax near ':'":

     A) SSMS: turn on SQLCMD Mode first -> menu Query > "SQLCMD Mode", then edit
        the :setvar line below to your data folder and Execute.

     B) sqlcmd.exe (processes :setvar automatically):
        sqlcmd -S localhost -d MetalsDW -i data/sql/05_bulk_insert.sql

   SQL Server must be able to READ the folder (the SQL Server SERVICE ACCOUNT,
   not just your login). Grant it Read, or move the data somewhere it can reach.

   SET THE DATA FOLDER HERE. For a quick test with the small smoke dataset use
   the _smoke folder; for the full load use out (after --scale large --out ./out).
   NOTE: this in-file :setvar takes precedence over any sqlcmd -v DataPath=...,
   so edit this line rather than passing -v.
   ============================================================================= */
:setvar DataPath "C:\dev\metals-trading-data-platform\_smoke"
USE MetalsDW;
GO

DECLARE @msg NVARCHAR(200);

BULK INSERT dw.DimDate         FROM '$(DataPath)\DimDate.csv'         WITH (FIELDTERMINATOR='|', ROWTERMINATOR='0x0a', FIRSTROW=2, TABLOCK, CODEPAGE='65001');
BULK INSERT dw.DimMetal        FROM '$(DataPath)\DimMetal.csv'        WITH (FIELDTERMINATOR='|', ROWTERMINATOR='0x0a', FIRSTROW=2, TABLOCK, CODEPAGE='65001');
BULK INSERT dw.DimCounterparty FROM '$(DataPath)\DimCounterparty.csv' WITH (FIELDTERMINATOR='|', ROWTERMINATOR='0x0a', FIRSTROW=2, TABLOCK, CODEPAGE='65001');
BULK INSERT dw.DimLocation     FROM '$(DataPath)\DimLocation.csv'     WITH (FIELDTERMINATOR='|', ROWTERMINATOR='0x0a', FIRSTROW=2, TABLOCK, CODEPAGE='65001');
BULK INSERT dw.DimPort         FROM '$(DataPath)\DimPort.csv'         WITH (FIELDTERMINATOR='|', ROWTERMINATOR='0x0a', FIRSTROW=2, TABLOCK, CODEPAGE='65001');
BULK INSERT dw.DimCurrency     FROM '$(DataPath)\DimCurrency.csv'     WITH (FIELDTERMINATOR='|', ROWTERMINATOR='0x0a', FIRSTROW=2, TABLOCK, CODEPAGE='65001');
BULK INSERT dw.DimIncoterm     FROM '$(DataPath)\DimIncoterm.csv'     WITH (FIELDTERMINATOR='|', ROWTERMINATOR='0x0a', FIRSTROW=2, TABLOCK, CODEPAGE='65001');
BULK INSERT dw.DimTrader       FROM '$(DataPath)\DimTrader.csv'       WITH (FIELDTERMINATOR='|', ROWTERMINATOR='0x0a', FIRSTROW=2, TABLOCK, CODEPAGE='65001');
BULK INSERT dw.DimContract     FROM '$(DataPath)\DimContract.csv'     WITH (FIELDTERMINATOR='|', ROWTERMINATOR='0x0a', FIRSTROW=2, TABLOCK, CODEPAGE='65001');
PRINT 'Dimensions loaded.';

/* Facts. BATCHSIZE keeps the transaction log bounded on the large FactTrade load. */
BULK INSERT dw.FactTrade       FROM '$(DataPath)\FactTrade.csv'       WITH (FIELDTERMINATOR='|', ROWTERMINATOR='0x0a', FIRSTROW=2, TABLOCK, CODEPAGE='65001', BATCHSIZE=500000);
BULK INSERT dw.FactShipment    FROM '$(DataPath)\FactShipment.csv'    WITH (FIELDTERMINATOR='|', ROWTERMINATOR='0x0a', FIRSTROW=2, TABLOCK, CODEPAGE='65001', BATCHSIZE=500000);
BULK INSERT dw.FactInventory   FROM '$(DataPath)\FactInventory.csv'   WITH (FIELDTERMINATOR='|', ROWTERMINATOR='0x0a', FIRSTROW=2, TABLOCK, CODEPAGE='65001', BATCHSIZE=500000);
BULK INSERT dw.FactMarketPrice FROM '$(DataPath)\FactMarketPrice.csv' WITH (FIELDTERMINATOR='|', ROWTERMINATOR='0x0a', FIRSTROW=2, TABLOCK, CODEPAGE='65001');
BULK INSERT dw.FactFxRate      FROM '$(DataPath)\FactFxRate.csv'      WITH (FIELDTERMINATOR='|', ROWTERMINATOR='0x0a', FIRSTROW=2, TABLOCK, CODEPAGE='65001');
BULK INSERT dw.FactPnL         FROM '$(DataPath)\FactPnL.csv'         WITH (FIELDTERMINATOR='|', ROWTERMINATOR='0x0a', FIRSTROW=2, TABLOCK, CODEPAGE='65001');
PRINT 'Facts loaded.';
GO

/* Row-count validation. */
SELECT 'DimDate' AS TableName, COUNT(*) AS Rows FROM dw.DimDate
UNION ALL SELECT 'DimMetal', COUNT(*) FROM dw.DimMetal
UNION ALL SELECT 'DimCounterparty', COUNT(*) FROM dw.DimCounterparty
UNION ALL SELECT 'DimLocation', COUNT(*) FROM dw.DimLocation
UNION ALL SELECT 'DimPort', COUNT(*) FROM dw.DimPort
UNION ALL SELECT 'DimCurrency', COUNT(*) FROM dw.DimCurrency
UNION ALL SELECT 'DimIncoterm', COUNT(*) FROM dw.DimIncoterm
UNION ALL SELECT 'DimTrader', COUNT(*) FROM dw.DimTrader
UNION ALL SELECT 'DimContract', COUNT(*) FROM dw.DimContract
UNION ALL SELECT 'FactTrade', COUNT(*) FROM dw.FactTrade
UNION ALL SELECT 'FactShipment', COUNT(*) FROM dw.FactShipment
UNION ALL SELECT 'FactInventory', COUNT(*) FROM dw.FactInventory
UNION ALL SELECT 'FactMarketPrice', COUNT(*) FROM dw.FactMarketPrice
UNION ALL SELECT 'FactFxRate', COUNT(*) FROM dw.FactFxRate
UNION ALL SELECT 'FactPnL', COUNT(*) FROM dw.FactPnL
ORDER BY TableName;
GO
