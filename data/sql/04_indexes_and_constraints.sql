/* =============================================================================
   04_indexes_and_constraints.sql
   RUN THIS AFTER 05_bulk_insert.sql.
   Adds primary keys on dimensions, a clustered COLUMNSTORE index on each large
   fact (the realistic modern-DW physical design), and foreign keys.

   Columnstore is built after load because bulk-loading into a heap and then
   building the CCI is faster and yields better-compressed rowgroups than
   trickle-loading into an existing CCI. This is a good interview talking point.

   NOTE on legacy dirtiness: DimCounterparty.CounterpartyCode contains a few
   DELIBERATE duplicates, so we do NOT put a unique/PK constraint on it. The PK
   is on the surrogate key. The duplicate business codes are fixed in Silver.
   ============================================================================= */
USE MetalsDW;
GO

/* ---- Dimension primary keys (surrogate keys) ---- */
ALTER TABLE dw.DimDate         ADD CONSTRAINT PK_DimDate         PRIMARY KEY (DateKey);
ALTER TABLE dw.DimMetal        ADD CONSTRAINT PK_DimMetal        PRIMARY KEY (MetalKey);
ALTER TABLE dw.DimCounterparty ADD CONSTRAINT PK_DimCounterparty PRIMARY KEY (CounterpartyKey);
ALTER TABLE dw.DimLocation     ADD CONSTRAINT PK_DimLocation     PRIMARY KEY (LocationKey);
ALTER TABLE dw.DimPort         ADD CONSTRAINT PK_DimPort         PRIMARY KEY (PortKey);
ALTER TABLE dw.DimCurrency     ADD CONSTRAINT PK_DimCurrency     PRIMARY KEY (CurrencyKey);
ALTER TABLE dw.DimIncoterm     ADD CONSTRAINT PK_DimIncoterm     PRIMARY KEY (IncotermKey);
ALTER TABLE dw.DimTrader       ADD CONSTRAINT PK_DimTrader       PRIMARY KEY (TraderKey);
ALTER TABLE dw.DimContract     ADD CONSTRAINT PK_DimContract     PRIMARY KEY (ContractKey);
GO

/* ---- Clustered columnstore on facts (modern analytical storage) ---- */
CREATE CLUSTERED COLUMNSTORE INDEX CCI_FactTrade       ON dw.FactTrade;
CREATE CLUSTERED COLUMNSTORE INDEX CCI_FactShipment    ON dw.FactShipment;
CREATE CLUSTERED COLUMNSTORE INDEX CCI_FactInventory   ON dw.FactInventory;
CREATE CLUSTERED COLUMNSTORE INDEX CCI_FactMarketPrice ON dw.FactMarketPrice;
CREATE CLUSTERED COLUMNSTORE INDEX CCI_FactFxRate      ON dw.FactFxRate;
CREATE CLUSTERED COLUMNSTORE INDEX CCI_FactPnL         ON dw.FactPnL;
GO

/* ---- Foreign keys (declared but NOT CHECKed for load speed; trusted later) ----
   WITH NOCHECK models a legacy DW where referential integrity is assumed, not
   enforced at load. Silver validates it. */
ALTER TABLE dw.FactTrade WITH NOCHECK ADD
    CONSTRAINT FK_FactTrade_Date       FOREIGN KEY (TradeDateKey)     REFERENCES dw.DimDate(DateKey),
    CONSTRAINT FK_FactTrade_Metal      FOREIGN KEY (MetalKey)         REFERENCES dw.DimMetal(MetalKey),
    CONSTRAINT FK_FactTrade_Counterpty FOREIGN KEY (CounterpartyKey)  REFERENCES dw.DimCounterparty(CounterpartyKey),
    CONSTRAINT FK_FactTrade_Trader     FOREIGN KEY (TraderKey)        REFERENCES dw.DimTrader(TraderKey),
    CONSTRAINT FK_FactTrade_Contract   FOREIGN KEY (ContractKey)      REFERENCES dw.DimContract(ContractKey),
    CONSTRAINT FK_FactTrade_Incoterm   FOREIGN KEY (IncotermKey)      REFERENCES dw.DimIncoterm(IncotermKey),
    CONSTRAINT FK_FactTrade_LoadPort   FOREIGN KEY (LoadPortKey)      REFERENCES dw.DimPort(PortKey),
    CONSTRAINT FK_FactTrade_DischPort  FOREIGN KEY (DischargePortKey) REFERENCES dw.DimPort(PortKey),
    CONSTRAINT FK_FactTrade_Currency   FOREIGN KEY (CurrencyKey)      REFERENCES dw.DimCurrency(CurrencyKey);

ALTER TABLE dw.FactInventory WITH NOCHECK ADD
    CONSTRAINT FK_FactInv_Date     FOREIGN KEY (DateKey)     REFERENCES dw.DimDate(DateKey),
    CONSTRAINT FK_FactInv_Metal    FOREIGN KEY (MetalKey)    REFERENCES dw.DimMetal(MetalKey),
    CONSTRAINT FK_FactInv_Location FOREIGN KEY (LocationKey) REFERENCES dw.DimLocation(LocationKey);

ALTER TABLE dw.FactMarketPrice WITH NOCHECK ADD
    CONSTRAINT FK_FactPrice_Date  FOREIGN KEY (DateKey)  REFERENCES dw.DimDate(DateKey),
    CONSTRAINT FK_FactPrice_Metal FOREIGN KEY (MetalKey) REFERENCES dw.DimMetal(MetalKey);

ALTER TABLE dw.FactFxRate WITH NOCHECK ADD
    CONSTRAINT FK_FactFx_Date     FOREIGN KEY (DateKey)     REFERENCES dw.DimDate(DateKey),
    CONSTRAINT FK_FactFx_Currency FOREIGN KEY (CurrencyKey) REFERENCES dw.DimCurrency(CurrencyKey);

ALTER TABLE dw.FactPnL WITH NOCHECK ADD
    CONSTRAINT FK_FactPnL_Date   FOREIGN KEY (DateKey)   REFERENCES dw.DimDate(DateKey),
    CONSTRAINT FK_FactPnL_Metal  FOREIGN KEY (MetalKey)  REFERENCES dw.DimMetal(MetalKey),
    CONSTRAINT FK_FactPnL_Trader FOREIGN KEY (TraderKey) REFERENCES dw.DimTrader(TraderKey);
GO
PRINT 'Indexes and constraints created.';
GO
