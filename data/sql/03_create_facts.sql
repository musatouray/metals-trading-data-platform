/* =============================================================================
   03_create_facts.sql
   Fact tables for MetalsDW. Column order MATCHES the generator CSV headers.
   Created as heaps; a clustered columnstore index + FKs are added in
   04_indexes_and_constraints.sql AFTER the bulk load.
   ============================================================================= */
USE MetalsDW;
GO

DROP TABLE IF EXISTS dw.FactTrade;
CREATE TABLE dw.FactTrade (
    TradeKey         BIGINT        NOT NULL,
    TradeDateKey     INT           NOT NULL,
    MetalKey         INT           NOT NULL,
    CounterpartyKey  INT           NOT NULL,
    TraderKey        INT           NOT NULL,
    ContractKey      INT           NOT NULL,
    IncotermKey      INT           NOT NULL,
    LoadPortKey      INT           NOT NULL,
    DischargePortKey INT           NOT NULL,
    CurrencyKey      INT           NOT NULL,
    BuySell          CHAR(1)       NOT NULL,     -- 'B' / 'S'
    QuantityMT       DECIMAL(18,2) NOT NULL,
    PriceUSDPerMT    DECIMAL(18,2) NOT NULL,
    LMEPriceUSDPerMT DECIMAL(18,2) NOT NULL,
    PremiumUSDPerMT  DECIMAL(18,2) NOT NULL,
    TradeValueUSD    DECIMAL(18,2) NOT NULL,
    [Status]         VARCHAR(20)   NULL          -- ~1% empty (legacy)
);
GO

DROP TABLE IF EXISTS dw.FactShipment;
CREATE TABLE dw.FactShipment (
    ShipmentKey      BIGINT        NOT NULL,
    TradeKey         BIGINT        NOT NULL,
    ShipDateKey      INT           NOT NULL,
    ArrivalDateKey   INT           NOT NULL,
    LoadPortKey      INT           NOT NULL,
    DischargePortKey INT           NOT NULL,
    Vessel           VARCHAR(60)   NOT NULL,
    QuantityMT       DECIMAL(18,2) NOT NULL,
    [Status]         VARCHAR(20)   NOT NULL
);
GO

DROP TABLE IF EXISTS dw.FactInventory;
CREATE TABLE dw.FactInventory (
    InventoryKey  BIGINT        NOT NULL,
    DateKey       INT           NOT NULL,
    MetalKey      INT           NOT NULL,
    LocationKey   INT           NOT NULL,
    QuantityMT    DECIMAL(18,2) NOT NULL,
    ValueUSD      DECIMAL(18,2) NOT NULL
);
GO

DROP TABLE IF EXISTS dw.FactMarketPrice;
CREATE TABLE dw.FactMarketPrice (
    PriceKey           BIGINT        NOT NULL,
    DateKey            INT           NOT NULL,
    MetalKey           INT           NOT NULL,
    CashPriceUSD       DECIMAL(18,2) NOT NULL,
    ThreeMonthPriceUSD DECIMAL(18,2) NOT NULL
);
GO

DROP TABLE IF EXISTS dw.FactFxRate;
CREATE TABLE dw.FactFxRate (
    FxKey       BIGINT        NOT NULL,
    DateKey     INT           NOT NULL,
    CurrencyKey INT           NOT NULL,
    RateToUSD   DECIMAL(18,6) NOT NULL
);
GO

DROP TABLE IF EXISTS dw.FactPnL;
CREATE TABLE dw.FactPnL (
    PnLKey           BIGINT        NOT NULL,
    DateKey          INT           NOT NULL,
    MetalKey         INT           NOT NULL,
    TraderKey        INT           NOT NULL,
    RealizedPnLUSD   DECIMAL(18,2) NOT NULL,
    UnrealizedPnLUSD DECIMAL(18,2) NOT NULL,
    MTMValueUSD      DECIMAL(18,2) NOT NULL
);
GO
PRINT 'Fact tables created.';
GO
