/* =============================================================================
   02_create_dimensions.sql
   Dimension tables for MetalsDW. Column order MATCHES the generator CSV headers
   exactly (data/generate_metals_warehouse.py) so BULK INSERT lines up 1:1.
   Tables are created as heaps; indexes/constraints are added in
   04_indexes_and_constraints.sql AFTER the bulk load for speed.
   ============================================================================= */
USE MetalsDW;
GO

DROP TABLE IF EXISTS dw.DimDate;
CREATE TABLE dw.DimDate (
    DateKey      INT          NOT NULL,
    [Date]       DATE         NOT NULL,
    [Year]       INT          NOT NULL,
    [Quarter]    TINYINT      NOT NULL,
    [Month]      TINYINT      NOT NULL,
    MonthName    VARCHAR(20)  NOT NULL,
    [Day]        TINYINT      NOT NULL,
    DayOfWeek    TINYINT      NOT NULL,
    DayName      VARCHAR(20)  NOT NULL,
    IsWeekend    BIT          NOT NULL,
    IsMonthEnd   BIT          NOT NULL
);
GO

DROP TABLE IF EXISTS dw.DimMetal;
CREATE TABLE dw.DimMetal (
    MetalKey          INT           NOT NULL,
    MetalCode         VARCHAR(4)    NOT NULL,
    MetalName         VARCHAR(50)   NOT NULL,
    Category          VARCHAR(30)   NOT NULL,
    LMELotSizeMT      INT           NOT NULL,
    Unit              VARCHAR(10)   NOT NULL,
    TypicalPremiumUSD DECIMAL(18,2) NOT NULL
);
GO

DROP TABLE IF EXISTS dw.DimCounterparty;
CREATE TABLE dw.DimCounterparty (
    CounterpartyKey  INT          NOT NULL,
    CounterpartyCode VARCHAR(20)  NOT NULL,   -- NOTE: has deliberate duplicates (legacy)
    CounterpartyName VARCHAR(150) NOT NULL,   -- NOTE: mixed casing / trailing spaces
    [Type]           VARCHAR(30)  NOT NULL,
    Country          VARCHAR(100) NOT NULL,
    Region           VARCHAR(30)  NOT NULL,
    CreditRating     VARCHAR(5)   NULL        -- NOTE: ~4% empty (legacy gaps)
);
GO

DROP TABLE IF EXISTS dw.DimLocation;
CREATE TABLE dw.DimLocation (
    LocationKey     INT          NOT NULL,
    LocationCode    VARCHAR(10)  NOT NULL,
    LocationName    VARCHAR(100) NOT NULL,
    City            VARCHAR(100) NOT NULL,
    Country         VARCHAR(100) NOT NULL,
    Region          VARCHAR(30)  NOT NULL,
    IsLMEWarehouse  BIT          NOT NULL
);
GO

DROP TABLE IF EXISTS dw.DimPort;
CREATE TABLE dw.DimPort (
    PortKey   INT          NOT NULL,
    PortCode  VARCHAR(10)  NOT NULL,
    PortName  VARCHAR(100) NOT NULL,
    Country   VARCHAR(100) NOT NULL,
    Region    VARCHAR(30)  NOT NULL
);
GO

DROP TABLE IF EXISTS dw.DimCurrency;
CREATE TABLE dw.DimCurrency (
    CurrencyKey  INT         NOT NULL,
    CurrencyCode VARCHAR(3)  NOT NULL,
    CurrencyName VARCHAR(50) NOT NULL
);
GO

DROP TABLE IF EXISTS dw.DimIncoterm;
CREATE TABLE dw.DimIncoterm (
    IncotermKey  INT         NOT NULL,
    IncotermCode VARCHAR(5)  NOT NULL,
    IncotermName VARCHAR(50) NOT NULL
);
GO

DROP TABLE IF EXISTS dw.DimTrader;
CREATE TABLE dw.DimTrader (
    TraderKey  INT          NOT NULL,
    TraderCode VARCHAR(10)  NOT NULL,
    TraderName VARCHAR(100) NOT NULL,
    Desk       VARCHAR(50)  NOT NULL,
    Book       VARCHAR(50)  NOT NULL,
    Region     VARCHAR(30)  NOT NULL
);
GO

DROP TABLE IF EXISTS dw.DimContract;
CREATE TABLE dw.DimContract (
    ContractKey    INT           NOT NULL,
    ContractNumber VARCHAR(20)   NOT NULL,
    PricingBasis   VARCHAR(50)   NOT NULL,
    PremiumUSD     DECIMAL(18,2) NOT NULL,
    ContractType   VARCHAR(20)   NOT NULL,
    StartDateKey   INT           NOT NULL,
    EndDateKey     INT           NOT NULL
);
GO
PRINT 'Dimension tables created.';
GO
