#!/usr/bin/env python3
"""
Generate a realistic *legacy* physical-metals-trading data warehouse as flat files
ready for BULK INSERT into SQL Server (database MetalsDW).

Design goals
------------
- Reproducible: fixed --seed.
- Scalable: facts are generated with vectorized numpy in chunks and streamed to
  disk, so `--scale large` (10M+ FactTrade rows) runs in bounded memory.
- Realistic: real LME metals, plausible price random-walks, physical-trade shape
  (buy/sell, quantity in metric tonnes, LME price + premium), shipments, daily
  inventory, market prices, FX, and P&L.
- Deliberately "legacy-messy": a controlled amount of mixed casing, trailing
  spaces, NULLs and a few duplicate codes in the DIMENSION text columns, so the
  Silver cleansing layer has something real to fix.

Output
------
Pipe-delimited (`|`) text files with a header row (BULK INSERT uses FIRSTROW=2),
written to --out (default ./out). One file per table, matching data/sql DDL.

Approximate row counts by --scale
---------------------------------
    small : 1 yr,  ~10k trades          (fast smoke test, seconds)
    demo  : 5 yr,  ~300k trades         (minutes)
    large : 11 yr, ~10M trades (+~4M shipments, ~0.5M inventory ...) (tens of min)

Runtime/size note for `large`: expect ~15M+ total rows and roughly 2-4 GB of
text across all files. Tune with --trades to override the FactTrade target.

Usage
-----
    python data/generate_metals_warehouse.py --scale small --out ./_smoke
    python data/generate_metals_warehouse.py --scale large --out ./out
"""
from __future__ import annotations

import argparse
import csv
import datetime as dt
import os
import sys
from dataclasses import dataclass

import numpy as np

try:
    from faker import Faker
except ImportError:  # pragma: no cover - Faker is only needed for dim names
    Faker = None

DELIM = "|"
DATE_START = dt.date(2015, 1, 1)

# ---------------------------------------------------------------------------
# Reference data (real-world metals-trading dimensions)
# ---------------------------------------------------------------------------

# (code, name, category, lme_lot_size_mt, unit, base_price_usd_per_mt, daily_vol)
METALS = [
    ("CU", "Copper", "Base Metal", 25, "MT", 8500.0, 0.014),
    ("AL", "Aluminium", "Base Metal", 25, "MT", 2300.0, 0.013),
    ("ZN", "Zinc", "Base Metal", 25, "MT", 2600.0, 0.016),
    ("NI", "Nickel", "Base Metal", 6, "MT", 18000.0, 0.022),
    ("PB", "Lead", "Base Metal", 25, "MT", 2100.0, 0.015),
    ("SN", "Tin", "Base Metal", 5, "MT", 27000.0, 0.020),
    ("CO", "Cobalt", "Battery Metal", 1, "MT", 33000.0, 0.025),
    ("AO", "Alumina", "Feedstock", 50, "MT", 350.0, 0.012),
    ("FE", "Iron Ore", "Bulk", 100, "MT", 110.0, 0.018),
]

# (code, name, region) — LME-approved warehouse locations / storage sites
LOCATIONS = [
    ("ROT", "Rotterdam", "Europe"), ("ANT", "Antwerp", "Europe"),
    ("SIN", "Singapore", "Asia"), ("BUS", "Busan", "Asia"),
    ("KLA", "Port Klang", "Asia"), ("BAL", "Baltimore", "Americas"),
    ("NOL", "New Orleans", "Americas"), ("DET", "Detroit", "Americas"),
    ("GEN", "Genoa", "Europe"), ("BCN", "Barcelona", "Europe"),
    ("JOH", "Johor", "Asia"), ("TRI", "Trieste", "Europe"),
    ("MOB", "Mobile", "Americas"), ("TOL", "Toledo", "Americas"),
    ("GWY", "Gwangyang", "Asia"),
]

# (unlocode, name, country, region)
PORTS = [
    ("NLRTM", "Rotterdam", "Netherlands", "Europe"),
    ("BEANR", "Antwerp", "Belgium", "Europe"),
    ("SGSIN", "Singapore", "Singapore", "Asia"),
    ("KRPUS", "Busan", "South Korea", "Asia"),
    ("MYPKG", "Port Klang", "Malaysia", "Asia"),
    ("USBAL", "Baltimore", "United States", "Americas"),
    ("USMSY", "New Orleans", "United States", "Americas"),
    ("CLANF", "Antofagasta", "Chile", "Americas"),
    ("PECLL", "Callao", "Peru", "Americas"),
    ("AUPKL", "Port Kembla", "Australia", "Oceania"),
    ("ZADUR", "Durban", "South Africa", "Africa"),
    ("CNSHA", "Shanghai", "China", "Asia"),
    ("JPYOK", "Yokohama", "Japan", "Asia"),
    ("ESVLC", "Valencia", "Spain", "Europe"),
    ("ITGOA", "Genoa", "Italy", "Europe"),
]

# (code, name)
CURRENCIES = [
    ("USD", "US Dollar"), ("EUR", "Euro"), ("GBP", "Pound Sterling"),
    ("JPY", "Japanese Yen"), ("CNY", "Chinese Yuan"), ("CLP", "Chilean Peso"),
    ("AUD", "Australian Dollar"), ("ZAR", "South African Rand"),
]
# Approx units of currency per 1 USD (for FX random-walk starting point)
FX_BASE = {"USD": 1.0, "EUR": 0.92, "GBP": 0.79, "JPY": 145.0,
           "CNY": 7.1, "CLP": 900.0, "AUD": 1.52, "ZAR": 18.5}

INCOTERMS = [
    ("FOB", "Free On Board"), ("CIF", "Cost Insurance and Freight"),
    ("CFR", "Cost and Freight"), ("DAP", "Delivered At Place"),
    ("EXW", "Ex Works"), ("DDP", "Delivered Duty Paid"),
    ("FCA", "Free Carrier"),
]

COUNTERPARTY_TYPES = ["Producer", "Smelter", "Trader", "End User", "Recycler"]
CREDIT_RATINGS = ["AAA", "AA", "A", "BBB", "BB", "B", "CCC"]
DESKS = ["Base Metals", "Battery Metals", "Bulk & Ferrous", "Concentrates"]
BOOKS = ["Physical", "Hedge", "Arbitrage"]
TRADE_STATUS = ["Confirmed", "Settled", "Invoiced", "Cancelled"]
SHIP_STATUS = ["Booked", "Loading", "In Transit", "Discharged", "Delivered"]


@dataclass
class Scale:
    years: int
    n_counterparties: int
    n_traders: int
    n_contracts: int
    n_trades: int


SCALES = {
    "small": Scale(years=1, n_counterparties=40, n_traders=15, n_contracts=200, n_trades=10_000),
    "demo": Scale(years=5, n_counterparties=150, n_traders=40, n_contracts=3_000, n_trades=300_000),
    "large": Scale(years=11, n_counterparties=400, n_traders=90, n_contracts=30_000, n_trades=10_000_000),
}


# ---------------------------------------------------------------------------
# Small helpers
# ---------------------------------------------------------------------------

def open_writer(path: str, header: list[str]):
    """Open a pipe-delimited file and write the header row."""
    f = open(path, "w", newline="", encoding="utf-8")
    w = csv.writer(f, delimiter=DELIM, lineterminator="\n")
    w.writerow(header)
    return f, w


def messy(s: str, rng: np.random.Generator, p_case: float = 0.06, p_space: float = 0.05) -> str:
    """Introduce controlled legacy dirtiness into a dimension text value."""
    if rng.random() < p_case:
        s = s.upper() if rng.random() < 0.5 else s.lower()
    if rng.random() < p_space:
        s = s + " " * int(rng.integers(1, 3))
    return s


def daterange_keys(start: dt.date, days: int) -> np.ndarray:
    """Return an int array of yyyymmdd DateKeys for `days` days from `start`."""
    base = np.array([start + dt.timedelta(days=int(i)) for i in range(days)])
    return np.array([d.year * 10000 + d.month * 100 + d.day for d in base], dtype=np.int64), base


# ---------------------------------------------------------------------------
# Dimension builders (small, held in memory)
# ---------------------------------------------------------------------------

def build_dim_date(out: str, start: dt.date, days: int):
    path = os.path.join(out, "DimDate.csv")
    f, w = open_writer(path, ["DateKey", "Date", "Year", "Quarter", "Month",
                              "MonthName", "Day", "DayOfWeek", "DayName",
                              "IsWeekend", "IsMonthEnd"])
    month_names = ["January", "February", "March", "April", "May", "June",
                   "July", "August", "September", "October", "November", "December"]
    day_names = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"]
    for i in range(days):
        d = start + dt.timedelta(days=i)
        nxt = d + dt.timedelta(days=1)
        w.writerow([d.year * 10000 + d.month * 100 + d.day, d.isoformat(), d.year,
                    (d.month - 1) // 3 + 1, d.month, month_names[d.month - 1], d.day,
                    d.weekday() + 1, day_names[d.weekday()],
                    1 if d.weekday() >= 5 else 0,
                    1 if nxt.month != d.month else 0])
    f.close()


def build_dim_metal(out: str):
    path = os.path.join(out, "DimMetal.csv")
    f, w = open_writer(path, ["MetalKey", "MetalCode", "MetalName", "Category",
                              "LMELotSizeMT", "Unit", "TypicalPremiumUSD"])
    for i, (code, name, cat, lot, unit, base, _vol) in enumerate(METALS, start=1):
        premium = round(base * 0.02, 2)
        w.writerow([i, code, name, cat, lot, unit, premium])
    f.close()


def build_dim_counterparty(out: str, n: int, fake, rng: np.random.Generator):
    path = os.path.join(out, "DimCounterparty.csv")
    f, w = open_writer(path, ["CounterpartyKey", "CounterpartyCode", "CounterpartyName",
                              "Type", "Country", "Region", "CreditRating"])
    regions = ["Europe", "Asia", "Americas", "Africa", "Oceania"]
    for i in range(1, n + 1):
        name = fake.company() if fake else f"Metals Trading Co {i}"
        code = f"CP{i:05d}"
        # a few deliberate duplicate codes (legacy data-entry error)
        if rng.random() < 0.01 and i > 1:
            code = f"CP{i-1:05d}"
        ctype = COUNTERPARTY_TYPES[int(rng.integers(0, len(COUNTERPARTY_TYPES)))]
        region = regions[int(rng.integers(0, len(regions)))]
        country = fake.country() if fake else region
        # ~4% NULL credit rating (legacy gaps)
        rating = "" if rng.random() < 0.04 else CREDIT_RATINGS[int(rng.integers(0, len(CREDIT_RATINGS)))]
        w.writerow([i, code, messy(name, rng), ctype, messy(country, rng), region, rating])
    f.close()


def build_dim_location(out: str, rng: np.random.Generator):
    path = os.path.join(out, "DimLocation.csv")
    f, w = open_writer(path, ["LocationKey", "LocationCode", "LocationName",
                              "City", "Country", "Region", "IsLMEWarehouse"])
    for i, (code, city, region) in enumerate(LOCATIONS, start=1):
        w.writerow([i, code, f"{city} Warehouse", messy(city, rng), region, region, 1])
    f.close()
    return len(LOCATIONS)


def build_dim_port(out: str):
    path = os.path.join(out, "DimPort.csv")
    f, w = open_writer(path, ["PortKey", "PortCode", "PortName", "Country", "Region"])
    for i, (code, name, country, region) in enumerate(PORTS, start=1):
        w.writerow([i, code, name, country, region])
    f.close()
    return len(PORTS)


def build_dim_currency(out: str):
    path = os.path.join(out, "DimCurrency.csv")
    f, w = open_writer(path, ["CurrencyKey", "CurrencyCode", "CurrencyName"])
    for i, (code, name) in enumerate(CURRENCIES, start=1):
        w.writerow([i, code, name])
    f.close()
    return len(CURRENCIES)


def build_dim_incoterm(out: str):
    path = os.path.join(out, "DimIncoterm.csv")
    f, w = open_writer(path, ["IncotermKey", "IncotermCode", "IncotermName"])
    for i, (code, name) in enumerate(INCOTERMS, start=1):
        w.writerow([i, code, name])
    f.close()
    return len(INCOTERMS)


def build_dim_trader(out: str, n: int, fake, rng: np.random.Generator):
    path = os.path.join(out, "DimTrader.csv")
    f, w = open_writer(path, ["TraderKey", "TraderCode", "TraderName", "Desk", "Book", "Region"])
    regions = ["Europe", "Asia", "Americas"]
    for i in range(1, n + 1):
        name = fake.name() if fake else f"Trader {i}"
        w.writerow([i, f"TR{i:04d}", name,
                    DESKS[int(rng.integers(0, len(DESKS)))],
                    BOOKS[int(rng.integers(0, len(BOOKS)))],
                    regions[int(rng.integers(0, len(regions)))]])
    f.close()


def build_dim_contract(out: str, n: int, days: int, rng: np.random.Generator):
    path = os.path.join(out, "DimContract.csv")
    f, w = open_writer(path, ["ContractKey", "ContractNumber", "PricingBasis",
                              "PremiumUSD", "ContractType", "StartDateKey", "EndDateKey"])
    for i in range(1, n + 1):
        start_off = int(rng.integers(0, max(1, days - 60)))
        length = int(rng.integers(30, 365))
        sd = DATE_START + dt.timedelta(days=start_off)
        ed = sd + dt.timedelta(days=length)
        basis = "LME Cash + Premium" if rng.random() < 0.7 else "LME 3M + Premium"
        ctype = "Spot" if rng.random() < 0.5 else "Forward"
        w.writerow([i, f"CTR-{i:06d}", basis, round(float(rng.uniform(20, 400)), 2), ctype,
                    sd.year * 10000 + sd.month * 100 + sd.day,
                    ed.year * 10000 + ed.month * 100 + ed.day])
    f.close()


# ---------------------------------------------------------------------------
# Market price + FX series (needed by facts) — daily random walks
# ---------------------------------------------------------------------------

def build_market_and_fx(out: str, date_keys: np.ndarray, rng: np.random.Generator):
    """Write FactMarketPrice and FactFxRate; return per-metal cash-price matrix
    (n_metals x n_days) so trades can be priced consistently."""
    n_days = len(date_keys)
    n_metals = len(METALS)

    # metal cash-price random walks
    cash = np.zeros((n_metals, n_days), dtype=np.float64)
    for m, (_c, _n, _cat, _lot, _u, base, vol) in enumerate(METALS):
        shocks = rng.normal(0.0, vol, size=n_days)
        series = base * np.exp(np.cumsum(shocks) - 0.5 * vol * vol * np.arange(n_days))
        cash[m] = np.maximum(series, base * 0.3)  # floor
    three_m = cash * (1.0 + rng.uniform(-0.01, 0.03, size=(n_metals, n_days)))

    pf, pw = open_writer(os.path.join(out, "FactMarketPrice.csv"),
                         ["PriceKey", "DateKey", "MetalKey", "CashPriceUSD", "ThreeMonthPriceUSD"])
    pk = 0
    for m in range(n_metals):
        for d in range(n_days):
            pk += 1
            pw.writerow([pk, int(date_keys[d]), m + 1,
                         round(float(cash[m, d]), 2), round(float(three_m[m, d]), 2)])
    pf.close()

    # FX random walks
    ff, fw = open_writer(os.path.join(out, "FactFxRate.csv"),
                         ["FxKey", "DateKey", "CurrencyKey", "RateToUSD"])
    fk = 0
    for c, (code, _name) in enumerate(CURRENCIES):
        base = FX_BASE[code]
        vol = 0.0 if code == "USD" else 0.006
        shocks = rng.normal(0.0, vol, size=n_days)
        series = base * np.exp(np.cumsum(shocks))
        for d in range(n_days):
            fk += 1
            fw.writerow([fk, int(date_keys[d]), c + 1, round(float(series[d]), 6)])
    ff.close()
    return cash


# ---------------------------------------------------------------------------
# FactTrade (the big one) — vectorized, chunked
# ---------------------------------------------------------------------------

def build_fact_trade(out: str, s: Scale, date_keys: np.ndarray, cash: np.ndarray,
                     n_ports: int, n_curr: int, n_inco: int, rng: np.random.Generator,
                     chunk: int = 500_000) -> int:
    n_days = len(date_keys)
    n_metals = len(METALS)
    path = os.path.join(out, "FactTrade.csv")
    f, w = open_writer(path, ["TradeKey", "TradeDateKey", "MetalKey", "CounterpartyKey",
                              "TraderKey", "ContractKey", "IncotermKey", "LoadPortKey",
                              "DischargePortKey", "CurrencyKey", "BuySell", "QuantityMT",
                              "PriceUSDPerMT", "LMEPriceUSDPerMT", "PremiumUSDPerMT",
                              "TradeValueUSD", "Status"])
    written = 0
    key = 0
    remaining = s.n_trades
    while remaining > 0:
        n = min(chunk, remaining)
        day_idx = rng.integers(0, n_days, size=n)
        metal_idx = rng.integers(0, n_metals, size=n)
        lme = cash[metal_idx, day_idx]
        premium = rng.uniform(20, 400, size=n)
        buysell = rng.integers(0, 2, size=n)  # 0 buy, 1 sell
        price = lme + premium + rng.normal(0, lme * 0.005, size=n)
        # quantity: lots of a plausible size, occasional large parcels
        qty = np.round(rng.gamma(2.0, 250.0, size=n) + 25.0, 2)
        value = np.round(price * qty, 2)
        date_key_col = date_keys[day_idx]
        cp = rng.integers(1, s.n_counterparties + 1, size=n)
        tr = rng.integers(1, s.n_traders + 1, size=n)
        ctr = rng.integers(1, s.n_contracts + 1, size=n)
        inco = rng.integers(1, n_inco + 1, size=n)
        lport = rng.integers(1, n_ports + 1, size=n)
        dport = rng.integers(1, n_ports + 1, size=n)
        curr = rng.integers(1, n_curr + 1, size=n)
        status_idx = rng.integers(0, len(TRADE_STATUS), size=n)
        # ~1% NULL status (legacy)
        null_status = rng.random(n) < 0.01
        for i in range(n):
            key += 1
            st = "" if null_status[i] else TRADE_STATUS[status_idx[i]]
            w.writerow([key, int(date_key_col[i]), int(metal_idx[i]) + 1, int(cp[i]),
                        int(tr[i]), int(ctr[i]), int(inco[i]), int(lport[i]), int(dport[i]),
                        int(curr[i]), "B" if buysell[i] == 0 else "S",
                        float(qty[i]), round(float(price[i]), 2), round(float(lme[i]), 2),
                        round(float(premium[i]), 2), float(value[i]), st])
        written += n
        remaining -= n
    f.close()
    return written


# ---------------------------------------------------------------------------
# FactShipment — a subset of trades that physically ship
# ---------------------------------------------------------------------------

def build_fact_shipment(out: str, n_trades: int, date_keys: np.ndarray, n_ports: int,
                        rng: np.random.Generator, ship_rate: float = 0.4,
                        chunk: int = 500_000) -> int:
    n_days = len(date_keys)
    vessels = [f"MV {name}" for name in
               ["Aurora", "Pioneer", "Meridian", "Falcon", "Odyssey", "Titan",
                "Horizon", "Voyager", "Endeavour", "Sentinel", "Atlas", "Corvus"]]
    path = os.path.join(out, "FactShipment.csv")
    f, w = open_writer(path, ["ShipmentKey", "TradeKey", "ShipDateKey", "ArrivalDateKey",
                              "LoadPortKey", "DischargePortKey", "Vessel", "QuantityMT", "Status"])
    n_ship = int(n_trades * ship_rate)
    written = 0
    key = 0
    remaining = n_ship
    # sample distinct trade keys to ship
    while remaining > 0:
        n = min(chunk, remaining)
        trade_keys = rng.integers(1, n_trades + 1, size=n)
        ship_day = rng.integers(0, n_days, size=n)
        transit = rng.integers(5, 45, size=n)
        arrive_day = np.minimum(ship_day + transit, n_days - 1)
        lport = rng.integers(1, n_ports + 1, size=n)
        dport = rng.integers(1, n_ports + 1, size=n)
        qty = np.round(rng.gamma(2.0, 250.0, size=n) + 25.0, 2)
        vidx = rng.integers(0, len(vessels), size=n)
        sidx = rng.integers(0, len(SHIP_STATUS), size=n)
        for i in range(n):
            key += 1
            w.writerow([key, int(trade_keys[i]), int(date_keys[ship_day[i]]),
                        int(date_keys[arrive_day[i]]), int(lport[i]), int(dport[i]),
                        vessels[vidx[i]], float(qty[i]), SHIP_STATUS[sidx[i]]])
        written += n
        remaining -= n
    f.close()
    return written


# ---------------------------------------------------------------------------
# FactInventory — daily stock by metal x location (sampled to keep it bounded)
# ---------------------------------------------------------------------------

def build_fact_inventory(out: str, date_keys: np.ndarray, n_locations: int,
                         cash: np.ndarray, rng: np.random.Generator,
                         sample_days: int | None = None) -> int:
    n_days = len(date_keys)
    n_metals = len(METALS)
    # snapshot weekly to keep volume sensible even at large scale
    step = 7
    day_indices = list(range(0, n_days, step))
    path = os.path.join(out, "FactInventory.csv")
    f, w = open_writer(path, ["InventoryKey", "DateKey", "MetalKey", "LocationKey",
                              "QuantityMT", "ValueUSD"])
    key = 0
    # persistent stock level per (metal, location) doing a slow random walk
    level = rng.uniform(500, 20000, size=(n_metals, n_locations))
    for d in day_indices:
        drift = rng.normal(0, 0.03, size=(n_metals, n_locations))
        level = np.maximum(level * (1.0 + drift), 0.0)
        for m in range(n_metals):
            price = cash[m, d]
            for loc in range(n_locations):
                key += 1
                q = round(float(level[m, loc]), 2)
                w.writerow([key, int(date_keys[d]), m + 1, loc + 1, q,
                            round(q * float(price), 2)])
    f.close()
    return key


# ---------------------------------------------------------------------------
# FactPnL — daily realized/unrealized by metal x trader (sampled)
# ---------------------------------------------------------------------------

def build_fact_pnl(out: str, date_keys: np.ndarray, n_traders: int,
                   rng: np.random.Generator) -> int:
    n_days = len(date_keys)
    n_metals = len(METALS)
    step = 7  # weekly P&L snapshot
    day_indices = list(range(0, n_days, step))
    path = os.path.join(out, "FactPnL.csv")
    f, w = open_writer(path, ["PnLKey", "DateKey", "MetalKey", "TraderKey",
                              "RealizedPnLUSD", "UnrealizedPnLUSD", "MTMValueUSD"])
    key = 0
    # cap traders sampled per snapshot to keep volume bounded
    traders_per = min(n_traders, 30)
    for d in day_indices:
        for m in range(n_metals):
            trs = rng.choice(np.arange(1, n_traders + 1), size=traders_per, replace=False)
            for t in trs:
                key += 1
                realized = round(float(rng.normal(0, 250000)), 2)
                unrealized = round(float(rng.normal(0, 400000)), 2)
                mtm = round(realized + unrealized, 2)
                w.writerow([key, int(date_keys[d]), m + 1, int(t), realized, unrealized, mtm])
    f.close()
    return key


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main(argv=None):
    p = argparse.ArgumentParser(description="Generate the MetalsDW legacy warehouse dataset.")
    p.add_argument("--scale", choices=list(SCALES), default="demo")
    p.add_argument("--out", default="./out")
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--trades", type=int, default=None,
                   help="Override FactTrade target row count.")
    args = p.parse_args(argv)

    s = SCALES[args.scale]
    if args.trades is not None:
        s = Scale(s.years, s.n_counterparties, s.n_traders, s.n_contracts, args.trades)

    os.makedirs(args.out, exist_ok=True)
    rng = np.random.default_rng(args.seed)
    fake = None
    if Faker is not None:
        fake = Faker()
        Faker.seed(args.seed)

    days = s.years * 365
    date_keys, _dates = daterange_keys(DATE_START, days)

    print(f"[generate] scale={args.scale} years={s.years} days={days} "
          f"trades={s.n_trades:,} out={args.out}")

    print("[generate] dimensions ...")
    build_dim_date(args.out, DATE_START, days)
    build_dim_metal(args.out)
    build_dim_counterparty(args.out, s.n_counterparties, fake, rng)
    n_loc = build_dim_location(args.out, rng)
    n_port = build_dim_port(args.out)
    n_curr = build_dim_currency(args.out)
    n_inco = build_dim_incoterm(args.out)
    build_dim_trader(args.out, s.n_traders, fake, rng)
    build_dim_contract(args.out, s.n_contracts, days, rng)

    print("[generate] market prices + fx ...")
    cash = build_market_and_fx(args.out, date_keys, rng)

    print("[generate] FactTrade ...")
    n_trades = build_fact_trade(args.out, s, date_keys, cash, n_port, n_curr, n_inco, rng)
    print(f"           FactTrade rows: {n_trades:,}")

    print("[generate] FactShipment ...")
    n_ship = build_fact_shipment(args.out, n_trades, date_keys, n_port, rng)
    print(f"           FactShipment rows: {n_ship:,}")

    print("[generate] FactInventory ...")
    n_inv = build_fact_inventory(args.out, date_keys, n_loc, cash, rng)
    print(f"           FactInventory rows: {n_inv:,}")

    print("[generate] FactPnL ...")
    n_pnl = build_fact_pnl(args.out, date_keys, s.n_traders, rng)
    print(f"           FactPnL rows: {n_pnl:,}")

    total = n_trades + n_ship + n_inv + n_pnl
    print(f"[generate] done. approx fact rows: {total:,}. Files in: {os.path.abspath(args.out)}")


if __name__ == "__main__":
    sys.exit(main())
