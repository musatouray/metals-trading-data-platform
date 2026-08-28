# 00 — Architecture & JD Map

## Objective

Give you the mental model for the whole platform before you build it, and map **every requirement in the Senior Data Engineer – Microsoft Fabric job description** to the concrete artifact in this repo that demonstrates it. Read this once, then work through the numbered guides.

---

## The business scenario

You are modernising the data platform for a **physical metals trading** business. The firm buys and sells physical metal (copper, aluminium, zinc, nickel, lead, tin, plus cobalt/alumina/iron ore), moves it by vessel between ports, stores it in LME-approved warehouses, and manages price and FX risk. The legacy analytics run on an **on-premises SQL Server data warehouse** (`MetalsDW`). The mandate: migrate to a **Microsoft Fabric Lakehouse** and enable self-service reporting and AI-assisted analytics — without losing the trading, risk, and logistics reporting the desk depends on.

This mirrors the JD exactly: *"migrate from our SQL-based data warehouse to a Microsoft Fabric Lakehouse … to support reporting and analytics for our physical metals trading operations."*

---

## Architecture at a glance

The platform is a **medallion architecture** (Bronze → Silver → Gold) in OneLake, with a **Fabric Warehouse** as the gold serving layer, a **Direct Lake semantic model**, and Power BI + a Data Agent on top.

```
SQL Server (MetalsDW)                         Azure
  │  on-prem data gateway                       │ ADLS Gen2 (market data)
  ▼  Data Factory Copy (incremental,            │
     partitioned)                               │ OneLake Shortcut (no copy)
┌───────────────────────── Fabric — OneLake ─────────────────────────┐
│  Lakehouse lh_metals                                               │
│    bronze  ──PySpark/Spark SQL notebooks──▶  silver  ◀── Dataflow  │
│    (raw Delta)         (cleanse, conform, DQ)  (curated)    Gen2   │
│                                                   │  COPY INTO      │
│                                                   ▼                 │
│  Warehouse wh_metals — gold star schema (dims + facts, surrogate    │
│    keys, views, load procs)                                        │
│                                                   │                 │
│  Direct Lake semantic model sm_metals ──▶ Power BI reports (RLS)    │
│                                        └─▶ Fabric Data Agent (NL)   │
└────────────────────────────────────────────────────────────────────┘
```

### Why these choices

- **Medallion (Bronze/Silver/Gold).** Raw fidelity in Bronze (replay/audit), business rules and quality in Silver, analytics-ready dimensional model in Gold. This is the industry-standard Lakehouse pattern and the cleanest story to tell.
- **One schema-enabled lakehouse (`lh_metals`) with `bronze` and `silver` schemas**, rather than three separate lakehouses. Trade-off: a single lakehouse means one SQL analytics endpoint, simpler shortcuts, and less workspace clutter; separate lakehouses would give harder security boundaries between layers but add friction. For a single-team analytics platform, one schema-enabled lakehouse is the right call. (If you needed layer-level isolation for different owners, you'd split them — mention this trade-off in the interview.)
- **Gold in a Warehouse (`wh_metals`), not just a lakehouse Gold schema.** The Warehouse gives full T-SQL DML (`COPY INTO`, `MERGE`, stored procedures, multi-table transactions) that analysts and downstream tools expect, and a first-class star schema with surrogate keys. It also lets us demonstrate the **`COPY INTO`** ingestion pattern.
- **Direct Lake semantic model.** Reads Delta/Parquet directly from OneLake — Import-level performance without a refresh/import step, DirectQuery-level freshness without the query penalty. This is Fabric's headline analytics capability and the single best thing to be able to speak to.

---

## JD requirement → artifact map

Use this table to walk an interviewer from any JD bullet straight to something you built.

### Platform development & operations

| JD requirement | Demonstrated by | Guide |
|---|---|---|
| Enterprise solutions on Fabric, OneLake, Lakehouse | Whole platform; `lh_metals` schema-enabled lakehouse | [00](00-architecture-and-jd-map.md), [02](02-workspace-and-cli-setup.md) |
| Scalable pipelines with Fabric Data Factory | `pl_migrate_onprem` copy pipeline + `pl_orchestrate_medallion` | [03](03-migration-datafactory-gateway.md), [06](06-warehouse-star-schema.md) |
| PySpark & Spark SQL | `nb_bronze_to_silver`, `nb_silver_quality` notebooks | [04](04-medallion-notebooks.md) |
| Transformations & models optimised with columnar formats (Parquet) | Delta/Parquet everywhere; V-Order; columnstore on source | [01](01-environment-and-dataset.md), [04](04-medallion-notebooks.md) |
| Near real-time streaming, schema evolution, serialization | Schema evolution in Silver notebook; Eventstream (stretch) | [04](04-medallion-notebooks.md), [10](10-realtime-streaming.md) |
| Row-Level Security & enterprise security | RLS roles by desk/region on `sm_metals`; workspace roles | [07](07-semantic-model-and-rls.md) |
| Deployment across Dev/Test/Prod using Workspaces | Deployment pipeline `Metals-Dev/Test/Prod` | [11](11-devops-deployment-monitoring.md) |
| Observability, reliability, cost-efficiency | Monitoring hub, Capacity Metrics app, DQ table | [04](04-medallion-notebooks.md), [11](11-devops-deployment-monitoring.md) |
| Integrate Fabric with Power BI | Direct Lake model → self-service reports | [07](07-semantic-model-and-rls.md), [08](08-powerbi-selfservice.md) |

### Required & preferred qualifications

| JD requirement | Demonstrated by | Guide |
|---|---|---|
| Enterprise data ontology / metadata for AI ingestion | Conformed dims, descriptions, Data Agent grounding | [09](09-fabric-data-agent.md), [00](00-architecture-and-jd-map.md) |
| Modern formats & serialization (Parquet, Delta Lake) | Delta tables, V-Order, partitioning | [04](04-medallion-notebooks.md) |
| PySpark, Spark SQL, orchestration frameworks | Notebooks + Data Factory orchestration pipeline | [04](04-medallion-notebooks.md), [06](06-warehouse-star-schema.md) |
| Microsoft Fabric, OneLake, Azure data services | End-to-end; ADLS Gen2 shortcut | [05](05-ingestion-dataflow-shortcuts.md) |
| Scalable pipelines / cloud data solutions | Incremental + partitioned copy at 10M+ rows | [03](03-migration-datafactory-gateway.md) |
| Enterprise security, DevOps, deployment pipelines | RLS + deployment pipelines + git integration | [07](07-semantic-model-and-rls.md), [11](11-devops-deployment-monitoring.md) |
| Data warehouse migration & modernization | The entire project | all |
| Power BI development & semantic modeling | `sm_metals` + reports | [07](07-semantic-model-and-rls.md), [08](08-powerbi-selfservice.md) |
| Commodities / physical trading domain | Metals-trading data model & measures | [01](01-environment-and-dataset.md), [07](07-semantic-model-and-rls.md) |
| Storage & querying of unstructured data | ADLS shortcut + lakehouse files | [05](05-ingestion-dataflow-shortcuts.md) |
| AI platforms for research & coding (Claude Code, etc.) | This project itself was scaffolded with Claude Code | [12](12-interview-prep.md) |

---

## Build order & priority

**CORE (build this week):** 01 → 02 → 03 → 04 → 05 → 06 → 07 → 08. That is a complete, demoable end-to-end platform: legacy DB → migrated → cleansed → warehoused → modelled → reported.

**STRETCH (build if time allows, otherwise be ready to talk to it):** 09 Data Agent, 10 streaming, 11 DevOps.

Each CORE guide ends at a **working, verifiable checkpoint**, so even a partial build is demoable.

## Verification checkpoint

- You can explain, in two minutes, the path a single trade row takes from `MetalsDW.FactTrade` to a Power BI visual.
- You can name which artifact satisfies any JD bullet an interviewer points at.

## Interview talking points

- **"Why medallion and not load straight to a warehouse?"** Bronze preserves raw source for replay and audit; Silver is where legacy data-quality problems are fixed once, centrally; Gold is the clean dimensional contract for reporting. It also isolates change — a source schema change is absorbed in Bronze/Silver without breaking Gold consumers.
- **"Lakehouse or warehouse for Gold?"** Warehouse — I wanted full T-SQL DML and a first-class star schema with surrogate keys, plus `COPY INTO` for set-based loads. Direct Lake means I still get import-speed reporting on top.
- **"One lakehouse or many?"** One schema-enabled lakehouse for a single team: one SQL endpoint, simpler shortcuts. I'd split by layer only if different teams owned different layers.
