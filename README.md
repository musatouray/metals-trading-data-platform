# Metals-Trading Data Platform on Microsoft Fabric

A complete, reproducible reference project that **migrates a legacy on-premises SQL Server data warehouse into a Microsoft Fabric Lakehouse** and serves self-service analytics for a **physical metals trading** business (Traxys-style: copper, aluminium, zinc, nickel, lead, tin…).

It is built as a series of **numbered, self-contained implementation guides** in [`docs/`](docs/), each with copy-paste code and a verification checkpoint. Work through them in order. Every Fabric ingestion and analytics pattern called for in a Senior Data Engineer – Microsoft Fabric role is demonstrated end-to-end.

> **Source → target:** local SQL Server (`MetalsDW`) + on-premises data gateway  →  Fabric trial (F64), OneLake, Lakehouse, Warehouse, Direct Lake semantic model, Power BI.

---

## Architecture

```mermaid
flowchart LR
    subgraph OnPrem["On-premises"]
        SQL[("SQL Server\nMetalsDW\n(legacy warehouse)")]
        GW["On-prem\ndata gateway"]
        SQL --- GW
    end

    subgraph ADLS["Azure"]
        ADLSG2[("ADLS Gen2\nmarket data")]
    end

    subgraph Fabric["Microsoft Fabric — OneLake"]
        subgraph LH["Lakehouse lh_metals"]
            BRONZE["bronze\n(raw Delta)"]
            SILVER["silver\n(cleansed / conformed)"]
            SC["Shortcut → ADLS"]
        end
        WH[("Warehouse wh_metals\nGold star schema")]
        SM["Direct Lake\nsemantic model"]
        PBI["Power BI\nreports (RLS)"]
        AGENT["Data Agent\n(NL analytics)"]
    end

    GW -->|"Data Factory Copy\n(incremental, partitioned)"| BRONZE
    ADLSG2 -.->|OneLake Shortcut| SC
    BRONZE -->|"PySpark / Spark SQL\nnotebooks"| SILVER
    SC --> SILVER
    ADLSG2 -->|"Dataflow Gen2\n(reference data)"| SILVER
    SILVER -->|"COPY INTO / pipeline"| WH
    WH --> SM --> PBI
    SM --> AGENT
```

Data lands in **Bronze** via a gateway Copy pipeline, is cleansed and conformed in **Silver** with PySpark notebooks, is loaded into a **Gold star schema** in the Warehouse via `COPY INTO`, and is exposed through a **Direct Lake** semantic model to Power BI and a Fabric Data Agent. Reference/market data arrives via a **Dataflow Gen2** and an **ADLS OneLake Shortcut**.

## The five ingestion patterns (all demonstrated)

| Pattern | Where | Guide |
|---|---|---|
| Data Factory **Copy pipeline** (gateway, incremental) | SQL Server → Bronze | [03](docs/03-migration-datafactory-gateway.md) |
| **Notebooks** (PySpark / Spark SQL) | Bronze → Silver | [04](docs/04-medallion-notebooks.md) |
| **Dataflow Gen2** (Power Query) | reference data → Silver | [05](docs/05-ingestion-dataflow-shortcuts.md) |
| **OneLake Shortcut** (ADLS Gen2) | market data (no copy) | [05](docs/05-ingestion-dataflow-shortcuts.md) |
| **COPY INTO** (T-SQL) | Silver → Warehouse Gold | [06](docs/06-warehouse-star-schema.md) |

---

## Phases

| # | Guide | Scope |
|---|---|---|
| 00 | [Architecture & JD map](docs/00-architecture-and-jd-map.md) | Read first |
| 01 | [Environment & dataset](docs/01-environment-and-dataset.md) | **CORE** |
| 02 | [Workspace & CLI setup](docs/02-workspace-and-cli-setup.md) | **CORE** |
| 03 | [Migration: Data Factory + gateway → Bronze](docs/03-migration-datafactory-gateway.md) | **CORE** |
| 04 | [Medallion notebooks (Bronze → Silver)](docs/04-medallion-notebooks.md) | **CORE** |
| 05 | [Dataflow Gen2 + Shortcuts + COPY INTO](docs/05-ingestion-dataflow-shortcuts.md) | **CORE** |
| 06 | [Warehouse star schema + COPY INTO](docs/06-warehouse-star-schema.md) | **CORE** |
| 07 | [Semantic model + RLS](docs/07-semantic-model-and-rls.md) | **CORE** |
| 08 | [Power BI self-service](docs/08-powerbi-selfservice.md) | **CORE** |
| 09 | [Fabric Data Agent](docs/09-fabric-data-agent.md) | Stretch |
| 10 | [Real-time streaming](docs/10-realtime-streaming.md) | Stretch |
| 11 | [DevOps: deployment pipelines & monitoring](docs/11-devops-deployment-monitoring.md) | Stretch |
| 12 | [Interview prep](docs/12-interview-prep.md) | Enablement |

## Quick start

1. Install prerequisites and generate + load the dataset — [docs/01](docs/01-environment-and-dataset.md).
2. Create the Fabric workspace and items — [docs/02](docs/02-workspace-and-cli-setup.md).
3. Work through phases 03 → 08 in order. Each ends with a verification checkpoint.

## Repository layout

```
docs/        numbered implementation guides (start at 00)
data/        dataset generator + SQL Server DDL / bulk-load scripts
fabric/      artifacts: cli, notebooks, pipelines, dataflows, warehouse, semantic-model, powerbi
```

## Naming conventions (used consistently throughout)

| Thing | Name |
|---|---|
| Source database | `MetalsDW` (local SQL Server) |
| Workspaces | `Metals-Dev`, `Metals-Test`, `Metals-Prod` |
| Lakehouse | `lh_metals` (schema-enabled: `bronze`, `silver`) |
| Warehouse | `wh_metals` (schema `gold`) |
| Semantic model | `sm_metals` |
