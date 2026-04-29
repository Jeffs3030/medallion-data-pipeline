# Medallion Data Pipeline: Azure SQL to Databricks Delta Lake

![Databricks](https://img.shields.io/badge/Databricks-Delta%20Lake-red)
![Azure](https://img.shields.io/badge/Azure-SQL%20%7C%20Key%20Vault-blue)
![Python](https://img.shields.io/badge/Python-3.10%2B-green)
![Architecture](https://img.shields.io/badge/Architecture-Medallion-orange)
![CI](https://img.shields.io/badge/CI-GitHub%20Actions-lightgrey)
![Status](https://img.shields.io/badge/Status-Production%20Template-brightgreen)

A production-ready, metadata-driven data pipeline using **Azure SQL Server**, **Azure Databricks**, and **Delta Lake**. The project follows the **Medallion Architecture** pattern: Bronze for raw ingestion, Silver for standardized/enriched data, and Gold for curated analytics outputs.

---

## Table of Contents

- [Architecture](#architecture)
- [Repository Structure](#repository-structure)
- [Pipeline Layers](#pipeline-layers)
- [Quick Start](#quick-start)
- [Configuration](#configuration)
- [CI/CD](#cicd)
- [Testing](#testing)
- [Production Hardening Roadmap](#production-hardening-roadmap)

---

## Architecture

### High-Level Flow

```mermaid
flowchart LR
    A[(Azure SQL Server)] -->|JDBC| B[Bronze Delta Tables]
    B --> C[Silver Delta Tables]
    C --> D[Gold Analytics Tables]
    D --> E[BI / Reporting / ML / Search]
```

### Detailed Pipeline Flow

```mermaid
flowchart TD
    subgraph Source[Source Systems]
        SQL[(Azure SQL Server)]
        META[(ingestion_jobs metadata table)]
    end

    subgraph Databricks[Azure Databricks]
        BRONZE[Bronze Layer<br/>Raw Delta Tables]
        SILVER[Silver Layer<br/>Standardized + Enriched]
        GOLD[Gold Layer<br/>Analytics Ready]
    end

    subgraph Ops[Operations]
        LOGS[Structured Logging]
        TESTS[Data Quality Tests]
        CICD[GitHub Actions CI/CD]
    end

    SQL --> BRONZE
    META --> BRONZE
    BRONZE --> SILVER
    SILVER --> GOLD
    BRONZE -.-> LOGS
    SILVER -.-> TESTS
    CICD -. deploy .-> Databricks
```

### Medallion Layer Responsibilities

```mermaid
graph TB
    B[Bronze<br/>Raw ingestion<br/>Full fidelity<br/>Minimal transformation]
    S[Silver<br/>Standardized data<br/>Audit metadata<br/>Idempotent merge-ready]
    G[Gold<br/>Business metrics<br/>Denormalized views<br/>Exception reporting]

    B --> S --> G
```

---

## Repository Structure

```text
.
├── README.md
├── pyproject.toml
├── .gitignore
├── config/
│   └── config.example.yaml
├── docs/
│   └── sql/
│       └── ingestion_jobs_ddl.sql
├── notebooks/
│   ├── create_bronze_tables.py
│   ├── create_silver_tables.py
│   ├── create_gold_tables.py
│   └── ingestion_pipeline_process.py
├── scripts/
│   └── deploy_databricks.sh
├── src/
│   └── medallion_pipeline/
│       ├── __init__.py
│       ├── bronze.py
│       ├── config.py
│       ├── gold.py
│       ├── logging_utils.py
│       ├── pipeline.py
│       ├── silver.py
│       └── spark_utils.py
├── tests/
│   ├── test_config.py
│   └── test_sql_generation.py
└── .github/
    └── workflows/
        └── ci.yml
```

---

## Pipeline Layers

## Bronze Layer

The Bronze layer loads source tables from Azure SQL into Delta tables with minimal transformation.

**Key capabilities**

- Reads ingestion metadata from `ingestion_jobs`
- Creates destination schemas automatically
- Writes source tables into Delta format
- Uses Databricks secrets for credentials

```python
from medallion_pipeline.bronze import BronzeIngestion

BronzeIngestion(spark, config).run()
```

---

## Silver Layer

The Silver layer standardizes Bronze data and adds common metadata columns.

**Standard metadata columns**

| Column | Purpose |
|---|---|
| `creation_date` | Timestamp when the Silver record was generated |
| `source_name` | Source system identifier |
| `uuid` | Unique record identifier |

```python
from medallion_pipeline.silver import SilverTransformer

SilverTransformer(spark, config).run()
```

---

## Gold Layer

The Gold layer creates analytics-ready datasets.

| Gold Table | Description |
|---|---|
| `edt.salary_region_gold` | Salary metrics by region |
| `edt.employee_merged_gold` | Denormalized employee, manager, department, and location view |
| `edt.employee_salary_exception_gold` | Employees outside expected salary ranges |
| `edt.employee_hire_date_years_gold` | Hiring trend by year |
| `edt.employee_dependents_gold` | Dependent count by employee |

```python
from medallion_pipeline.gold import GoldTransformer

GoldTransformer(spark, config).run()
```

---

## Quick Start

### 1. Clone the repository

```bash
git clone https://github.com/YOUR_ORG/medallion-data-pipeline.git
cd medallion-data-pipeline
```

### 2. Create your config

```bash
cp config/config.example.yaml config/config.yaml
```

Update values for your environment.

### 3. Configure Databricks secret scope

Expected secret reference:

```python
dbutils.secrets.get(scope="kv-edt-scope", key="sql-pass")
```

### 4. Run the pipeline in Databricks

```python
from medallion_pipeline.pipeline import MedallionPipeline

pipeline = MedallionPipeline(spark=spark, dbutils=dbutils)
pipeline.run_all()
```

Or run the notebook orchestrator:

```python
dbutils.notebook.run("notebooks/ingestion_pipeline_process", 200)
```

---

## Configuration

See [`config/config.example.yaml`](config/config.example.yaml).

```yaml
environment: dev

source:
  jdbc_url: jdbc:sqlserver://source-edt.database.windows.net:1433;database=Source-EDT
  driver: com.microsoft.sqlserver.jdbc.SQLServerDriver
  user: EDT-Admin
  password_secret_scope: kv-edt-scope
  password_secret_key: sql-pass
  ingestion_job_table: ingestion_jobs

target:
  default_schema: edt
  bronze_suffix: bronze
  silver_suffix: silver
  gold_suffix: gold

app:
  id: edt_app
  version: 1
  source_name: standard_source
```

---

## CI/CD

This repo includes a GitHub Actions workflow that runs linting and tests.

```mermaid
flowchart LR
    A[Commit / PR] --> B[Install Dependencies]
    B --> C[Lint]
    C --> D[Unit Tests]
    D --> E[Package]
    E --> F[Deploy to Databricks]
```

Deployment script:

```bash
bash scripts/deploy_databricks.sh
```

---

## Testing

Run locally:

```bash
pip install -e .[dev]
pytest
```

Included starter tests:

- Config loading tests
- SQL generation tests
- Gold query validation patterns

---

## Production Hardening Roadmap

Recommended next steps:

- Add watermark-based incremental ingestion
- Add Delta Change Data Feed support
- Add Great Expectations or DLT expectations
- Move table permissions and governance into Unity Catalog
- Add row-count reconciliation between layers
- Add deployment bundles for Databricks Asset Bundles
- Add environment-specific configs for dev/test/prod
- Add structured audit tables for pipeline runs

---

## Original Notebook References

The original Databricks notebook exports are included in `/notebooks` for traceability. Refactored production modules are under `/src/medallion_pipeline`.
