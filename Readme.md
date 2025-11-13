# 🧠 Databricks Medallion ETL Framework — End-to-End Documentation

**Version:** 2.0  
**Author:** Anurag Mishra  
**Last Updated:** 2025-10-27  

---

## 📘 Table of Contents
1. [Overview](#overview)
2. [Architecture — Medallion Flow](#architecture--medallion-flow)
3. [Environment & Prerequisites](#environment--prerequisites)
4. [Repository Structure](#repository-structure)
5. [Notebook Workflow Summary](#notebook-workflow-summary)
6. [Utility Classes](#utility-classes)
7. [YAML Configuration Structure](#yaml-configuration-structure)
8. [Databricks Workflow Orchestration (YAML)](#databricks-workflow-orchestration-yaml)
9. [Quick Start — Run Pipeline](#quick-start--run-pipeline)
10. [Testing, Validation & CI/CD](#testing-validation--cicd)
11. [Monitoring & Logging](#monitoring--logging)
12. [Security & Governance](#security--governance)
13. [Performance Optimization](#performance-optimization)
14. [Troubleshooting & Common Issues](#troubleshooting--common-issues)
15. [Appendix: Sample YAML Templates](#appendix-sample-yaml-templates)
16. [Workflow Diagram](#workflow-diagram)
17. [Future Enhancements](#future-enhancements)

---

## 1. Overview

This repository implements a **production-grade ETL framework** in **Azure Databricks**, following the **Medallion architecture** — *Bronze → Silver → Gold* — with fully **config-driven**, **reusable**, and **scalable** components.

The framework supports:
- Automated orchestration via **Databricks Workflows (YAML-based)**
- Modular and configuration-driven transformations using **YAML templates**
- Pluggable source systems (Azure SQL, Oracle, APIs, Delta)
- Logging, bookmarking, and audit tracking for **data lineage and observability**
- Seamless deployment via **CI/CD pipelines** in Azure DevOps

---

## 2. Architecture — Medallion Flow
     ┌────────────┐
     │   Source   │
     └─────┬──────┘
           │
     ▼ Extract & Ingest
 ┌────────────────────┐
 │     Bronze Layer   │  → Raw, untransformed data
 └─────────┬──────────┘
           │
     ▼ Clean & Transform
 ┌────────────────────┐
 │     Silver Layer   │  → Validated and business-ready datasets
 └─────────┬──────────┘
           │
     ▼ Aggregate & Serve
 ┌────────────────────┐
 │      Gold Layer    │  → Analytical-ready data models and reports
 └────────────────────┘

---

## 3. Environment & Prerequisites

| Component | Version / Notes |
|------------|----------------|
| **Databricks Runtime** | 13.3 LTS or above |
| **Python** | 3.9+ |
| **Spark** | 3.4+ |
| **Azure Services** | Data Lake Gen2, Key Vault, SQL DB |
| **Libraries** | `pyyaml`, `requests`, `delta`, `azure-identity`, `databricks-sdk` |

---

## 4. Repository Structure

ETL_Notebooks/
│
├── sourceToBronze.py # Extracts raw data from sources into bronze
├── rawToEngineered.py # Cleans and transforms bronze to silver
├── engineeredToModel.py # Aggregates silver data into gold models
│
├── utility_classes.py # Core helper classes (Logger, Reader, Transformer)
├── JobsHandler.py # Handles YAML-based orchestration
├── Unit_Tests.py # Validation and unit testing module
│
├── configs/
│ ├── bronze_config_daily.yaml
│ ├── silver_main_event.yaml
│ ├── gold_main_monthly.yaml
│ └── jobs/
│ └── etl_job_pipeline_input.csv
│
├── workflows/
│ └── amf_timebased_pipeline.yaml # Databricks Workflow YAML orchestration
│
└── Readme.md

---

## 5. Notebook Workflow Summary

| Notebook | Purpose | Key Features |
|-----------|----------|--------------|
| **sourceToBronze** | Extracts from APIs, databases, or files into the raw zone | Supports multiple sources, logging, bookmarking, schema inference |
| **rawToEngineered** | Transforms bronze data into silver layer | Schema enforcement, deduplication, validation, normalization |
| **engineeredToModel** | Joins and aggregates silver data into analytical gold datasets | Complex joins, business KPIs, SQL/Delta writes |
| **JobsHandler** | Central entry for orchestration | Dynamically loads configs, executes sequential tasks |

---

## 6. Utility Classes

| Class | Description |
|--------|--------------|
| **YamlReader** | Reads and validates YAML configs |
| **SimpleLogger / AuditLogger** | Writes structured logs to Delta or ADLS |
| **BookmarkHandler** | Maintains incremental load bookmarks |
| **DataFrameTransformer** | Generic transformation handler for PySpark |
| **FileReaderWriter** | Handles reads/writes from CSV, Parquet, Delta |
| **OracleClient / AzureSQLClient** | Database connection abstraction |
| **PipelineProcessor** | Core orchestrator for transformation flow |
| **GoldDeltaWriter / DeltaTableComparator** | Handles SCD2, schema compare, and write logic |

---

## 7. YAML Configuration Structure

Example — `silver_main_event.yaml`
```yaml
target_type: "fact"
scd_2_applicable: false
sources:
  bronze_event: "/mnt/bronze/event_data/"
transformation:
  steps:
    - "df = df.dropDuplicates(['EventID'])"
    - "df = df.withColumn('EventDate', F.to_date(F.col('EventTime')))"
output:
  path: "/mnt/silver/event_clean/"
  mode: "overwrite"

8. Databricks Workflow Orchestration (YAML)

Example — workflows/amf_timebased_pipeline.yaml

resources:
  jobs:
    AMFTimeBasedETLPipeline:
      name: AMFTimeBasedETLPipeline
      tasks:
        - task_key: source_to_raw
          notebook_task:
            notebook_path: /Repos/.../sourceToBronze
            base_parameters:
              raw_read_and_write_config_yaml_file_path: configs/bronze_config_daily.yaml
              raw_layer_path: /mnt/bronze

        - task_key: raw_to_engineered
          depends_on: [source_to_raw]
          notebook_task:
            notebook_path: /Repos/.../rawToEngineered
            base_parameters:
              silver_read_and_write_config_yaml_file_path: configs/silver_main_event.yaml

        - task_key: engineered_to_model
          depends_on: [raw_to_engineered]
          notebook_task:
            notebook_path: /Repos/.../engineeredToModel
            base_parameters:
              gold_read_and_write_config_yaml_file_path: configs/gold_main_monthly.yaml

9. Quick Start — Run Pipeline
🔹 Local Run (for development)
python JobsHandler.py --config configs/silver_main_event.yaml

🔹 Databricks Workflow Run

Go to Workflows → Import YAML

Select your workflow YAML file

Validate task order and base parameters

Trigger manually or via schedule

🔹 Databricks CLI Run
databricks jobs run-now --job-id <job_id>

10. Testing, Validation & CI/CD
Area	Tool / Strategy
Unit Tests	pytest, Unit_Tests.py
Integration Tests	Run pipeline with sample data
CI/CD	Azure DevOps pipeline triggers YAML-based jobs
Data Validation	Schema + row count checks post-ingestion
Rollback	Delta Lake version control (time travel)
11. Monitoring & Logging

All activities logged using SimpleLogger and AuditLogger

Logs stored under /mnt/logs/<layer>/<run_id>/

Supports Databricks alerting via email/webhooks

Metrics tracked: duration, record count, status, and failure reason

12. Security & Governance

Credentials and secrets stored in Azure Key Vault

Role-based access via Unity Catalog

Sensitive columns (PII) masked or hashed before gold layer

Enforced Delta table access using data lineage policies

13. Performance Optimization
Area	Optimization
Spark	Adaptive execution, broadcast joins, caching
Delta	OPTIMIZE and ZORDER on frequent query columns
Storage	Partition by business date and region
Workflow	Parallel tasks, cluster auto-scaling, job retries
14. Troubleshooting & Common Issues
Issue	Cause	Solution
YAML path not found	Incorrect file reference	Validate config paths
Spark out-of-memory	Skewed partitions	Use repartition() or broadcast joins
SQL write failure	Insufficient permissions	Recheck service principal & Key Vault
Missing bookmarks	First run	Initialize bookmark manually via config
15. Appendix: Sample YAML Templates

📄 Bronze Config

source_type: "api"
read:
  url: "https://api.example.com/data"
  method: "GET"
write:
  path: "/mnt/bronze/api_data/"
  mode: "overwrite"


📄 Gold Config

target_type: "report"
sources:
  silver_model: "/mnt/silver/clean_data/"
output:
  path: "/mnt/gold/report/"
  mode: "overwrite"

16. Workflow Diagram

Below is the simplified orchestration flow for the ETL process:

Flow Summary:

source_to_raw: Reads from source → Bronze layer (bronze_config_daily.yaml)

raw_to_engineered: Cleans → Silver layer (silver_main_event.yaml)

engineered_to_model: Aggregates → Gold layer (gold_main_monthly.yaml)

17. Future Enhancements

Integrate data quality validation (Great Expectations or Deequ)

Implement metadata-driven ingestion catalog

Add real-time streaming ingestion capability

Integrate with ML feature store for predictive analytics

