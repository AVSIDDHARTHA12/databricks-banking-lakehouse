# Banking Medallion Lakehouse — End-to-End PySpark & Databricks Pipeline

[![Databricks](https://img.shields.io/badge/Databricks-Unity%20Catalog%20%7C%20Auto%20Loader-FF3621?logo=databricks&logoColor=white)](https://www.databricks.com/)
[![Apache Spark](https://img.shields.io/badge/PySpark-Delta%20Lake-E25A1C?logo=apachespark&logoColor=white)](https://spark.apache.org/)
[![Python](https://img.shields.io/badge/Python-3.11%2B%20%7C%20Pydantic%20%7C%20Faker-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![Architecture](https://img.shields.io/badge/Architecture-Medallion%20(Bronze%20%E2%86%92%20Silver%20%E2%86%92%20Gold)-0078D4)](#architecture-overview)

An end-to-end, production-style Data Engineering pipeline built on **Databricks**, **Unity Catalog**, **Delta Lake**, and **PySpark**. This project implements a multi-layer Medallion Architecture (`Landing → Bronze → Silver/Quarantine → Gold`) orchestrated as a modular 4-task **Databricks Workflow (Lakeflow Job)** featuring pre-landing Pydantic schema enforcement, automated data quality circuit breakers, SCD Type 2 history tracking, role-based PII column masking, and Delta Time Travel auditing.

---

## Architecture Overview

```mermaid
flowchart LR
    subgraph Sources ["1. Data Acquisition & Landing"]
        CSV["10 Banking CSV Feeds\n(2.15M+ Records)"]
        JSON["Synthetic Audit Events\n(Faker + Pydantic Gate)"]
    end

    subgraph Bronze ["2. Bronze Layer (Append-Only)"]
        AL["Auto Loader (cloudFiles)\navailableNow=True + Checkpoints"]
        BT["banking_lakehouse.bronze.*\n(_source_file, _ingestion_timestamp)"]
    end

    subgraph Silver ["3. Silver Layer & Quality Gate"]
        VAL["5 Validation Rules\n(Nulls, Dupes, FK, Amount > 0)"]
        ST["silver.transactions\n(ACID MERGE Upsert)"]
        QT["silver.quarantine_transactions\n(Isolated w/ failure_reason)"]
        CB{"Quality Score >= 95%?\n(Circuit Breaker)"}
    end

    subgraph Gold ["4. Gold Star Schema & Governance"]
        DIMC["gold.dim_customers\n(SCD Type 2 + UC Email Mask)"]
        DIMA["gold.dim_accounts"]
        FACT["gold.fact_transactions"]
    end

    subgraph Audit ["5. Audit & Observability"]
        REC["Batch Reconciliation\n(Valid + Quarantine == Total)"]
        TT["Delta Time Travel\n(DESCRIBE HISTORY / VERSION AS OF)"]
        DBT["dbt-Style SQL Assertions\n(Unique, Not Null, Relationships)"]
    end

    CSV --> AL
    JSON --> AL
    AL --> BT
    BT --> VAL
    VAL -->|Valid Rows| ST
    VAL -->|Invalid Rows| QT
    VAL --> CB
    CB -->|PASS >= 95%| Gold
    CB -->|ALERT < 95%| BLOCK["Gold Build Blocked\n(Graceful Skip)"]
    Gold --> Audit
    Silver --> Audit
```

---

## Core Engineering Highlights

### 1. Unity Catalog Governance & Multi-Schema Isolation
* Provisioned a dedicated Unity Catalog (`banking_lakehouse`) segmented into five isolated schemas: `landing`, `bronze`, `silver`, `gold`, and `governance`.
* Configured a Unity Catalog **Managed Volume** (`/Volumes/banking_lakehouse/landing/raw_files`) to securely store raw file drops and Auto Loader streaming checkpoints.

### 2. Safe Data Acquisition & Pre-Landing Schema Gate (`Faker` + `Pydantic`)
* Built a deterministic synthetic event generator using **Faker** (`seed=42`) to produce nested JSON Lines (`audit_events.json`) representing customer security events (`LOGIN`, `TRANSFER`, `PAYMENT`, `PROFILE_UPDATE`).
* Enforced strict data contracts using **Pydantic** (`AuditEvent` and nested `Actor` models) before landing—automatically rejecting malformed emails, empty names, or unknown event types (`490` valid events landed, `10` malformed events blocked at source).

### 3. Immutable, Append-Only Bronze Ingestion (`Auto Loader`)
* Implemented incremental ingestion using Databricks **Auto Loader** (`spark.readStream.format("cloudFiles")`) with `trigger(availableNow=True)`, schema evolution (`mergeSchema=True`), and per-table checkpoints.
* Ingested **10 relational CSV sources** (`transactions`, `customers`, `accounts`, `branches`, `cards`, `card_transactions`, `loans`, `loan_payments`, `employees`, `support_tickets` — **2.15M+ total rows**) alongside the nested JSON event stream, tagging every record with `_source_file` and `_ingestion_timestamp`.

### 4. Silver Validation Engine, Quarantine & Quality Circuit Breaker
* Built a 5-rule PySpark validation engine checking:
  1. `transaction_id` non-null and unique within batch
  2. `account_id` non-null
  3. `account_id` referential integrity against `bronze.accounts`
  4. `amount` non-null
  5. `amount` strictly positive (`> 0`)
* **Quarantine Routing:** Clean records are deduplicated and upserted via ACID `MERGE` into `silver.transactions`; invalid rows are routed into `silver.quarantine_transactions` with concatenated `failure_reason` diagnostics.
* **Automated Circuit Breaker:** Logs run metrics (`total_rows`, `valid_rows`, `quarantined_rows`, `quality_score_pct`, `status`) to `governance.quality_metrics`. Any batch scoring below **95.0%** triggers an `ALERT` that blocks downstream Gold builds until data quality recovers.

### 5. Gold Star Schema, SCD Type 2 & Dynamic PII Masking
* **`gold.dim_customers` (SCD Type 2):** Tracks historical changes across 7 attributes (`name`, `city`, `state`, `occupation`, `annual_income`, `credit_score`, `email`) using `SHA-256` attribute hashing (`attr_hash`), closing outdated records (`effective_to`, `is_current = false`) and inserting active versions (`is_current = true`) without losing history.
* **`gold.dim_accounts` & `gold.fact_transactions`:** Conformed account dimension and enriched transaction fact table linked via `account_key` and `customer_key`.
* **Unity Catalog PII Column Masking:** Registered a Unity Catalog SQL masking function (`banking_lakehouse.governance.mask_email`) on `dim_customers.email` so non-privileged users see `***@domain.com` while authorized members of `banking_pii_viewers` see unmasked addresses.

### 6. End-to-End Reconciliation, Delta Time Travel & Automated Tests
* **Row-Count Reconciliation:** Verifies mathematically (`valid_rows + quarantined_rows == total_rows`) that zero records are lost or duplicated between layers, logging audit trails in `governance.audit_log`.
* **Delta Time Travel Auditing:** Uses `DESCRIBE HISTORY` and `VERSION AS OF` queries to inspect historical table states and prove immutability.
* **Automated `dbt`-Style Assertions:** Executes automated SQL quality tests (`unique_current_customer_id`, `not_null`, and foreign-key `relationships_account_key`) persisted in `governance.dbt_test_results`, raising a `RuntimeError` to fail the job on any violation.

---

## Lakehouse Data Model

| Layer | Schema | Table Name | Purpose & Key Features |
| :--- | :--- | :--- | :--- |
| **Bronze** | `bronze` | `transactions`, `customers`, `accounts` (+7 tables) | Raw append-only CSV tables (`2M+` transactions, `60K` customers, `95K` accounts) with `_source_file` & `_ingestion_timestamp`. |
| **Bronze** | `bronze` | `audit_events` | Nested JSON event stream validated by Pydantic prior to Auto Loader ingestion. |
| **Silver** | `silver` | `transactions` | Deduplicated, type-cast, and rule-validated transactions updated via `MERGE`. |
| **Silver** | `silver` | `quarantine_transactions` | Isolated anomalous transactions with explicit `failure_reason` tags for root-cause analysis. |
| **Gold** | `gold` | `dim_customers` | SCD Type 2 customer dimension (`effective_from`, `effective_to`, `is_current`) with Unity Catalog email masking. |
| **Gold** | `gold` | `dim_accounts` | Conformed account dimension (`account_id`, `customer_id`, `branch_id`, `account_type`, `balance`, `status`). |
| **Gold** | `gold` | `fact_transactions` | Star-schema fact table joining validated transactions with `account_key` and `customer_key`. |
| **Governance** | `governance` | `quality_metrics` | Batch quality scores and `PASS`/`ALERT` circuit breaker states. |
| **Governance** | `governance` | `audit_log` & `dbt_test_results` | Row-count reconciliation logs and automated Gold schema test history. |

---

## Repository Structure

```text
databricks-banking-lakehouse/
├── README.md                                  # Architecture, data model, & execution guide
├── requirements.txt                           # Python dependencies (faker, pydantic, pyspark)
├── .gitignore                                 # Ignore local caches, checkpoints, & raw data dumps
├── notebooks/
│   ├── Task_01_Bronze_Ingestion.ipynb         # Unity Catalog setup, Faker+Pydantic JSON gen, Auto Loader CSV/JSON
│   ├── Task_02_Silver_Quality_Gate.ipynb      # Anomaly batch test, 5-rule validation, Quarantine MERGE, Circuit Breaker
│   ├── Task_03_Gold_Modeling.ipynb            # Breaker-gated Star Schema, SCD Type 2 MERGE, UC PII column mask
│   └── Task_04_Audit.ipynb                    # Row-count reconciliation, Delta Time Travel, dbt-style assertions
└── assets/                                    # Screenshots of Job DAG, Circuit Breaker, & UC Lineage
```

---

## Orchestration & Setup Guide

### 4-Task Databricks Workflow (Lakeflow Job)
Each notebook is written to be self-contained and idempotent so it can execute cleanly as a modular task in a **Databricks Workflow**:

1. **`Task_01_Bronze_Ingestion`** $\rightarrow$ Creates schemas/volumes, generates validated JSON audit events, and runs Auto Loader (`availableNow=True`) across all CSV and JSON sources.
2. **`Task_02_Silver_Quality_Gate`** $\rightarrow$ Tests the quality gate with an ~8% corrupted batch (`89.47%` $\rightarrow$ `ALERT`), then runs a clean control batch (`100.0%` $\rightarrow$ `PASS`) to close the circuit breaker.
3. **`Task_03_Gold_Modeling`** $\rightarrow$ Verifies `latest_quality_status() == 'PASS'`, runs SCD Type 2 `MERGE` on `dim_customers`, builds `dim_accounts` and `fact_transactions`, and applies the Unity Catalog PII column mask.
4. **`Task_04_Audit`** $\rightarrow$ Executes batch reconciliation, inspects Delta `DESCRIBE HISTORY` and `VERSION AS OF`, and enforces automated Gold data quality tests.

### How to Run in Your Databricks Workspace
1. **Prerequisites:** Databricks Workspace with **Unity Catalog** enabled (Serverless Compute or DBR 14.3+ LTS) and `CREATE CATALOG` / `CREATE SCHEMA` permissions.
2. **Stage Source Files:** Upload the 10 banking CSV datasets into a Unity Catalog Volume and update `SOURCE_DIR` in `Task_01_Bronze_Ingestion.ipynb`.
3. **Clone via Git Folders:** Connect this repository (`https://github.com/AVSIDDHARTHA12/databricks-banking-lakehouse`) in **Databricks Workspace $\rightarrow$ Repos / Git Folders**.
4. **Configure & Run Job:**
   * Go to **Workflows $\rightarrow$ Jobs $\rightarrow$ Create Job**.
   * Add `Task_01` through `Task_04` sequentially as notebook tasks (`Task_01` $\rightarrow$ `Task_02` $\rightarrow$ `Task_03` $\rightarrow$ `Task_04`).
   * Trigger **Run Now** and inspect execution outputs and governance tables under `banking_lakehouse.governance`.

---

## Verified Execution Results

* **Pre-Landing Pydantic Gate:** `500` synthetic events generated $\rightarrow$ `490` valid written to `/Volumes/banking_lakehouse/landing/raw_files/audit_events.json`, `10` malformed payloads rejected.
* **Circuit Breaker Demonstration:**
  * *Anomaly Batch (`10,114` rows):* `9,049` valid / `1,065` quarantined $\rightarrow$ **89.47% (`ALERT`)** $\rightarrow$ Gold build automatically blocked.
  * *Control Batch (`10,000` rows):* `10,000` valid / `0` quarantined $\rightarrow$ **100.0% (`PASS`)** $\rightarrow$ Gold build executed.
* **PII Column Masking Verification:** Querying `gold.dim_customers` as a standard analyst returns `customer_id: 1 | name: Pooja Garcia | email: ***@mailbank.com`.
* **SCD Type 2 Verification:** Updating `customer_id = 1` city from `Ahmedabad` to `Hyderabad` cleanly closes the original version (`is_current = false`) and opens a new active record (`is_current = true`), maintaining `0` duplicate active customer keys.