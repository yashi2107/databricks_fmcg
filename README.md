# FMCG Data Engineering & Analytics Project

### Building a Unified FMCG Data Platform Using Databricks, PySpark, Delta Lake & AWS S3

An end-to-end Data Engineering project that integrates and consolidates sales data from multiple FMCG business entities using **Databricks, PySpark, Spark SQL, Delta Lake, and AWS S3**.

The solution follows the **Medallion Architecture (Bronze, Silver, Gold)** and implements full and incremental data ingestion, data cleansing, transformation, ETL pipeline development, and analytical data modelling to deliver unified, business-ready datasets.

## 1. Business Overview

The project integrates data from two FMCG entities:

- **Atlikon (Parent Company):** Contains historical customer, product, pricing, and sales data.
- **Sportsbar (Child Company):** Generates operational and transactional data that requires standardization and integration.

The objective is to build a unified data platform that consolidates both entities' information and enables centralized sales reporting and business intelligence.

## 2. Project Highlights

| Capability | Implementation |
|---|---|
| Cloud Storage | AWS S3 |
| Data Platform | Databricks |
| Data Processing | PySpark & Spark SQL |
| Architecture | Medallion Architecture |
| ETL Pipelines | Modular notebook-based processing |
| Data Ingestion | Full & Incremental Loads |
| Change Tracking | Delta Lake Change Data Feed (CDF) |
| Data Updates | Delta Lake MERGE |
| Data Modelling | Fact & Dimension Modelling |
| Orchestration | Structured processing dependencies |
| Automation | Reusable, repeatable workflows |
| Analytics | Databricks Lakeview Dashboard |
| Version Control | Git & GitHub |

## 3. Technology Stack

- **Cloud Storage:** AWS S3
- **Data Engineering:** Databricks, Apache Spark
- **Programming:** Python, PySpark, Spark SQL
- **Storage Format:** Delta Lake
- **Data Architecture:** Medallion Architecture
- **Data Management:** Delta Tables, MERGE, CDF
- **Visualization:** Databricks Lakeview
- **Version Control:** Git, GitHub

## 4. Repository Structure

```text
data-engineering-fmcg/
│
├── 0_data/
│   ├── 1_parent_company/
│   │   ├── full_load/
│   │   └── incremental_load/
│   └── 2_child_company/
│       ├── full_load/
│       └── incremental_load/
│
├── 1_codes/
│   ├── 1_setup/
│   ├── 2_dimension_data_processing/
│   └── 3_fact_data_processing/
│
├── 2_dashboarding/
├── ETL-pipeline/
├── resources/
└── README.md
```

## 5. Data Engineering Workflow

The pipeline is divided into modular processing stages:

1. **Environment Setup:** Initialize the FMCG catalog, schemas, shared utilities, and date dimension.
2. **Dimension Processing:** Clean, standardize, and consolidate customer, product, and pricing datasets.
3. **Fact Processing:** Ingest historical order data, remove duplicates, enrich transactions, and build the fact table.
4. **Incremental Processing:** Process new order files, capture ingestion metadata, and apply Delta Lake MERGE operations.
5. **Data Consolidation:** Integrate parent and child company datasets into a unified analytical structure.
6. **Analytics:** Create denormalized reporting datasets and connect them to the Lakeview dashboard.

## 6. Medallion Architecture

The project uses three logical data layers:

- **Bronze – Raw Ingestion:** Ingest source CSV datasets into Delta tables while retaining source information and ingestion metadata.
- **Silver – Transformation:** Perform data cleansing, deduplication, standardization, date normalization, and data enrichment.
- **Gold – Analytics:** Build curated fact and dimension tables, consolidate business data, and prepare reporting datasets.

Catalog structure:

```text
fmcg/
├── bronze/
├── silver/
└── gold/
```

## 7. Pipeline Orchestration & Automation

The ETL process follows a modular execution structure with dependencies across setup, dimension processing, fact processing, incremental loading, and reporting.

Key design elements include:

- Separation of ingestion and transformation logic.
- Reusable notebook-based processing components.
- Structured execution dependencies.
- Repeatable full and incremental processing workflows.
- Delta Lake operations for consistent data updates.

The modular design provides a foundation for workflow orchestration and automation through Databricks Workflows/Lakeflow Jobs.
<img width="1595" height="527" alt="Atlikon_etl_pipeline" src="https://github.com/user-attachments/assets/ae9de60f-be3e-4a56-abe9-c450fe58178a" />


## 8. Incremental Processing & Change Data Feed

Incremental loading processes newly arriving order data without repeatedly reloading historical datasets.

The workflow includes:

- Reading incoming order files.
- Capturing file-level ingestion metadata.
- Applying cleansing and transformation logic.
- Identifying new and updated records.
- Using Delta Lake MERGE for insert and update operations.
- Updating analytical datasets and relevant sales aggregates.

**Delta Lake Change Data Feed (CDF)** supports tracking inserted, updated, and deleted records, enabling change-aware downstream processing.

## 9. Data Modelling & Analytics

The Gold layer contains curated datasets for analytical consumption.

| Dataset | Description |
|---|---|
| `dim_customers` | Customer information |
| `dim_products` | Standardized product information |
| `dim_gross_price` | Product pricing |
| `dim_date` | Calendar attributes |
| `fact_orders` | Transactional sales data |

A denormalized reporting view combines fact and dimension data for business intelligence.

**Sales Calculation:**

```sql
total_amount_inr = sold_quantity * price_inr
```

## 10. Dashboard & Business Intelligence

The project includes a **Databricks Lakeview dashboard – Atlikon BI 360**, built on curated analytical data.

It supports:

- Overall sales and revenue analysis.
- Monthly sales trends.
- Product-wise and customer-wise performance.
- Business entity comparisons.
- Time-based sales analysis.

Dashboard assets and the reporting SQL query are maintained in `2_dashboarding/`.

<img width="1507" height="897" alt="image" src="https://github.com/user-attachments/assets/35e2185b-3bf5-46bd-8fae-ad00e3253c52" />


## 11. Key Learnings


- Designing and implementing a **Dual-Source Medallion Architecture** to integrate data from multiple business entities.
- Developing incremental ETL pipelines using **Databricks, Delta Lake MERGE (UPSERT), and Change Data Feed (CDF)**.
- Building a **Unified Star Schema** with fact and dimension tables for consolidated business analytics.
- Applying business transformations, including **data cleansing, standardization, deduplication, and data enrichment**, in the Silver layer.
- Structuring modular data pipelines with **workflow orchestration and automation** for repeatable processing.
- Delivering actionable business insights through **Databricks Lakeview BI Dashboards**.
