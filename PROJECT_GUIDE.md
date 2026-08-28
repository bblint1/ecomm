# 🚀 E-Commerce Lakehouse: Zero to Junior Data Engineer Guide
*A Senior Data Engineer's Practical, Project-Based Curriculum*

---

## 🎯 Welcome to Data Engineering!
Welcome aboard! As your Senior Data Engineer mentor, here is the honest truth about breaking into the field:

> **You don't need to master 50 distributed tools at once.** 
> Hiring managers and senior engineers look for solid fundamentals:
> 1. **SQL mastery** (CTEs, window functions, aggregations, joins).
> 2. **Clean Python** (modular code, error handling, interacting with APIs/files/databases).
> 3. **Data Modeling & Architecture** (Medallion architecture: Bronze $\rightarrow$ Silver $\rightarrow$ Gold; Star Schema).
> 4. **Data Quality & Idempotency** (can your pipeline re-run without duplicating or corrupting data?).
> 5. **Orchestration basics** (scheduling, dependencies, failure alerts).

This guide is your interactive roadmap to build a production-grade **E-Commerce Data Lakehouse** from scratch.

---

## 🏗️ The Big Picture: Medallion Architecture

Here is the exact architecture you will build in this project:

```mermaid
flowchart LR
    subgraph Sources ["1. Data Sources"]
        A[Orders API / JSON]
        B[Users CSV]
        C[Clickstream Logs]
    end

    subgraph Storage ["2. Lakehouse Storage (Local / S3 / MinIO)"]
        subgraph Bronze ["Bronze Layer (Raw)"]
            BR[Raw Parquet / Delta<br/>+ Ingestion Metadata]
        end
        subgraph Silver ["Silver Layer (Cleaned)"]
            SL[Deduplicated, Typed,<br/>Validated Tables]
        end
        subgraph Gold ["Gold Layer (Curated)"]
            GL[Fact & Dim Tables<br/>Aggregated Metrics]
        end
    end

    subgraph Serving ["3. Serving & Analytics"]
        BI[BI Dashboards / Streamlit]
        SQL[Ad-hoc SQL Analytics]
    end

    Sources -->|Ingest / Batch| Bronze
    Bronze -->|Clean & Conform| Silver
    Silver -->|Model & Aggregate| Gold
    Gold --> Serving
```

---

## 🚦 Priority Matrix: What to Focus on (and What to Ignore)

| Priority Level | Concepts & Tools | Why It Matters at Intern/Junior Level |
| :--- | :--- | :--- |
| 🔴 **Priority 1: MUST MASTER** | • Python (OOP, Pandas/Polars, OS/JSON)<br/>• SQL (Window Functions, CTEs, Joins)<br/>• Parquet & Columnar Storage<br/>• Medallion Architecture (Bronze/Silver/Gold)<br/>• Star Schema (Facts vs Dimensions)<br/>• Git & Virtual Environments | 80% of your interview questions and daily job tasks revolve around these fundamentals. |
| 🟡 **Priority 2: HIGH VALUE** | • DuckDB / PySpark basics<br/>• dbt (Data Build Tool) or SQL transformations<br/>• Idempotency & Incremental Loading<br/>• Data Quality Testing (Pytest, Soda, or Great Expectations)<br/>• Docker basics | Makes your portfolio look like real-world engineering rather than a student tutorial. |
| 🟢 **Priority 3: NICE TO HAVE** | • Airflow / Dagster orchestration<br/>• Cloud S3 / MinIO object storage<br/>• Streamlit / Metabase dashboard | Great differentiator for standing out among applicants. |
| ⚪ **SKIP FOR NOW** | • Kubernetes, Kafka streaming, Spark cluster tuning, Distributed Scala, Terraform | Overkill for beginners. Learn the data lifecycle first before cluster operations. |

---

## 📁 Recommended Project Structure

Before writing code, we set up a professional repository structure:

```text
E-CommerceLakehouse/
├── data/
│   ├── raw/               # Landing zone for incoming raw files (JSON/CSV)
│   ├── bronze/            # Raw ingested parquet/delta with metadata
│   ├── silver/            # Cleaned, standardized data
│   └── gold/              # Business-level dimensional models & aggregates
├── src/
│   ├── ingestion/         # Scripts to pull/generate data into Bronze
│   │   ├── __init__.py
│   │   └── ingest_raw.py
│   ├── transformation/    # Silver & Gold transformation logic
│   │   ├── __init__.py
│   │   ├── silver_cleaning.py
│   │   └── gold_modeling.py
│   ├── quality/           # Data validation and tests
│   │   ├── __init__.py
│   │   └── assertions.py
│   └── utils/             # Database/DuckDB/Storage helpers
│       ├── __init__.py
│       └── db_connector.py
├── notebooks/             # For quick exploratory data analysis (EDA)
│   └── exploratory.ipynb
├── tests/                 # Unit tests (pytest)
│   └── test_transformations.py
├── requirements.txt       # Python dependencies
├── README.md              # Project overview & documentation
└── PROJECT_GUIDE.md       # (This file) Your step-by-step plan
```

---

## 🛠️ Step-by-Step Milestones

### Milestone 1: Environment & Tooling Setup
**Goal:** Prepare your machine with modern, lightweight, blazing-fast data engineering tools.

#### 1. Create Virtual Environment
```bash
python3 -m venv .venv
source .venv/bin/activate
```

#### 2. Core Dependencies
- **DuckDB**: Fast in-process analytical SQL engine (the "SQLite for Data Analytics").
- **Polars / Pandas**: High performance dataframes.
- **PyArrow**: Standard in-memory columnar format.
- **Faker**: To generate realistic e-commerce datasets.
- **Pytest**: Industry standard testing framework.
- **Streamlit**: Interactive frontend to demo your Lakehouse.

---

### Milestone 2: Synthetic E-Commerce Data Generation
**Goal:** Generate realistic, dirty real-world data containing common issues (nulls, duplicates, invalid emails, negative prices).

#### Tables to Generate:
1. **Customers:** `customer_id`, `name`, `email`, `country`, `signup_date`
2. **Products:** `product_id`, `product_name`, `category`, `price`, `cost`
3. **Orders:** `order_id`, `customer_id`, `order_status`, `order_timestamp`, `total_amount`
4. **Order_Items:** `item_id`, `order_id`, `product_id`, `quantity`, `unit_price`
5. **Events (Clickstream):** `event_id`, `customer_id`, `event_type` (`view`, `add_to_cart`, `purchase`), `timestamp`

#### 💡 Key Concept: Injecting Real-World Flaws
In real data engineering, source data is never clean. Deliberately include:
- Duplicate customer IDs or order IDs.
- Invalid email formats (`user@domain` without `.com`).
- Inconsistent timestamps (`YYYY-MM-DD` mixed with ISO formats).
- Null or negative prices.

---

### Milestone 3: Bronze Layer (Raw Ingestion & Audit Metadata)
**Goal:** Ingest raw files as-is into compressed Columnar format (Parquet), appending audit metadata.

#### Rules for Bronze:
- **Never mutate the raw values.** Keep the original raw data untouched so you can replay history if your transformation logic has bugs.
- **Append audit columns:**
  - `_ingested_at`: UTC timestamp of when your pipeline processed the file.
  - `_source_file`: Name of the source file.
  - `_batch_id`: A UUID or run ID for tracking pipeline executions.

---

### Milestone 4: Silver Layer (Data Cleansing, Deduplication & Quality)
**Goal:** Transform messy Bronze data into trusted, standardized, type-safe datasets.

#### Key Tasks:
1. **Deduplication:** Keep only the latest record based on timestamps (using SQL `ROW_NUMBER() OVER (PARTITION BY id ORDER BY updated_at DESC)`).
2. **Type Casting:** Ensure prices are `DECIMAL/FLOAT`, dates are `TIMESTAMP`, and IDs are `VARCHAR/INTEGER`.
3. **Data Quality Checks (Fail-fast or Quarantine):**
   - Check `unit_price > 0`.
   - Check `email LIKE '%@%.%'`.
   - Check `order_status IN ('PENDING', 'COMPLETED', 'CANCELLED', 'RETURNED')`.
   - Ensure primary keys are NOT NULL and UNIQUE.

---

### Milestone 5: Gold Layer (Dimensional Modeling - Star Schema)
**Goal:** Model data for high-performance business reporting.

```text
       ┌──────────────┐
       │ Dim_Customer │
       └──────┬───────┘
              │ (1:N)
              ▼
┌───────────────────────────┐         ┌─────────────┐
│        Fact_Orders        ├────────►│  Dim_Date   │
└─────────────┬─────────────┘ (N:1)   └─────────────┘
              │ (N:1)
              ▼
       ┌──────────────┐
       │ Dim_Product  │
       └──────────────┘
```

#### Deliverables in Gold:
1. **`dim_customers`**: Enriched customer profile with total lifetime value (LTV).
2. **`dim_products`**: Product catalog with profit margins (`price - cost`).
3. **`fact_orders`**: Grain = 1 row per order with customer key, date key, order amount, and item counts.
4. **`agg_daily_sales`**: Pre-aggregated daily revenue, total orders, and average order value (AOV).
5. **`agg_customer_rfm`**: Recency, Frequency, Monetary (RFM) segmentation table.

---

### Milestone 6: Pipeline Idempotency & Automation
**Goal:** Ensure your ingestion and transformation pipelines are **Idempotent**.

> **What is Idempotency?**
> If you run your pipeline 1 time or 100 times for the same date, the final state of your database/lakehouse must be identical, with zero duplicate rows.

#### Patterns to Implement:
- **Partition Overwrite:** `INSERT OVERWRITE` or replacing partition directories (`/year=2026/month=08/day=28/`).
- **Merge / Upsert:** Updating existing records if changed, inserting new records if absent.

---

### Milestone 7: Interactive Dashboard & Portfolio Showcase
**Goal:** Add a user-facing layer (Streamlit) to demonstrate your lakehouse in action and write a strong resume bullet point.

#### Streamlit App Features:
- KPI cards: Total Revenue, Total Orders, Active Customers, AOV.
- Charts: Daily Sales Trend, Top 10 Selling Products, Customer RFM Distribution.
- Data Quality Status: Pass/Fail report of all data assertions.

---

## 🎓 Junior DE Interview Prep: How to Talk About This Project

When interviewing, frame this project with the **STAR Method** (Situation, Task, Action, Result):

- **Situation:** "I wanted to build an end-to-end modern lakehouse to process multi-source e-commerce transactions and clickstream events."
- **Task:** "I needed to design an automated pipeline that handles dirty data, enforces data contracts, builds a dimensional star schema, and delivers sub-second analytical queries."
- **Action:** "I implemented a Medallion Architecture using DuckDB, Polars, and Parquet. I added audit metadata to Bronze, deduplication and schema assertions to Silver, and modeled Fact/Dimension tables in Gold with strict idempotency and automated quality tests."
- **Result:** "The pipeline achieves 100% idempotent daily batch runs, catches invalid records before reaching Gold, and powers an interactive Streamlit dashboard."

---

## ✅ Progress Checklist

- [ ] **Phase 1:** Set up virtual environment and directory structure.
- [ ] **Phase 2:** Write `generate_raw_data.py` to create mock e-commerce datasets.
- [ ] **Phase 3:** Write `bronze_ingestion.py` with metadata tracking.
- [ ] **Phase 4:** Write `silver_transformation.py` with validation and deduplication.
- [ ] **Phase 5:** Write `gold_dimensional_model.py` (Facts, Dims & Aggregations).
- [ ] **Phase 6:** Write automated test assertions with `pytest`.
- [ ] **Phase 7:** Build a Streamlit dashboard on top of the Gold layer.
- [ ] **Phase 8:** Document the project with architecture diagrams in `README.md`.

