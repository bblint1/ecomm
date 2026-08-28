# 🏬 E-Commerce Modern Data Lakehouse

An end-to-end modern data engineering lakehouse project designed for Junior/Intern level mastery.

## 📖 Curriculum & Instructions
Check out [PROJECT_GUIDE.md](PROJECT_GUIDE.md) for the complete step-by-step roadmap, priorities, architecture diagrams, and interview talking points.

## 🏛️ Architecture Overview
This project implements the **Medallion Architecture**:
1. **Bronze Layer (Raw Storage)**: Raw JSON/CSV ingested into compressed columnar Parquet files with audit metadata (`_ingested_at`, `_source_file`, `_batch_id`).
2. **Silver Layer (Cleaned & Conformed)**: Type casting, deduplication (window functions), data cleaning, and schema validation.
3. **Gold Layer (Curated & Dimensional Models)**: Star schema dimensional models (`fact_orders`, `dim_customers`, `dim_products`) and aggregated business metrics (Daily Sales, RFM customer segmentation).
4. **Serving Layer**: Interactive analytics via DuckDB SQL and Streamlit dashboards.

## 🚀 Getting Started

### 1. Set Up the Environment
```bash
# Create and activate a virtual environment
python3 -m venv .venv
source .venv/bin/activate

# Install dependencies
pip install -r requirements.txt
```

### 2. Follow the Milestones
Open [PROJECT_GUIDE.md](PROJECT_GUIDE.md) to follow the step-by-step implementation guide.

