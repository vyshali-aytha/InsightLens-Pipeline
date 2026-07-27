# InsightLens Engine

A retail analytics platform built as a team project during a data engineering & analytics internship at Blackbuck Insights (BBI). InsightLens ingests raw retail data, validates and warehouses it, runs seven independent machine-learning prediction modules on top of it, and surfaces everything through a shared Streamlit dashboard.

## What it does

Retail source files (sales, inventory, returns, payments, customer data) are validated against ~22 documented business rules, then loaded into a PostgreSQL star-schema warehouse with full change-history tracking (CDC / SCD Type 2) — so historical changes to a customer's or store's attributes are preserved rather than overwritten. On top of that warehouse, seven independently built prediction modules answer specific business questions (payment failure risk, return risk, discount impact, demand forecasting, and more), each exposed as its own service and rendered together on one dashboard.

## Architecture

```
Raw CSVs (MART_*.csv)
        │
        ▼
┌───────────────────┐
│  Stage 1           │  file_validation.py — structural checks, SHA-256
│  File Validation   │  file hashing to detect duplicate/modified resubmissions
└─────────┬─────────┘
          ▼
┌───────────────────┐
│  Stage 2           │  business_rules.py — BR-01 to BR-22 against every
│  Business Rules    │  row; per-table pass/fail CSV output
└─────────┬─────────┘
          ▼
┌───────────────────┐
│  Stage 3           │  load_db.py — CDC/SCD2 classification (NEW /
│  Warehouse Load    │  CHANGED / UNCHANGED) into the PostgreSQL warehouse
└─────────┬─────────┘
          ▼
┌───────────────────┐
│  Stage 4           │  error_report.py — consolidated, plain-language
│  Error Reporting   │  error report per source file
└─────────┬─────────┘
          ▼
┌────────────────────────────────────────────┐
│  PostgreSQL Star Schema Warehouse            │
│  FACT: sales, returns, inventory             │
│  DIM: customer, product, store, payment, date│
│  (customer & store tracked via SCD2)         │
└─────────┬────────────────────────────────────┘
          ▼
┌────────────────────────────────────────────┐
│  7 Prediction Modules (one per teammate)     │
│  • Payment Failure Risk Scoring (this repo)  │
│  • Return Risk Prediction                    │
│  • Discount Impact Prediction                │
│  • Sales & Revenue Forecasting                │
│  • Product Demand Forecasting                │
│  • Underperforming Product & City Detection   │
│  • Stockout & Reorder Prediction              │
└─────────┬────────────────────────────────────┘
          ▼
┌───────────────────┐
│  Streamlit          │  Shared dashboard - all 7 modules' outputs
│  Dashboard          │  rendered with one consistent theme
└───────────────────┘
```

## Repository layout

| Folder | Contents |
|---|---|---|
| `etl-pipeline/` | Stages 1–4: file validation, business rules, warehouse load, error reporting, orchestration |
| `payment-failure-prediction/` | My prediction module: feature engineering, calibrated Logistic Regression, FastAPI scoring service | 
| `streamlit-dashboard/` | Shared dashboard integrating all 7 prediction modules |

## My contribution

I worked on the ETL pipeline's validation and CDC/SCD2 logic alongside the team, and independently built the Payment Failure Risk Scoring module (feature engineering, model training/calibration, and deployment as a FastAPI service) plus the shared Streamlit dashboard that integrates it with the other six modules.

## Tech stack

- **Language:** Python (pandas, NumPy)
- **Database:** PostgreSQL (star schema, SCD Type 2)
- **ML:** scikit-learn (Logistic Regression, CalibratedClassifierCV)
- **Serving:** FastAPI
- **Dashboard:** Streamlit
- **Docs/specs:** Excel-based business-rule catalogue

## Setup

Each component folder has its own README with setup steps. In short:

1. Apply the schema in `updated_database.sql` to a PostgreSQL database.
2. Copy `db_config.example.json` → `db_config.json` and `validation_config.example.json` → `validation_config.json` in the `etl-pipeline/` folder, filling in your own database credentials. **Never commit the filled-in versions** — both are gitignored.
3. Run the ETL pipeline (`python main_pipeline.py` inside `etl-pipeline/`) to populate the warehouse.
4. Run the prediction module(s) and the dashboard (`streamlit run app.py` inside `streamlit-dashboard/`).

## Team

Built by a team of six interns under one industry mentor at Blackbuck Insights (BBI), as an internal internship project.
