# BigMart Data Engineering Pipeline

An end-to-end Data Engineering project built using **Python, Apache Spark, Databricks and Delta Lake**. This project processes BigMart sales data through a Medallion Architecture (Bronze, Silver and Gold) to produce reliable, business-ready datasets.

## Project Overview

The objective of this project is to build a structured data pipeline that ingests raw retail sales data, validates and cleans it, and transforms it into analytical datasets for business insights.

The pipeline follows three processing layers:

- **Bronze:** Stores the original raw data.
- **Silver:** Performs data validation, standardisation and cleaning.
- **Gold:** Generates business-level sales aggregations.

## Architecture

```text
             BigMart Sales CSV
                     |
                     v
              BRONZE LAYER
              Raw Delta Table
                     |
                     v
              SILVER LAYER
       Data Validation and Cleaning
       Standardisation and Imputation
                     |
                     v
               GOLD LAYER
          Business Aggregations
                     |
          +----------+----------+
          |          |          |
          v          v          v
       Sales by   Sales by   Outlet
       Item Type   Outlet   Performance
                     |
                     v
          Pipeline Verification
```

## Technologies Used

| Technology | Purpose |
|---|---|
| Python | Pipeline development |
| PySpark | Distributed data processing |
| Databricks | Managed Spark environment |
| Databricks Connect | Local development with Databricks |
| Delta Lake | Data storage |
| Pandas | Initial CSV ingestion |
| Git and GitHub | Version control |

## Dataset

The project uses the BigMart Sales dataset.

- Records: 8,523
- Columns: 12
- Format: CSV

The dataset contains product information, outlet information, item prices, visibility and sales values.

## Data Pipeline

### 1. Bronze Layer

**Table:** `workspace.default.bigmart_bronze`

Responsibilities:

- Read the original CSV dataset.
- Convert the data into a Spark DataFrame.
- Store the raw dataset as a Delta table.
- Preserve the original records
- 