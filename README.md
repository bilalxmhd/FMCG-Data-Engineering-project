# FMCG Data Engineering Project

An end-to-end batch data engineering pipeline built on **Databricks** that ingests raw FMCG (fast-moving consumer goods) sales data — orders, customers, products, and monthly pricing — and refines it through a **medallion architecture** (Bronze → Silver → Gold) into analytics-ready Delta Lake tables under **Unity Catalog**.

## Project Overview

A sports-nutrition FMCG brand sells products (energy bars, protein bars, granola & cereals, recovery dairy, healthy snacks, electrolyte mixes) through retail customers across Indian cities. This project builds the lakehouse that lands the raw CSV extracts, cleans and conforms them, and produces a star-schema-style Gold layer for reporting and analytics.

### Key capabilities

* **Medallion architecture** — `fmcg.bronze` (raw as-landed), `fmcg.silver` (cleaned & conformed), `fmcg.gold` (analytics-ready dimensions and facts)
* **Incremental loading** — new order files land in a `landing/` volume folder, are staged, merged, and archived to `processed/` so each file is ingested exactly once
* **Delta Change Data Feed** — enabled on Bronze tables to track row-level changes
* **Data quality handling** — duplicate removal (ROW_NUMBER dedup), trimming/whitespace fixes, date-format normalization (`yyyy/MM/dd`, `dd/MM/yyyy`, `yyyy-MM-dd`, …), invalid customer IDs set to a default key, and negative / `unknown` prices corrected
* **Parameterized notebooks** — catalog and data source are exposed as widgets, so one notebook serves many sources
* **Shared utilities** — a common `%run`-able utilities notebook defines the schema naming convention
* **Monthly date dimension** — a calendar table at month grain with surrogate `date_key`, quarter and year-quarter columns
* **Databricks Jobs orchestration** — pipelines are wired up as Jobs so the full flow runs whenever new data arrives

## Architecture

```
 ┌────────────────────────────────────────────────────────────────────┐
 │ SOURCE — Unity Catalog volume /Volumes/fmcg/source_data/raw/        │
 │   customers/*.csv    products/*.csv    gross_price/*.csv           │
 │   orders/landing/*.csv  ──(archived after load)──▶  processed/    │
 └──────────────────────────────┬─────────────────────────────────────┘
                                ▼
 ┌─────────────────────────── BRONZE ─────────────────────────────────┐
 │ fmcg.bronze.{customers, products, gross_price, orders}             │
 │ raw as-landed CSV · read_timestamp · file_name/file_size metadata │
 │ Delta Change Data Feed enabled                                     │
 └──────────────────────────────┬─────────────────────────────────────┘
                                ▼
 ┌─────────────────────────── SILVER ─────────────────────────────────┐
 │ customers:  ROW_NUMBER dedup, trim, city standardization           │
 │ products:   dedup, category title-casing, product_code (SHA-256)   │
 │ gross_price: multi-format date parsing, price cleanup, product join│
 │ orders:     qty/date validation, dedup, product join (incremental) │
 └──────────────────────────────┬─────────────────────────────────────┘
                                ▼
 ┌──────────────────────────── GOLD ─────────────────────────────────┐
 │ source-brand tables: sb_dim_customers, sb_dim_products,            │
 │                      sb_dim_gross_price, sb_fact_orders (daily)   │
 │ parent tables:       dim_customers, dim_products, dim_gross_price, │
 │                      fact_orders (monthly) — merged via Delta MERGE│
 │ static:              dim_date (month grain, 2024-01 → 2025-12)     │
 └────────────────────────────────────────────────────────────────────┘
```

### Orchestration — FMCG job task DAG

```
customer processing ─▶ products_data_processing ─▶ pricing_data_processing ─▶ incremental_load
    (customers)            (products)                (gross_price)                (orders)
                                                                                            │
             staging table ─▶ silver MERGE ─▶ sb_fact_orders MERGE ─▶ monthly recalc ─▶ fact_orders MERGE
                          + archive landing files to processed/
```

* Dimension tasks run first as a dependency chain (customers → products → pricing), then the incremental fact load picks up whatever is in the orders `landing/` folder
* `order_processing.ipynb` (initial full fact load) and the `setup/` notebooks are one-time and run manually
* All compute is Databricks serverless; tables and volumes are governed by Unity Catalog

## Repository Structure

```
FMCG-Data-Engineering-project/
├── setup/
│   ├── setup_catalog.ipynb              # Creates the fmcg catalog and bronze/silver/gold schemas
│   ├── dim_date_table_creation.ipynb    # Builds fmcg.gold.dim_date (monthly grain, 2024-01 → 2025-12)
│   └── utilities.ipynb                 # Shared schema-name variables, included via %run
├── dim_process/
│   ├── customer processing.ipynb        # customers → dim_customer (dedup, trim, city fixes)
│   ├── products_data_processing.ipynb   # products → dim_product (dedup, category title-casing, product_code)
│   └── pricing_data_processing.ipynb    # gross_price → monthly product prices (date & price cleanup)
└── fact_process/
    ├── order_processing.ipynb           # orders → fact_orders (full load, joins with products)
    └── incremental_load.ipynb           # orders → sb_fact_orders (incremental staging + merge pattern)
```

## Data Model (Gold Layer)

| Table | Type | Description |
| --- | --- | --- |
| `dim_date` | Dimension | Month-grain calendar with `date_key` (yyyymm), year, month, quarter, year_quarter |
| `dim_customer` | Dimension | Retail customers (customer_id, customer_name, city) |
| `dim_product` | Dimension | Products with categories and generated `product_code` |
| Pricing (silver) | Fact-like | Monthly `gross_price` per `product_id` |
| `fact_orders` / `sb_fact_orders` | Fact | Order lines (order_id, order_placement_date, customer_id, product_id, order_qty) |

## Tech Stack

* **Platform:** Databricks (notebooks on serverless compute)
* **Processing:** PySpark / Spark SQL
* **Storage & tables:** Delta Lake (Change Data Feed enabled) on Unity Catalog
* **Governance:** Unity Catalog (catalogs, schemas, tables, volumes)

## Orchestration with Databricks Jobs

The notebooks are not meant to be run by hand — they are wired up as **Databricks Jobs** so the pipeline runs whenever new data arrives, with no manual execution:

* **FMCG job** — the end-to-end orchestrator: `customer processing` → `products_data_processing` → `pricing_data_processing`, then `incremental_load` as the final task; the [pipeline statistics](#pipeline-statistics) below were measured on this job
* **Dimension processing job** — runs the `dim_process/` notebooks (customers, products, gross pricing) as dependent tasks
* **Fact processing job** — runs the `fact_process/` notebooks: `order_processing.ipynb` for the initial full load and `incremental_load.ipynb` to pick up each new batch
* **Combined job** — chains the two, refreshing dimensions first and then processing facts

Because fact ingestion is incremental and file-based — new order CSVs are dropped into the volume's `landing/` folder — running the fact job whenever new data arrives processes only the newly arrived batch (via the `staging_orders` table), merges it into Silver and Gold, and archives the files to `processed/`. Setup notebooks (`setup_catalog`, `dim_date_table_creation`) are one-time and run manually.

## Pipeline Statistics

All numbers below are measured on the workspace, with the **FMCG job** (serverless compute) as the orchestrator: dimension task run times come from the latest full run (Dec 25, 2026), and the incremental fact load run time from its latest successful batch run (Dec 23, 2026).

### Notebook run times & source tables

| Notebook (FMCG job task) | Source tables read | Tables written / merged | Run time |
| --- | --- | --- | --- |
| `customer processing` | 1 — customers CSVs (`source_data/raw/customers`) | `bronze.customers`, `silver.customers`, `gold.sb_dim_customers` → `dim_customers` | ~55 s |
| `products_data_processing` | 1 — products CSVs (`source_data/raw/products`) | `bronze.products`, `silver.products`, `gold.sb_dim_products` → `dim_products` | ~31 s |
| `pricing_data_processing` | 2 — gross_price CSVs + `silver.products` | `bronze.gross_price`, `silver.gross_price`, `gold.sb_dim_gross_price` → `dim_gross_price` | ~32 s |
| `incremental_load` | 3 — orders landing CSVs + `silver.products` + `gold.sb_fact_orders` | `bronze.orders` (append), `silver.orders`, `gold.sb_fact_orders`, `gold.fact_orders` | ~107 s |

### Table row counts (as of Dec 25, 2026)

| Layer | Table | Rows |
| --- | --- | --- |
| Bronze | `customers` | 39 |
| Bronze | `gross_price` | 108 |
| Bronze | `orders` | 62,477 |
| Bronze | `products` | 20 |
| Silver | `customers` | 35 |
| Silver | `gross_price` | 90 |
| Silver | `orders` | 48,645 |
| Silver | `products` | 18 |
| Gold | `dim_customers` | 53 |
| Gold | `dim_date` | 24 |
| Gold | `dim_gross_price` | 811 |
| Gold | `dim_products` | 415 |
| Gold | `fact_orders` | 96,727 |
| Gold | `sb_dim_customers` | 35 |
| Gold | `sb_dim_gross_price` | 90 |
| Gold | `sb_dim_products` | 18 |
| Gold | `sb_fact_orders` | 48,645 |

**Totals:** 4 source datasets (customers, products, gross_price, orders — 185 raw CSV files, of which 182 are daily order extracts), 17 pipeline tables across the three medallion layers, and **258,250 rows** in total (Bronze 62,644 · Silver 48,788 · Gold 146,818).

## Getting Started

1. Run `setup/setup_catalog.ipynb` once to create the `fmcg` catalog and the `bronze`, `silver`, `gold` schemas.
2. Run `setup/dim_date_table_creation.ipynb` to build the date dimension.
3. Run the dimension notebooks in `dim_process/` (customers, products, pricing) to populate the Silver/Gold dimension tables.
4. Run `fact_process/order_processing.ipynb` for the initial fact load, and `fact_process/incremental_load.ipynb` to pick up new files dropped into the orders `landing/` folder.

> Note: Raw CSV extracts must be present under `/Volumes/fmcg/source_data/raw/<source>/`. Catalog and data source names are parameterized via notebook widgets.

## Dataset

The raw dataset used by this project is included in the repo under [`data/raw/`](data/raw/), mirroring the Unity Catalog volume layout:

* `customers/customers.csv` — retail customers (~35 rows)
* `products/products.csv` — products with categories (20 rows, incl. 2 duplicates)
* `gross_price/gross_price.csv` — monthly gross prices per product (~100 rows, multiple date formats)
* `orders/` — daily order extracts (152 CSVs, Jul–Nov 2025 full load + the Dec 2025 incremental batch, ~93k order lines total); shown in their post-ingestion `processed/` location — move them to `landing/` to re-run the pipeline from scratch

To reproduce the pipeline, copy these folders into the volume's `raw/` path (order files into `orders/landing/`) and run the notebooks in the order given in [Getting Started](#getting-started).

## Author

**Muhammed Bilal** — [bilalxmhd](https://github.com/bilalxmhd)
