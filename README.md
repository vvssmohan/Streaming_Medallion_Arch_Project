# 🍕 FoodRush India — Real-Time Food Delivery Data Pipeline
# Streaming_Medallion_Arch_Project

An end-to-end **Databricks Structured Streaming** project that simulates a live food-delivery order feed and processes it through a **Medallion Architecture** (Bronze → Silver → Gold) using **Spark Structured Streaming**, **Auto Loader**, and **Delta Lake**.

---

## 📐 Architecture

```
┌────────────────────┐      ┌──────────────────────┐      ┌───────────────────────┐      ┌───────────────────────────┐
│  00. Data Generator │ ───▶ │   01. Bronze Layer    │ ───▶ │   02. Silver Layer     │ ───▶ │    03. Gold Layer          │
│  Simulated live      │      │  Raw Ingestion         │      │  Cleaning & Enrichment │      │  Business Aggregations     │
│  CSV order feed      │      │  (Auto Loader)         │      │  (Delta Streaming)     │      │  (Batch Read)              │
└────────────────────┘      └──────────────────────┘      └───────────────────────┘      └───────────────────────────┘
   Landing Zone (CSV)          Bronze Delta Table            Silver Delta Table              3 Gold Delta Tables
```

The pipeline follows the **Bronze / Silver / Gold Medallion pattern**:

| Layer | Purpose | Read Mode | Write Mode |
|-------|---------|-----------|------------|
| 🥉 **Bronze** | Raw, untransformed ingestion — exact copy of source files + ingestion metadata | Streaming (`cloudFiles` / Auto Loader) | Streaming append |
| 🥈 **Silver** | Cleaned, typed, and enriched row-level data — casts types, handles nulls, computes business fields | Streaming (Delta stream) | Streaming append |
| 🥇 **Gold** | Aggregated, business-ready tables for dashboards & reporting | Batch (`spark.read`) | Batch overwrite |

---

## 📓 Notebooks

| # | Notebook | Description |
|---|----------|-------------|
| `00` | **Data Generator — Simulated Live Feed** | Continuously writes randomized food delivery order CSV files into a landing zone every 10 seconds, simulating a real-time order stream. |
| `01` | **Bronze Layer — Raw Ingestion with Auto Loader** | Uses Spark Auto Loader (`cloudFiles`) to auto-detect and ingest new CSV files from the landing zone into a Bronze Delta table, tagging each record with ingestion metadata. |
| `02` | **Silver Layer — Cleaning & Transformation** | Streams from the Bronze Delta table, casts columns to proper types, handles nulls (e.g. cancelled orders), and computes business fields like `subtotal`, `gst_amount`, `total_amount`, and delivery/order flags. |
| `03` | **Gold Layer — Business Aggregations** | Batch-reads the Silver Delta table and builds three business-ready Gold tables: city revenue, restaurant performance, and payment mode insights. |

---

## 🧾 Dataset

Simulated **FoodRush India** food delivery orders across major Indian cities (Hyderabad, Mumbai, Bangalore, Pune, Chennai), covering:

- Order & customer identifiers
- Restaurant name & cuisine type
- Food item, quantity, pricing
- Delivery fee, payment mode, delivery status
- Delivery time (minutes) and customer rating

---

## 🔧 Transformations & Business Logic (Silver Layer)

- Combines `order_date` + `order_time` into a proper `order_timestamp`
- Casts all raw string fields to correct types (Integer, Double, Date, Timestamp)
- Handles nulls for cancelled orders (no delivery time / rating)
- Computes:
  - `subtotal` = quantity × item_price
  - `gst_amount` = 18% GST on subtotal
  - `total_amount` = subtotal + delivery fee + GST
- Derives flags: `is_cancelled`, `is_late_delivery` (>45 min), `order_size` (Small/Medium/Large)

---

## 📊 Gold Tables (Business Outputs)

| Table | Business Question Answered |
|-------|------------------------------|
| `gold_city_revenue` | Which cities generate the most orders and revenue? |
| `gold_restaurant_performance` | Which restaurants perform best by revenue, rating, and delivery speed? |
| `gold_payment_insights` | Which payment methods do customers prefer, and how much revenue do they drive? |

---

## 🛠️ Tech Stack

- **Apache Spark Structured Streaming**
- **Databricks Auto Loader** (`cloudFiles`)
- **Delta Lake** (streaming + batch read/write, checkpointing, schema evolution)
- **PySpark** (DataFrame API, window/aggregate functions)
- **Databricks File System (DBFS) / Unity Catalog Volumes**

---

## ▶️ How to Run

1. Run **`00_data_generator_streaming`** first — it continuously writes new order files into the landing zone. Stop it manually (Interrupt) once you have enough sample data.
2. Run **`01_bronze_ingestion`** — Auto Loader detects and ingests all files currently in the landing zone into the Bronze Delta table.
3. Run **`02_silver_transformation`** — streams new Bronze records, cleans and enriches them, and writes to the Silver Delta table.
4. Run **`03_gold_aggregation`** — batch-aggregates the Silver table into the three Gold business tables and displays the final dashboards.

> ⚠️ Each notebook must be run in order (00 → 01 → 02 → 03) since each layer depends on Delta tables/checkpoints created by the previous one.

---

## 📁 Project Structure

```
├── 00_data_generator_streaming.ipynb   # Simulated live order feed
├── 01_bronze_ingestion.ipynb           # Raw ingestion via Auto Loader
├── 02_silver_transformation.ipynb      # Cleaning, typing, enrichment
└── 03_gold_aggregation.ipynb           # Business aggregations & dashboards
```

---

## 💡 Key Concepts Demonstrated

- Incremental file detection with **Auto Loader** (schema inference/storage, checkpointing)
- **Streaming-to-streaming** pipelines (Bronze → Silver via Delta streaming reads)
- **Streaming-to-batch** handoff (Silver → Gold via batch aggregation)
- Exactly-once processing guarantees via Delta checkpoints
- Medallion Architecture best practices (raw vs. cleaned vs. aggregated layers)
