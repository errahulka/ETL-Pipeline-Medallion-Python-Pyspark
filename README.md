# PySpark Medallion ETL Pipeline

## Overview
This project demonstrates a **production-style ETL pipeline built using PySpark**, following the **Medallion Architecture (Bronze → Silver → Gold)**.

The pipeline ingests raw CSV files, performs data validation and cleansing, applies **hash-based deduplication using window functions**, captures rejected records, and produces analytics-ready datasets.

---

## Architecture

Bronze (Raw CSV Files)  
→ Silver (Cleaned, Validated, Deduplicated)  
→ Gold (Business-Ready Data)

---

## Key Features

- PySpark DataFrame API (no UDFs)
- Schema inference at Bronze layer
- Validation & reject handling
- Hash-based deduplication using window functions
- Deterministic record selection
- Medallion (Bronze / Silver / Gold) design
- SQL & Snowflake-compatible logic

---

## Folder Structure

bronze/ # Raw input CSV files
silver/ # Clean data and rejects (Spark output)
gold/ # Business-ready data (Spark output)
config/ # YAML-based configuration