# Enterprise Data Lakehouse & Real-Time ETL Pipeline

An end-to-end, open-source data engineering project designed to demonstrate the construction of a scalable-style data pipeline using batch processing, event ingestion, data lake storage, data quality validation, and analytical querying.

The project is implemented locally using Docker and Python and is designed to run on a Windows 11 development machine without requiring a paid cloud platform.

> **Project Status:** Part 1 — Batch data lakehouse pipeline completed.
> Part 2 — Kafka + Spark Structured Streaming integration is being implemented and evaluated.

---

## Architecture

```text
                         DATA SOURCES
                              │
                 ┌────────────┴────────────┐
                 │                         │
             PostgreSQL                CSV / Files
                 │                         │
                 └────────────┬────────────┘
                              │
                              ▼
                     INGESTION / EVENTS
                              │
                         Apache Kafka
                              │
                              ▼
                    ┌───────────────────┐
                    │      MinIO        │
                    │   Data Lake       │
                    │   S3 Compatible   │
                    └─────────┬─────────┘
                              │
                              ▼
                    ┌───────────────────┐
                    │   Bronze Layer    │
                    │     Raw Data      │
                    └─────────┬─────────┘
                              │
                              ▼
                    ┌───────────────────┐
                    │   Silver Layer   │
                    │ Cleaned & Validated│
                    └─────────┬─────────┘
                              │
                              ▼
                    ┌───────────────────┐
                    │    Gold Layer    │
                    │ Aggregated /      │
                    │ Analytics Ready   │
                    └─────────┬─────────┘
                              │
                    ┌─────────┴─────────┐
                    │                   │
                    ▼                   ▼
              PostgreSQL             DuckDB
           Analytical Storage      Ad-hoc Queries
```

The real-time extension adds:

```text
Real-Time Events
       │
       ▼
Apache Kafka
       │
       ▼
Spark Structured Streaming
       │
       ▼
Data Lake / Silver / Gold
```

---

## Project Objectives

The project was developed to demonstrate practical understanding of:

* Data ingestion
* ETL / ELT pipeline design
* Data lake architecture
* Medallion architecture
* Batch processing
* Real-time event ingestion
* Stream processing
* Data quality validation
* Columnar data storage
* Analytical querying
* Containerized infrastructure
* Reproducible local development
* Separation of raw, cleaned, and analytical datasets

---

## Technology Stack

| Technology                       | Purpose                                        |
| -------------------------------- | ---------------------------------------------- |
| **Python 3.13**                  | Pipeline development and automation            |
| **Apache Spark / PySpark 4.2.0** | Batch and streaming data processing            |
| **Apache Kafka 4.0.2**           | Event ingestion and real-time data streaming   |
| **PostgreSQL 18.6**              | Operational/source database                    |
| **MinIO**                        | S3-compatible object storage / data lake       |
| **Parquet**                      | Columnar data storage                          |
| **PyArrow 21.0.0**               | Parquet/data processing support                |
| **DuckDB 1.5.5**                 | Analytical querying                            |
| **Pandas 2.3.2**                 | Data generation and supporting data operations |
| **Docker**                       | Containerization                               |
| **Docker Compose**               | Local multi-service infrastructure             |
| **MinIO**                        | S3-compatible interaction with MinIO           |
| **python-dotenv**                | Environment configuration                      |

No proprietary cloud platform is required to run the development environment.

---

# Data Architecture

## Medallion Architecture

The data lake follows a three-layer architecture.

### Bronze Layer

Contains raw or minimally processed data.

Characteristics:

* Preserves source information
* Minimal transformation
* Provides a recoverable raw representation
* Serves as the starting point for downstream processing

```text
Source Data
    ↓
Bronze
```

### Silver Layer

Contains cleaned and validated datasets.

Processing includes:

* Data type normalization
* Missing-value handling
* Duplicate detection
* Data validation
* Standardization
* Transformation of raw records

```text
Bronze
   ↓
Cleaning
   ↓
Validation
   ↓
Silver
```

### Gold Layer

Contains curated analytical datasets.

Processing includes:

* Aggregations
* Business-oriented transformations
* Analytical metrics
* Preparation for downstream analytics

```text
Silver
   ↓
Aggregation
   ↓
Gold
```

---

# Batch Data Pipeline

The batch pipeline follows:

```text
Source
  ↓
Ingestion
  ↓
Bronze
  ↓
PySpark Transformation
  ↓
Silver
  ↓
Aggregation
  ↓
Gold
  ↓
Analytics
```

Apache Spark is used for the transformation layer, allowing the same processing logic to be extended toward larger distributed environments.

---

# Real-Time Data Pipeline

The real-time component uses Apache Kafka as the event ingestion layer.

```text
Event Producer
      │
      ▼
Apache Kafka Topic
      │
      ▼
Spark Structured Streaming
      │
      ▼
Transformation
      │
      ▼
Data Lake
      │
      ▼
Silver / Gold
```

Kafka provides the event-streaming layer, while Spark Structured Streaming processes incoming events incrementally.

---

# Data Quality

Data quality validation is included as a dedicated part of the pipeline.

The project checks for issues such as:

* Missing values
* Duplicate records
* Invalid fields
* Invalid data types
* Invalid dates
* Inconsistent records
* Unexpected values

The objective is to prevent low-quality records from silently propagating into analytical datasets.

Example conceptual flow:

```text
Raw Data
    │
    ▼
Quality Checks
    │
    ├── Valid ──────► Silver
    │
    └── Invalid ────► Rejected / Logged
```

---

# Storage Format

The pipeline uses **Apache Parquet** for processed datasets.

Parquet provides a column-oriented format suitable for analytical workloads and works directly with tools such as Spark and DuckDB.

Example:

```text
data/
│
├── bronze/
│   └── ...
│
├── silver/
│   └── ...
│
└── gold/
    └── ...
```

---

# Analytical Layer

DuckDB is used to query processed Parquet datasets locally.

Example:

```sql
SELECT *
FROM read_parquet('data/gold/*.parquet')
LIMIT 10;
```

This provides a lightweight analytical interface without requiring a separate enterprise-scale warehouse for local development.

---

# Infrastructure

The core infrastructure is containerized using Docker Compose.

```text
Docker Compose
│
├── Apache Kafka
├── PostgreSQL
└── MinIO
```

The Python/Spark processing layer runs from the local development environment.

This approach keeps the project reproducible and avoids requiring paid cloud resources during development.

---

# Project Structure

```text
project/
│
├── config/
│
├── data/
│   ├── bronze/
│   ├── silver/
│   └── gold/
│
├── docs/
│
├── logs/
│
├── scripts/
│   ├── check_stack.ps1
│   ├── create_topic.ps1
│   ├── run_batch.ps1
│   └── run_stream.ps1
│
├── sql/
│
├── src/
│   ├── batch_pipeline.py
│   ├── stream_pipeline.py
│   ├── produce_stream.py
│   ├── generate_data.py
│   ├── quality_checks.py
│   ├── load_postgres.py
│   ├── upload_to_minio.py
│   ├── query_gold.py
│   └── config.py
│
├── tests/
│
├── docker-compose.yml
├── requirements.txt
├── .env.example
├── .gitignore
└── README.md
```

---

# Prerequisites

The project is designed for local development.

Required:

* Windows 11
* Python 3.13
* Java 17+
* Docker Desktop
* Docker Compose
* Git
* VS Code or another code editor

Recommended hardware for the local development environment:

* Intel Core i7 or equivalent
* 8 GB RAM or more
* At least 15–20 GB available disk space

---

# Installation

## 1. Clone the repository

```powershell
git clone <YOUR-GITHUB-REPOSITORY-URL>
cd project
```

## 2. Create a virtual environment

```powershell
py -3.13 -m venv .venv
```

Activate it:

```powershell
.\.venv\Scripts\Activate.ps1
```

Verify:

```powershell
python --version
```

Expected:

```text
Python 3.13.x
```

---

## 3. Install Python dependencies

```powershell
python -m pip install --upgrade pip
pip install -r requirements.txt
```

---

## 4. Configure environment variables

Copy:

```text
.env.example
```

to:

```text
.env
```

Then configure the required local connection parameters.

Do not commit `.env` to GitHub.

---

# Start the Infrastructure

Start the local services:

```powershell
docker compose up -d
```

Check the services:

```powershell
docker compose ps
```

Expected services include:

```text
octave-kafka
octave-postgres
octave-minio
```

Check resource usage:

```powershell
docker stats --no-stream
```

---

# Run the Batch Pipeline

Generate or load the source data:

```powershell
python src/generate_data.py
```

Run the batch pipeline:

```powershell
python src/batch_pipeline.py
```

The pipeline processes the data through:

```text
Source
  ↓
Bronze
  ↓
Silver
  ↓
Gold
```

---

# Run Data Quality Checks

Execute:

```powershell
python src/quality_checks.py
```

Review the generated validation results.

The checks are intended to verify that the data entering downstream analytical layers satisfies the defined quality conditions.

---

# Query the Gold Layer

Run:

```powershell
python src/query_gold.py
```

DuckDB can also query Parquet datasets directly.

Example:

```sql
SELECT *
FROM read_parquet('data/gold/*.parquet')
LIMIT 20;
```

---

# Kafka Streaming

Create the Kafka topic using the provided script:

```powershell
.\scripts\create_topic.ps1
```

Start the event producer:

```powershell
python src/produce_stream.py
```

The producer generates simulated real-time events and publishes them to Kafka.

---

# Spark Structured Streaming

Start the streaming pipeline:

```powershell
python src/stream_pipeline.py
```

The streaming architecture is:

```text
Producer
   ↓
Kafka
   ↓
Spark Structured Streaming
   ↓
Transformation
   ↓
Data Lake
```

Spark Structured Streaming provides an incremental processing model for continuously arriving data.

---

# Verification

The following checks can be used to verify the system.

### Infrastructure

```powershell
docker compose ps
```

### Kafka

Verify that the Kafka container is running and that the expected topic exists.

### PostgreSQL

Verify source/loaded records using SQL queries.

### MinIO

Open the MinIO console and verify the configured bucket and objects.

### Bronze

Verify raw Parquet files exist.

### Silver

Verify cleaned and validated Parquet datasets exist.

### Gold

Verify aggregated analytical datasets exist.

### Data Quality

Run:

```powershell
python src/quality_checks.py
```

### Analytics

Query Gold datasets using DuckDB.

---

# Design Principles

The project follows several practical data engineering principles:

### 1. Separation of concerns

Each stage has a specific responsibility:

```text
Ingestion
   ↓
Storage
   ↓
Transformation
   ↓
Validation
   ↓
Analytics
```

### 2. Reproducibility

Infrastructure is defined through Docker Compose so the required services can be recreated consistently.

### 3. Layered data processing

Raw, cleaned, and analytical datasets are separated through the Bronze/Silver/Gold model.

### 4. Batch + streaming

The architecture supports both historical batch workloads and continuously arriving event data.

### 5. Data quality

Validation is treated as a pipeline component rather than an afterthought.

---

# Future Improvements

Possible production-oriented extensions include:

* Schema registry for Kafka events
* Kafka topic partitioning
* Multiple Kafka brokers
* Spark cluster deployment
* Distributed MinIO deployment
* Automated orchestration
* Advanced monitoring
* Centralized logging
* Data lineage
* Schema evolution
* Incremental processing using watermarks
* Cloud deployment using Azure/AWS
* Automated CI/CD
* Unit and integration test expansion

These are intentionally outside the lightweight local implementation so the project remains practical on a personal development machine.

---

# Key Learning Outcomes

Through this project, I developed practical understanding of:

* Designing end-to-end data pipelines
* Batch ETL with PySpark
* Real-time event ingestion with Kafka
* Spark Structured Streaming
* Data lake architecture
* Bronze/Silver/Gold data organization
* Object storage using S3-compatible APIs
* Parquet-based analytical storage
* Data quality validation
* PostgreSQL data integration
* Analytical querying with DuckDB
* Containerized infrastructure
* Reproducible local data engineering environments

---

# Project Roadmap

### Part 1 — Completed

* [x] Local infrastructure
* [x] PostgreSQL source integration
* [x] Kafka infrastructure
* [x] MinIO data lake
* [x] Batch ingestion
* [x] PySpark transformations
* [x] Bronze layer
* [x] Silver layer
* [x] Gold layer
* [x] Parquet storage
* [x] Data-quality validation
* [x] DuckDB analytical queries

### Part 2 — In Progress

* [ ] Kafka event production
* [ ] Spark Structured Streaming
* [ ] Real-time transformations
* [ ] Streaming output to the data lake
* [ ] End-to-end batch + streaming integration
* [ ] Final performance evaluation
* [ ] Final architecture documentation

---

# Author

**Asitha Kodi**

Final Year Electrical and Information Engineering Undergraduate
University of Ruhuna

Interested in:

* Data Engineering
* Cloud Computing
* Distributed Systems
* Network & Cloud Security
* AI/ML Systems

---

## Disclaimer

This is an educational and portfolio project developed using simulated/locally generated data. It is not an implementation using proprietary John Keells Group or OCTAVE data.

The architecture is designed to demonstrate data engineering concepts and can be extended toward larger production environments.
