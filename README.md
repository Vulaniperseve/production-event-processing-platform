# Production Event Processing Platform

An end-to-end data engineering platform for market data, covering batch ingestion, streaming, a data lake, cloud publishing, monitoring and CI/CD.

> Source code is private. Access is available to recruiters and hiring teams on request.

## What it does

- Ingests market data from a REST API and preserves every raw response
- Validates records and quarantines bad ones, with full lineage
- Loads clean events into PostgreSQL without duplicates and builds an SQL analytics layer
- Streams price ticks through Kafka and Spark Structured Streaming
- Builds a Bronze → Silver → Gold data lake, published to Amazon S3 and queryable with Athena
- Monitors freshness, quality and streaming lag, with alerts
- Shows the pipeline and results in a live dashboard

## Architecture

```mermaid
flowchart LR
  A[REST API] --> B[Raw storage] --> C[Validation] --> D[(PostgreSQL)] --> E[Analytics]
  C --> Q[Quarantine]
  B --> L["Spark data lake: Bronze (raw), Silver (clean), Gold (summaries)"]
  L -->|copy of all three layers| S[(Amazon S3)]
  S -->|queries Gold| Q2[Athena]
  A -->|replay or live prices| K[Kafka] --> T[Spark Streaming] --> D
```

## Highlights

- Ingesting 10,000 records end to end went from 33.2 s to 1.4 s (24× faster)
- A replay of 1,170 ticks was delivered and stored exactly once
- Unit, integration and Spark tests run in GitHub Actions, along with security scans
- AWS infrastructure is defined in Terraform with least-privilege access

## Tech stack

Python · SQL · Apache Kafka · Apache Spark / PySpark · Apache Airflow · PostgreSQL · AWS (S3, IAM, Glue, Athena) · Terraform · Docker · Prometheus · Grafana · Streamlit · GitHub Actions

## Author

**Vulani Makwakwa** · B.Eng.Tech Computer Engineering (CPUT, 2026) · Cape Town · [GitHub](https://github.com/Vulaniperseve) · [LinkedIn](https://www.linkedin.com/in/vulani-makwakwa-24229a23a/)

© 2026 Vulani Makwakwa. All rights reserved.
