# Edtech-cdc-lakehouse
Real-time CDC pipeline: Postgres → Debezium → Kafka → Spark Streaming → Apache Iceberg, with dbt + Airflow. Synthetic edtech data.


# Real-time CDC Lakehouse

A change-data-capture pipeline that streams row-level changes (inserts, updates, deletes) from Postgres into Apache Iceberg tables, with correct handling of duplicates, late events and schema changes.

## Problem

Analytics on top of an operational database usually means either querying production directly or waiting for a nightly batch dump. This project captures changes as they happen and keeps a lakehouse in sync, while keeping history (not just the latest state) available for reporting.

The domain is a simulated edtech lead funnel (lead → contacted → demo booked → demo done → enrolled / lost, plus payments and refunds). **All data is synthetic**, generated with Faker. No proprietary data is used.

## Architecture

```
Generator (Faker) -> Postgres -> Debezium -> Kafka -> Spark Structured Streaming
                                                           |
                                          Iceberg on MinIO (Bronze -> Silver)
                                                           |
                                                 dbt + Trino (Gold)
                                                           |
                                                       Airflow
```

```mermaid
flowchart LR
    subgraph SRC["Source"]
        GEN["Faker generator"] --> PG[("Postgres<br/>wal_level=logical")]
    end
    subgraph STR["Streaming"]
        PG -->|WAL| DBZ["Debezium<br/>(Kafka Connect)"]
        DBZ --> K["Kafka / Redpanda<br/>topic per table"]
    end
    subgraph LH["Lakehouse: Iceberg on MinIO"]
        K --> SP["Spark Structured<br/>Streaming"]
        SP -->|append| BR[("Bronze<br/>raw CDC events")]
        SP -->|"foreachBatch MERGE"| SI[("Silver<br/>current state")]
        SI --> DBT["dbt + Trino"]
        DBT --> GO[("Gold<br/>funnel, revenue,<br/>counsellor performance")]
    end
    AF["Airflow"] -.->|hourly build| DBT
    AF -.->|maintenance + reconciliation| SI
```

| Layer | Component | Role |
|---|---|---|
| Source | Postgres | Lead-funnel OLTP tables (synthetic) |
| Capture | Debezium | Reads WAL, emits before/after/op/lsn |
| Transport | Kafka/Redpanda | Durable, replayable event log |
| Bronze | Iceberg | Every CDC event, append-only |
| Silver | Iceberg | Latest state; updates applied only if incoming lsn is newer |
| Gold | dbt | SCD2 history and funnel marts |

## Design decisions

- **Log-based CDC (Debezium) over polling:** captures deletes and intermediate updates without extra load on the source tables.
- **Bronze:** append-only raw CDC events, partitioned by date.
- **Silver:** `MERGE INTO` via `foreachBatch`. Events are deduplicated per batch by latest LSN, and an update is applied only if the incoming LSN is newer than the stored one. `op = d` deletes the row.
- **Gold:** dbt models on Trino, including an SCD Type 2 lead status history, daily funnel, revenue by course and counsellor performance.
- **Iceberg** for ACID merges, schema evolution and time travel.
- **Data quality:** dbt tests (unique, not_null, relationships, accepted_values, freshness) and a daily reconciliation of Postgres row counts against Silver.
- **Table maintenance:** scheduled Iceberg compaction (`rewrite_data_files`) and snapshot expiry.

## Failure scenarios

The pipeline is designed to stay correct under:

- Job kill and restart (no duplicate rows, recovered from checkpoint)
- Late and out-of-order events
- Source schema change (`ALTER TABLE ADD COLUMN`)
- Hard deletes on the source

## Tech stack

Postgres, Debezium, Kafka (Redpanda on low-RAM machines), Spark 3.5 Structured Streaming, Apache Iceberg, MinIO, Trino, dbt, Airflow, Docker Compose, pytest, GitHub Actions
