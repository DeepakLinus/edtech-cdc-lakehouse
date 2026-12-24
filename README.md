# CDC Lakehouse

[![CI](https://github.com/DeepakLinus/edtech-cdc-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/DeepakLinus/edtech-cdc-lakehouse/actions/workflows/ci.yml)

Streams every insert, update and delete from a Postgres CRM database into Apache Iceberg,
and builds tested reporting tables on top. All data is synthetic.

## Problem

Polling a source database misses deletes and the status changes between two polls. Reports
built on it cannot show how a lead moved through the funnel. This project captures each
change from the Postgres write-ahead log, keeps the full history, and only publishes
reporting tables when they match the source.

## Architecture

```
generator -> Postgres -> Debezium -> Kafka (Redpanda)
                                        |
                                        v
                         Spark Structured Streaming
                                        |
             Bronze: every change event, raw JSON, append only
                                        |
             Silver: current state per record (MERGE by LSN)
                                        |
                 reconcile: every row compared with Postgres
                                        |
             Gold: dbt models on Trino (SCD Type 2, facts)

Storage: Apache Iceberg on MinIO     Orchestration: Airflow
```
```mermaid
flowchart LR
    subgraph SRC["Source"]
        GEN["Faker generator"] --> PG[("Postgres<br/>wal_level=logical")]
    end

    subgraph STR["Streaming"]
        DBZ["Debezium<br/>(Kafka Connect)"] --> RP["Kafka (Redpanda)<br/>topic per table"]
    end

    subgraph LH["Lakehouse: Iceberg on MinIO"]
        BR[("Bronze<br/>raw JSON events")]
        SV[("Silver<br/>current state")]
        REC{"Reconcile<br/>every row"}
        GD[("Gold<br/>SCD Type 2, facts")]
        BR -->|"Spark MERGE by LSN"| SV
        SV --> REC
        REC -->|"pass: dbt on Trino"| GD
        BR -->|"status history"| GD
    end

    PG -->|"WAL"| DBZ
    RP -->|"Spark Structured Streaming"| BR
    PG -.->|"compare"| REC
    AF["Airflow"] -.->|"hourly pipeline, daily maintenance"| LH

    classDef bronze fill:#8c5a2b,stroke:#5c3a1a,color:#ffffff
    classDef silver fill:#6b7280,stroke:#4b5563,color:#ffffff
    classDef gold fill:#a16207,stroke:#713f12,color:#ffffff
    class BR bronze
    class SV silver
    class GD gold
```

## Results

| Measurement | Result |
|---|---|
| Postgres commit to readable in Bronze | p50 6.3 s, p95 8.7 s |
| Catch-up of 15,778 events through Bronze and Silver | 88 s |
| Recovery after killing a job mid-batch | every row matches Postgres |

Measured on a 2-core Codespace. Details and failure tests: [docs/results.md](docs/results.md)

## Design decisions

- **Raw JSON in Bronze.** A schema change cannot break ingestion, and Silver can be rebuilt.
- **Order by LSN, not by time.** An event only updates a row if its log position is newer, so
  duplicates and late events are safe.
- **Soft deletes in Silver.** Removing the row would let a late update bring it back.
- **Compare values, not counts.** Five corrupted rows kept the same row count and were still caught.
- **History from Bronze, current state from Silver.** A dbt test checks that the two agree.
- **Money in integer paise**, and reporting days in IST.

## Run it

Needs Docker, Python 3 and about 8 GB of RAM.

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt uv
uv venv --python 3.12 .venv-dbt
uv pip install --python .venv-dbt/bin/python -r transform/requirements.txt
uv venv --python 3.12 .venv-airflow
uv pip install --python .venv-airflow/bin/python -r requirements-airflow.txt \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.4.1/constraints-3.12.txt"

docker compose up -d --wait
python scripts/create_bucket.py
python generator/generate.py --rate 20 --max-actions 300
python scripts/register_connector.py

source scripts/airflow_env.sh
af db migrate
af dags reserialize
af dags test lakehouse_pipeline
```

Stop everything with `docker compose --profile query down`.

## Tests

- `bash scripts/test.sh` runs the Silver unit tests inside the Spark image the jobs use.
- `dbt build` runs 14 data tests on every pipeline run.
- CI runs lint, unit tests, `dbt parse` and a DAG import check on every push.

## Limits

- Gold refreshes hourly; only Bronze has a live streaming mode.
- Leads that existed before CDC started have no earlier status history.
- Reconciliation compares with the live database, so it expects no writes during a run.
- Gold tables are fully rebuilt each run, which is fine at this size but not at scale.
