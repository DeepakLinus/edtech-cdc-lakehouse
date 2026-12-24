#!/usr/bin/env bash
# Time from the Postgres commit until the row is readable in Bronze.
set -euo pipefail
trap 'docker rm -f bronze_live >/dev/null 2>&1 || true' EXIT

docker compose stop trino
docker compose run --rm -d --name bronze_live spark /app/bronze.py --every 5
sleep 45
python generator/generate.py --rate 20 --max-actions 40   # warm-up, not measured
sleep 15

START=$(date -u +"%Y-%m-%d %H:%M:%S")
python generator/generate.py --rate 20 --max-actions 1000
sleep 20
docker stop bronze_live

docker compose up -d trino
timeout 180 bash -c 'until docker compose exec -T trino trino --execute "SELECT 1" >/dev/null 2>&1; do sleep 3; done' </dev/null

SQL=$(cat <<SQLEND
WITH events AS (
    SELECT event_ts, ingested_at FROM lake.bronze.cdc_events
    WHERE event_ts >= TIMESTAMP '$START UTC'
),
batches AS (
    -- ingested_at is the batch start, so use the Iceberg commit that followed it
    SELECT b.ingested_at, min(s.committed_at) AS committed_at
    FROM (SELECT DISTINCT ingested_at FROM events) b
    JOIN lake.bronze."cdc_events\$snapshots" s ON s.committed_at >= b.ingested_at
    GROUP BY b.ingested_at
),
delays AS (
    SELECT date_diff('millisecond', e.event_ts, b.committed_at) / 1000.0 AS seconds
    FROM events e JOIN batches b ON b.ingested_at = e.ingested_at
)
SELECT count(*) AS events,
       (SELECT count(*) FROM batches) AS batches,
       round(approx_percentile(seconds, 0.5), 1) AS p50_sec,
       round(approx_percentile(seconds, 0.95), 1) AS p95_sec,
       round(max(seconds), 1) AS max_sec
FROM delays
SQLEND
)
docker compose exec -T trino trino --output-format ALIGNED --execute "$SQL"
