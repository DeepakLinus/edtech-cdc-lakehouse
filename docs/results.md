# Results

Measured on 23-24 December 2026 in a 2-core, 8 GB GitHub Codespace with synthetic data.
These numbers show how the design behaves; they are not a production benchmark.

## Performance

| Measurement | Result |
|---|---|
| Postgres commit to readable in Bronze (5 s micro-batches, 1,575 events) | p50 6.3 s, p95 8.7 s, max 9.4 s |
| Catch-up of 15,778 events into Bronze, including Spark startup | 37.8 s |
| Merge of the same 15,778 events into Silver, including Spark startup | 50.2 s |
| Full Airflow run with 164 new events, Bronze to Gold | 3 min 25 s |
| Bronze compaction | 8 to 3 files, 123,432 to 92,391 bytes |

Latency can be measured again with `bash scripts/measure_latency.sh`.

## Failure tests

After each recovery, all rows in all 7 tables matched Postgres.

| Test | What happened |
|---|---|
| Kafka Connect stopped during writes | The replication slot retained 226 kB of WAL; 104 of 104 pending lead events arrived after restart |
| Silver job killed mid-batch | `leads` had 70 missing and 40 stale rows; both were 0 after restart |
| Silver replayed from the start | 708 events reprocessed with no change to the data |
| 118 old lead events redelivered | 65 were stale and ignored; 11 of those belonged to deleted leads, which stayed deleted |
| Column added in Postgres | Reached Silver without a rebuild |
| 5 Silver rows corrupted on purpose | Row counts still matched, but the value check failed, the DAG stopped and Gold was not touched; fixed with an Iceberg snapshot rollback |
