import json
from datetime import datetime, timezone

import pytest
from pyspark.sql import SparkSession

from tables import TABLES
from transforms import latest_rows

SCHEMA = (
    "source_table STRING, op STRING, lsn BIGINT, event_ts TIMESTAMP, "
    "payload STRING, kafka_offset BIGINT"
)
ISO_TIME = "2026-12-24T03:00:00.000000Z"


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder.master("local[1]")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


def event(op, lsn, offset, status="new", lead_id=1, table="leads", created_at=ISO_TIME):
    row = {"lead_id": lead_id, "status": status, "created_at": created_at}
    payload = {
        "before": row if op == "d" else None,
        "after": None if op == "d" else row,
    }
    return (table, op, lsn, datetime(2026, 12, 24), json.dumps(payload), offset)


def latest_leads(spark, *events):
    df = spark.createDataFrame(list(events), SCHEMA)
    return latest_rows(df, "leads", TABLES["leads"]).collect()


def test_highest_lsn_wins_when_events_arrive_out_of_order(spark):
    rows = latest_leads(
        spark,
        event("u", lsn=30, offset=1, status="contacted"),
        event("c", lsn=10, offset=2, status="new"),
    )
    assert [(r["status"], r["_lsn"]) for r in rows] == [("contacted", 30)]


def test_delete_is_flagged_and_keeps_last_values(spark):
    rows = latest_leads(
        spark,
        event("c", lsn=10, offset=1),
        event("d", lsn=20, offset=2, status="lost"),
    )
    assert [(r["is_deleted"], r["status"]) for r in rows] == [(True, "lost")]


def test_redelivered_event_gives_one_row(spark):
    rows = latest_leads(
        spark, event("c", lsn=10, offset=1), event("c", lsn=10, offset=2)
    )
    assert len(rows) == 1


def test_iso_and_microsecond_timestamps_parse_the_same(spark):
    micros = int(datetime(2026, 12, 24, 3, tzinfo=timezone.utc).timestamp() * 1_000_000)
    rows = latest_leads(
        spark,
        event("c", lsn=10, offset=1, lead_id=1),
        event("c", lsn=11, offset=2, lead_id=2, created_at=micros),
    )
    assert {r["created_at"] for r in rows} == {datetime(2026, 12, 24, 3)}


def test_other_tables_are_ignored(spark):
    assert latest_leads(spark, event("c", lsn=10, offset=1, table="students")) == []
