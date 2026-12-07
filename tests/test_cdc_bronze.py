"""Extraction de l'enveloppe Debezium vers les colonnes Bronze, sur le vrai moteur Spark."""

import json

import pytest

from streaming.cdc_to_bronze import bronze_name, parse_cdc_events

ROW = {"order_id": "o1", "order_status": "delivered"}


def envelope(op, before=None, after=None, lsn=100, snapshot="false"):
    return json.dumps(
        {
            "before": before,
            "after": after,
            "op": op,
            "ts_ms": 1700000000500,
            "source": {"lsn": lsn, "ts_ms": 1700000000000, "snapshot": snapshot},
        }
    )


def kafka_rows(spark, messages):
    """Imite les colonnes que renvoie la source Kafka de Spark."""
    return spark.createDataFrame(
        [
            (json.dumps({"order_id": "o1"}).encode(), msg.encode() if msg else None, 0, i, None)
            for i, msg in enumerate(messages)
        ],
        "key binary, value binary, partition int, offset long, timestamp timestamp",
    )


@pytest.fixture
def events(spark):
    messages = [
        envelope("r", after=ROW, lsn=50, snapshot="true"),
        envelope("c", after=ROW, lsn=100),
        envelope("u", before=ROW, after={**ROW, "order_status": "shipped"}, lsn=200),
        envelope("d", before=ROW, lsn=300),
    ]
    return {r.op: r for r in parse_cdc_events(kafka_rows(spark, messages)).collect()}


def test_each_operation_is_extracted(events):
    assert set(events) == {"r", "c", "u", "d"}


def test_log_position_and_timestamps_are_numeric(events):
    assert events["u"].source_lsn == 200
    assert events["u"].source_ts_ms == 1700000000000
    assert events["u"].event_ts_ms == 1700000000500


def test_snapshot_flag_separates_initial_load_from_changes(events):
    assert events["r"].is_snapshot is True
    assert events["c"].is_snapshot is False


def test_insert_has_no_before_image_and_delete_has_no_after_image(events):
    assert events["c"].before_json is None
    assert json.loads(events["c"].after_json) == ROW
    assert events["d"].after_json is None
    assert json.loads(events["d"].before_json) == ROW


def test_update_keeps_both_images(events):
    assert json.loads(events["u"].before_json)["order_status"] == "delivered"
    assert json.loads(events["u"].after_json)["order_status"] == "shipped"


def test_raw_message_and_kafka_position_are_kept(events):
    assert json.loads(events["d"].raw_value)["op"] == "d"
    assert events["d"].kafka_offset == 3
    assert events["d"].kafka_key == '{"order_id": "o1"}'


def test_message_that_is_not_an_event_gets_a_null_op(spark):
    rows = parse_cdc_events(kafka_rows(spark, ["pas du json", None])).collect()
    assert [r.op for r in rows] == [None, None]


def test_bronze_table_name():
    assert bronze_name("orders") == "orders_cdc"
