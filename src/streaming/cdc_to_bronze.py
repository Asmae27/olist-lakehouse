"""Kafka (changements Debezium) -> Bronze : un journal de changements par table, en ajout seul.

Bronze reste fidèle à la source : on garde le message brut ET quelques champs de l'enveloppe
Debezium extraits pour l'analyse (type d'opération, position dans le journal, avant/après).
Aucune interprétation ici ; appliquer les changements à une table « état courant », c'est
le travail de Silver (phase 3).

    python3 /opt/spark/work-dir/src/streaming/cdc_to_bronze.py                # toutes les tables
    python3 /opt/spark/work-dir/src/streaming/cdc_to_bronze.py orders         # une seule
"""

import argparse

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from common import lake
from source.connector import CDC_TABLES, topic_for

BROKER = "kafka:19092"


def bronze_name(table: str) -> str:
    return f"{table}_cdc"


def parse_cdc_events(raw: DataFrame) -> DataFrame:
    """Colonnes Kafka (key, value, partition, offset, timestamp) -> une ligne par événement.

    Enveloppe Debezium : {"before": {...}|null, "after": {...}|null, "op": "r|c|u|d",
    "ts_ms": ..., "source": {"lsn": ..., "ts_ms": ..., "snapshot": "true|false|last|..."}}
    """
    value = F.col("value").cast("string")
    snapshot = F.coalesce(F.get_json_object(value, "$.source.snapshot"), F.lit("false"))
    return raw.select(
        F.get_json_object(value, "$.op").alias("op"),
        # lsn = position dans le journal PostgreSQL : l'ordre fiable des changements (phase 3).
        F.get_json_object(value, "$.source.lsn").cast("long").alias("source_lsn"),
        F.get_json_object(value, "$.source.ts_ms").cast("long").alias("source_ts_ms"),
        F.get_json_object(value, "$.ts_ms").cast("long").alias("event_ts_ms"),
        (snapshot != "false").alias("is_snapshot"),
        F.get_json_object(value, "$.before").alias("before_json"),
        F.get_json_object(value, "$.after").alias("after_json"),
        F.col("key").cast("string").alias("kafka_key"),
        value.alias("raw_value"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
    ).withColumn("ingested_at", F.current_timestamp())


def ingest_table(spark, table: str) -> None:
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", BROKER)
        .option("subscribe", topic_for(table))
        .option("startingOffsets", "earliest")  # ne sert qu'au PREMIER démarrage
        .load()
    )
    query = (
        parse_cdc_events(raw)
        .writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", f"s3a://checkpoints/{bronze_name(table)}/")
        .trigger(availableNow=True)
        .start(lake.table_ref("bronze", bronze_name(table)))
    )
    query.awaitTermination()

    result = lake.read_table(spark, "bronze", bronze_name(table))
    print(f"\n=== bronze/{bronze_name(table)} : {result.count()} événements ===")
    result.groupBy("op", "is_snapshot").count().orderBy("op").show()
    # Porte bloquante : un message sans `op` n'est pas un événement Debezium lisible.
    unparsed = result.filter(F.col("op").isNull()).count()
    if unparsed:
        raise RuntimeError(f"{table} : {unparsed} messages non parsés dans le journal Bronze")


def main():
    parser = argparse.ArgumentParser(description="Kafka (CDC) -> Bronze")
    parser.add_argument("tables", nargs="*", help=f"parmi {', '.join(CDC_TABLES)} (défaut : toutes)")
    tables = parser.parse_args().tables or list(CDC_TABLES)
    unknown = sorted(set(tables) - set(CDC_TABLES))
    if unknown:
        parser.error(f"tables inconnues : {unknown}")

    lake.ensure_layers(["bronze", "checkpoints"])
    spark = lake.get_spark("cdc-to-bronze")
    try:
        for table in tables:
            ingest_table(spark, table)
    finally:
        lake.stop_spark(spark)


if __name__ == "__main__":
    main()
