"""Connecteur Debezium : configuration, noms de topics, lecture de l'état (sans Kafka Connect)."""

from source import connector
from source import load_source_db as loader

SETTINGS = {"host": "source-db", "port": 5432, "dbname": "olist_source", "user": "u", "password": "p"}


def test_topic_for_follows_debezium_naming():
    assert connector.topic_for("orders") == "olist.public.orders"


def test_cdc_tables_exist_in_the_source_database():
    # Un nom de table inconnu de la base ferait échouer le connecteur au démarrage.
    assert set(connector.CDC_TABLES) <= set(loader.TABLES) | {"cdc_marker"}


def test_config_lists_every_cdc_table_with_its_schema():
    tables = connector.build_connector_config(SETTINGS)["table.include.list"].split(",")
    assert tables == [f"public.{t}" for t in connector.CDC_TABLES]


def test_config_takes_connection_settings_from_the_environment_values():
    config = connector.build_connector_config(SETTINGS)
    assert config["database.hostname"] == "source-db"
    assert config["database.port"] == "5432"  # Kafka Connect attend des chaînes
    assert config["database.user"] == "u"
    assert config["database.password"] == "p"
    assert config["database.dbname"] == "olist_source"


def test_config_does_an_initial_snapshot_then_streams():
    assert connector.build_connector_config(SETTINGS)["snapshot.mode"] == "initial"


def test_config_keeps_one_event_per_change_without_schema_noise():
    config = connector.build_connector_config(SETTINGS)
    assert config["tombstones.on.delete"] == "false"
    assert config["value.converter.schemas.enable"] == "false"
    assert config["key.converter.schemas.enable"] == "false"
    assert config["decimal.handling.mode"] == "string"


def test_connector_is_running_needs_connector_and_all_tasks_running():
    running = {"connector": {"state": "RUNNING"}, "tasks": [{"id": 0, "state": "RUNNING"}]}
    assert connector.connector_is_running(running)


def test_connector_is_not_running_when_a_task_failed():
    failed = {"connector": {"state": "RUNNING"}, "tasks": [{"id": 0, "state": "FAILED"}]}
    assert not connector.connector_is_running(failed)


def test_connector_is_not_running_before_its_tasks_exist():
    assert not connector.connector_is_running({"connector": {"state": "RUNNING"}, "tasks": []})
    assert not connector.connector_is_running({})
