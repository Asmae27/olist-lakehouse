"""Connecteur Debezium : lit le journal (WAL) de PostgreSQL et publie chaque changement dans Kafka.

Ce module fait trois choses :
- décrit le connecteur (`build_connector_config`) ;
- nomme les topics Kafka produits (`topic_for`), pour que Bronze sache où lire ;
- enregistre le connecteur auprès de Kafka Connect (`register`), de façon idempotente.

Lancement (dans le conteneur spark, qui a déjà les identifiants PostgreSQL) :
    python3 /opt/spark/work-dir/src/source/connector.py
"""

import json
import os
import time
import urllib.error
import urllib.request

from common.config import get_source_db_settings

CONNECTOR_NAME = "olist-source"
TOPIC_PREFIX = "olist"
# Tables dont on capte les changements. `cdc_marker` sert au signal « pipeline rattrapé ».
CDC_TABLES = ("orders", "customers", "order_items", "cdc_marker")


def connect_url() -> str:
    return os.environ.get("CONNECT_URL", "http://connect:8083")


def topic_for(table: str) -> str:
    """Debezium nomme les topics `<prefix>.<schéma>.<table>`, ici `olist.public.orders`."""
    return f"{TOPIC_PREFIX}.public.{table}"


def build_connector_config(settings: dict) -> dict:
    """Configuration du connecteur. `settings` vient de `get_source_db_settings()`."""
    return {
        "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
        "database.hostname": settings["host"],
        "database.port": str(settings["port"]),
        "database.user": settings["user"],
        "database.password": settings["password"],
        "database.dbname": settings["dbname"],
        "topic.prefix": TOPIC_PREFIX,
        "table.include.list": ",".join(f"public.{t}" for t in CDC_TABLES),
        # pgoutput : décodeur de journal intégré à PostgreSQL, rien à installer côté base.
        "plugin.name": "pgoutput",
        # Slot de réplication : PostgreSQL y garde le journal tant que Debezium ne l'a pas lu.
        "slot.name": "olist_slot",
        "publication.name": "olist_pub",
        "publication.autocreate.mode": "filtered",  # publication limitée aux tables listées
        # « initial » : photo des lignes existantes (op='r'), puis les changements (c/u/d).
        # C'est ce qui relie chargement initial et changements sans trou ni doublon.
        "snapshot.mode": "initial",
        # Pas de message « tombstone » (valeur nulle) après un DELETE : on garde un événement par changement.
        "tombstones.on.delete": "false",
        # NUMERIC en texte exact ("58.90") : le défaut serait des octets encodés en base64 en JSON.
        "decimal.handling.mode": "string",
        # JSON brut, sans le bloc `schema` qui alourdit chaque message.
        "key.converter": "org.apache.kafka.connect.json.JsonConverter",
        "key.converter.schemas.enable": "false",
        "value.converter": "org.apache.kafka.connect.json.JsonConverter",
        "value.converter.schemas.enable": "false",
    }


def connector_is_running(status: dict) -> bool:
    """Vrai si le connecteur ET toutes ses tâches sont RUNNING (réponse de /status)."""
    tasks = status.get("tasks", [])
    return (
        status.get("connector", {}).get("state") == "RUNNING"
        and bool(tasks)
        and all(t.get("state") == "RUNNING" for t in tasks)
    )


def _request(method: str, path: str, body: dict | None = None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        f"{connect_url()}{path}", data=data, method=method, headers={"Content-Type": "application/json"}
    )
    with urllib.request.urlopen(req, timeout=10) as resp:
        return json.loads(resp.read() or "{}")


def wait_for_connect(timeout_s: int = 120) -> None:
    """Kafka Connect met un moment à démarrer : on attend que son API REST réponde."""
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        try:
            _request("GET", "/")
            return
        except (urllib.error.URLError, ConnectionError, TimeoutError):
            time.sleep(3)
    raise RuntimeError(f"Kafka Connect ne répond pas sur {connect_url()} après {timeout_s}s")


def register(timeout_s: int = 120) -> dict:
    wait_for_connect(timeout_s)
    # PUT sur /config : crée le connecteur s'il n'existe pas, le met à jour sinon (idempotent).
    _request("PUT", f"/connectors/{CONNECTOR_NAME}/config", build_connector_config(get_source_db_settings()))
    deadline = time.time() + timeout_s
    status: dict = {}
    while time.time() < deadline:
        status = _request("GET", f"/connectors/{CONNECTOR_NAME}/status")
        if connector_is_running(status):
            print(f"Connecteur {CONNECTOR_NAME} : RUNNING")
            return status
        time.sleep(3)
    raise RuntimeError(f"Le connecteur n'est pas RUNNING après {timeout_s}s : {json.dumps(status)}")


if __name__ == "__main__":
    register()
