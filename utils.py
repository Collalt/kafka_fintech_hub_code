from __future__ import annotations

import json
import logging
import sqlite3
from pathlib import Path
from typing import Iterable

from kafka import KafkaConsumer, KafkaProducer

from config import BOOTSTRAP_SERVERS, SQLITE_DB_PATH


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)


def build_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda value: json.dumps(value, default=str).encode("utf-8"),
        retries=5,
        acks="all",
    )



def build_consumer(*topics: str, group_id: str) -> KafkaConsumer:
    return KafkaConsumer(
        *topics,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id=group_id,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        value_deserializer=lambda payload: json.loads(payload.decode("utf-8")),
    )



def init_ledger_db(db_path: str = SQLITE_DB_PATH) -> None:
    Path(db_path).parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(db_path) as connection:
        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS ledger (
                transaction_id TEXT PRIMARY KEY,
                user_id TEXT NOT NULL,
                amount REAL NOT NULL,
                type TEXT NOT NULL,
                ts TEXT NOT NULL
            )
            """
        )
        connection.commit()



def init_status_db(db_path: str = SQLITE_DB_PATH) -> None:
    with sqlite3.connect(db_path) as connection:
        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS transaction_status (
                transaction_id TEXT PRIMARY KEY,
                status TEXT NOT NULL,
                source_topic TEXT NOT NULL,
                updated_at TEXT NOT NULL
            )
            """
        )
        connection.commit()



def upsert_transaction_status(transaction_id: str, status: str, source_topic: str, updated_at: str, db_path: str = SQLITE_DB_PATH) -> None:
    init_status_db(db_path)
    with sqlite3.connect(db_path) as connection:
        connection.execute(
            """
            INSERT INTO transaction_status(transaction_id, status, source_topic, updated_at)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(transaction_id) DO UPDATE SET
                status = excluded.status,
                source_topic = excluded.source_topic,
                updated_at = excluded.updated_at
            """,
            (transaction_id, status, source_topic, updated_at),
        )
        connection.commit()



def get_transaction_status(transaction_id: str, db_path: str = SQLITE_DB_PATH) -> tuple[str, str]:
    init_status_db(db_path)
    with sqlite3.connect(db_path) as connection:
        row = connection.execute(
            "SELECT status, source_topic FROM transaction_status WHERE transaction_id = ?",
            (transaction_id,),
        ).fetchone()
    if row is None:
        return "unknown", "none"
    return row[0], row[1]



def ensure_topics_visible(topics: Iterable[str]) -> str:
    return ", ".join(topics)
