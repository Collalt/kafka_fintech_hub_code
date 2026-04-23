from __future__ import annotations

import sqlite3
from datetime import datetime, timezone

from config import GROUP_LEDGER, SQLITE_DB_PATH, TOPIC_LEDGER
from utils import build_consumer, init_ledger_db, upsert_transaction_status


def main() -> None:
    init_ledger_db()
    consumer = build_consumer(TOPIC_LEDGER, group_id=GROUP_LEDGER)

    try:
        for message in consumer:
            payload = message.value
            with sqlite3.connect(SQLITE_DB_PATH) as connection:
                connection.execute(
                    """
                    INSERT OR IGNORE INTO ledger(transaction_id, user_id, amount, type, ts)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    (
                        payload["transaction_id"],
                        payload["user_id"],
                        payload["amount"],
                        payload["type"],
                        payload["timestamp"],
                    ),
                )
                connection.commit()
            upsert_transaction_status(payload["transaction_id"], "saved_to_ledger", TOPIC_LEDGER, datetime.now(timezone.utc).isoformat())
            print(f"[LEDGER] saved {payload['transaction_id']}")
    except KeyboardInterrupt:
        print("Ledger consumer stopped.")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
