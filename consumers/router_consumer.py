from __future__ import annotations

from datetime import datetime, timezone

from config import GROUP_ROUTER, TOPIC_CRM, TOPIC_ENRICHED, TOPIC_LEDGER, TOPIC_NOTIFICATIONS
from models.transaction import Transaction
from utils import build_consumer, build_producer, upsert_transaction_status


def main() -> None:
    consumer = build_consumer(TOPIC_ENRICHED, group_id=GROUP_ROUTER)
    producer = build_producer()

    try:
        for message in consumer:
            tx = Transaction.model_validate(message.value)
            payload = tx.model_dump(mode="json")
            if tx.type == "purchase":
                producer.send(TOPIC_CRM, value=payload)
                upsert_transaction_status(tx.transaction_id, "sent_to_crm", TOPIC_CRM, datetime.now(timezone.utc).isoformat())
                print(f"[ROUTER] {tx.transaction_id} -> {TOPIC_CRM}")
            elif tx.type == "transfer":
                producer.send(TOPIC_LEDGER, value=payload)
                upsert_transaction_status(tx.transaction_id, "sent_to_ledger", TOPIC_LEDGER, datetime.now(timezone.utc).isoformat())
                print(f"[ROUTER] {tx.transaction_id} -> {TOPIC_LEDGER}")
            elif tx.type == "payment":
                producer.send(TOPIC_LEDGER, value=payload)
                producer.send(TOPIC_NOTIFICATIONS, value=payload)
                upsert_transaction_status(tx.transaction_id, "sent_to_ledger_and_notifications", "ledger+notifications", datetime.now(timezone.utc).isoformat())
                print(f"[ROUTER] {tx.transaction_id} -> {TOPIC_LEDGER}, {TOPIC_NOTIFICATIONS}")
            producer.flush()
    except KeyboardInterrupt:
        print("Router consumer stopped.")
    finally:
        consumer.close()
        producer.close()


if __name__ == "__main__":
    main()
