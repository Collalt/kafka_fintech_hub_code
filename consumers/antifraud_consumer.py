from __future__ import annotations

from collections import defaultdict, deque
from datetime import datetime, timedelta, timezone

from config import (
    FRAUD_AMOUNT_THRESHOLD,
    GROUP_ANTIFRAUD,
    TOPIC_ENRICHED,
    TOPIC_FRAUD,
    TOPIC_NOTIFICATIONS,
    TOPIC_RAW,
    TRANSFER_THRESHOLD,
    USER_TX_LIMIT,
    USER_TX_WINDOW_SECONDS,
)
from models.transaction import Transaction
from utils import build_consumer, build_producer, upsert_transaction_status


def main() -> None:
    consumer = build_consumer(TOPIC_RAW, group_id=GROUP_ANTIFRAUD)
    producer = build_producer()
    user_activity: dict[str, deque[datetime]] = defaultdict(deque)

    try:
        for message in consumer:
            tx = Transaction.model_validate(message.value)
            now = tx.timestamp if tx.timestamp.tzinfo else tx.timestamp.replace(tzinfo=timezone.utc)
            window_start = now - timedelta(seconds=USER_TX_WINDOW_SECONDS)
            events = user_activity[tx.user_id]
            while events and events[0] < window_start:
                events.popleft()
            events.append(now)
            recent_tx_count = len(events)

            fraud_reason = None
            if tx.amount > FRAUD_AMOUNT_THRESHOLD:
                fraud_reason = "high_amount"
            elif tx.type == "transfer" and tx.amount > TRANSFER_THRESHOLD:
                fraud_reason = "large_transfer"
            elif recent_tx_count > USER_TX_LIMIT:
                fraud_reason = "too_many_transactions"

            payload = tx.model_dump(mode="json")
            if fraud_reason:
                payload["fraud_reason"] = fraud_reason
                payload["fraud_status"] = "suspicious"
                producer.send(TOPIC_FRAUD, value=payload)
                producer.send(TOPIC_NOTIFICATIONS, value=payload)
                upsert_transaction_status(tx.transaction_id, "fraud_alert", TOPIC_FRAUD, datetime.now(timezone.utc).isoformat())
                print(f"[FRAUD] {tx.transaction_id}: {fraud_reason}")
            else:
                payload["fraud_status"] = "clean"
                producer.send(TOPIC_ENRICHED, value=payload)
                upsert_transaction_status(tx.transaction_id, "enriched", TOPIC_ENRICHED, datetime.now(timezone.utc).isoformat())
                print(f"[ANTIFRAUD] {tx.transaction_id}: clean")
            producer.flush()
    except KeyboardInterrupt:
        print("Antifraud consumer stopped.")
    finally:
        consumer.close()
        producer.close()


if __name__ == "__main__":
    main()
