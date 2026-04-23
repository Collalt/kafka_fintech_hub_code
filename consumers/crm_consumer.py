from __future__ import annotations

from collections import defaultdict, deque
from datetime import datetime, timedelta, timezone

from config import CRM_VIP_THRESHOLD, CRM_WINDOW_SECONDS, GROUP_CRM, TOPIC_CRM
from models.transaction import Transaction
from utils import build_consumer, upsert_transaction_status


def main() -> None:
    consumer = build_consumer(TOPIC_CRM, group_id=GROUP_CRM)
    purchases: dict[str, deque[tuple[datetime, float]]] = defaultdict(deque)

    try:
        for message in consumer:
            tx = Transaction.model_validate(message.value)
            now = tx.timestamp if tx.timestamp.tzinfo else tx.timestamp.replace(tzinfo=timezone.utc)
            window_start = now - timedelta(seconds=CRM_WINDOW_SECONDS)
            bucket = purchases[tx.user_id]
            while bucket and bucket[0][0] < window_start:
                bucket.popleft()
            bucket.append((now, tx.amount))
            total_amount = sum(amount for _, amount in bucket)
            upsert_transaction_status(tx.transaction_id, "processed_in_crm", TOPIC_CRM, datetime.now(timezone.utc).isoformat())
            if total_amount > CRM_VIP_THRESHOLD:
                print(f"[CRM] User {tx.user_id}: upgrade to VIP, rolling amount={total_amount:.2f}")
            else:
                print(f"[CRM] User {tx.user_id}: rolling amount={total_amount:.2f}")
    except KeyboardInterrupt:
        print("CRM consumer stopped.")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
