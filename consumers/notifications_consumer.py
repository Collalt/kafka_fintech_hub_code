from __future__ import annotations

from config import GROUP_NOTIFICATIONS, TOPIC_NOTIFICATIONS
from utils import build_consumer


def main() -> None:
    consumer = build_consumer(TOPIC_NOTIFICATIONS, group_id=GROUP_NOTIFICATIONS)
    try:
        for message in consumer:
            payload = message.value
            user_id = payload["user_id"]
            transaction_id = payload["transaction_id"]
            fraud_reason = payload.get("fraud_reason")
            if fraud_reason:
                print(
                    f"[NOTIFICATION] User {user_id}: transaction {transaction_id} blocked for review ({fraud_reason})"
                )
            else:
                print(f"[NOTIFICATION] User {user_id}: your transaction {transaction_id} is completed")
    except KeyboardInterrupt:
        print("Notifications consumer stopped.")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
