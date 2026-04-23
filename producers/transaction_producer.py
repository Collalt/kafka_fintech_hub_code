from __future__ import annotations

import random
import time
import uuid
from datetime import datetime, timezone

from models.transaction import Transaction
from utils import build_producer
from config import TOPIC_RAW

USERS = [f"user_{idx}" for idx in range(1, 11)]
MERCHANTS = [f"merch_{idx:02d}" for idx in range(1, 6)]
LOCATIONS = ["Moscow", "Saint Petersburg", "Kazan", "Novosibirsk", "Yekaterinburg"]
TYPES = ["purchase", "transfer", "payment"]


def generate_transaction() -> Transaction:
    return Transaction(
        transaction_id=str(uuid.uuid4()),
        user_id=random.choice(USERS),
        amount=round(random.uniform(10, 500_000), 2),
        currency="RUB",
        type=random.choice(TYPES),
        timestamp=datetime.now(timezone.utc),
        merchant_id=random.choice(MERCHANTS),
        location=random.choice(LOCATIONS),
    )


def main() -> None:
    producer = build_producer()
    print(f"Producer started. Sending messages to {TOPIC_RAW}")
    try:
        while True:
            tx = generate_transaction()
            payload = tx.model_dump(mode="json")
            producer.send(TOPIC_RAW, value=payload)
            producer.flush()
            print(f"[PRODUCER] Sent {tx.transaction_id} amount={tx.amount} type={tx.type}")
            time.sleep(random.uniform(0.2, 1.0))
    except KeyboardInterrupt:
        print("Producer stopped.")
    finally:
        producer.close()


if __name__ == "__main__":
    main()
