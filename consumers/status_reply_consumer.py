from __future__ import annotations

from datetime import datetime, timezone

from config import GROUP_STATUS, TOPIC_STATUS_REPLIES, TOPIC_STATUS_REQUESTS
from models.transaction import StatusReply, StatusRequest
from utils import build_consumer, build_producer, get_transaction_status


def main() -> None:
    consumer = build_consumer(TOPIC_STATUS_REQUESTS, group_id=GROUP_STATUS)
    producer = build_producer()
    try:
        for message in consumer:
            request = StatusRequest.model_validate(message.value)
            status, source_topic = get_transaction_status(request.transaction_id)
            reply = StatusReply(
                transaction_id=request.transaction_id,
                correlation_id=request.correlation_id,
                status=status,
                source_topic=source_topic,
                responded_at=datetime.now(timezone.utc),
            )
            producer.send(TOPIC_STATUS_REPLIES, value=reply.model_dump(mode="json"))
            producer.flush()
            print(f"[STATUS] replied for {request.transaction_id} -> {status}")
    except KeyboardInterrupt:
        print("Status reply consumer stopped.")
    finally:
        consumer.close()
        producer.close()


if __name__ == "__main__":
    main()
