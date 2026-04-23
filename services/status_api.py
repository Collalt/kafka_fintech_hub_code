from __future__ import annotations

import threading
import uuid
from datetime import datetime, timezone
from queue import Queue
from typing import Any

from fastapi import FastAPI, HTTPException

from config import GROUP_STATUS, TOPIC_STATUS_REPLIES, TOPIC_STATUS_REQUESTS
from models.transaction import StatusReply, StatusRequest
from utils import build_consumer, build_producer

app = FastAPI(title="FinTech Hub status API")
producer = build_producer()
pending: dict[str, Queue[dict[str, Any]]] = {}


def reply_listener() -> None:
    consumer = build_consumer(TOPIC_STATUS_REPLIES, group_id=f"{GROUP_STATUS}-api")
    for message in consumer:
        reply = StatusReply.model_validate(message.value)
        queue = pending.get(reply.correlation_id)
        if queue is not None:
            queue.put(reply.model_dump(mode="json"))


@app.on_event("startup")
def startup() -> None:
    thread = threading.Thread(target=reply_listener, daemon=True)
    thread.start()


@app.get("/status/{transaction_id}")
def get_status(transaction_id: str) -> dict[str, Any]:
    correlation_id = str(uuid.uuid4())
    request = StatusRequest(
        transaction_id=transaction_id,
        correlation_id=correlation_id,
        requested_at=datetime.now(timezone.utc),
    )
    queue: Queue[dict[str, Any]] = Queue(maxsize=1)
    pending[correlation_id] = queue
    producer.send(TOPIC_STATUS_REQUESTS, value=request.model_dump(mode="json"))
    producer.flush()
    try:
        reply = queue.get(timeout=10)
        return reply
    except Exception as exc:
        raise HTTPException(status_code=504, detail="No reply from Kafka backend") from exc
    finally:
        pending.pop(correlation_id, None)
