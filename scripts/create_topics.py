from __future__ import annotations

from kafka.admin import KafkaAdminClient, NewTopic

from config import (
    BOOTSTRAP_SERVERS,
    TOPIC_CRM,
    TOPIC_ENRICHED,
    TOPIC_FRAUD,
    TOPIC_LEDGER,
    TOPIC_NOTIFICATIONS,
    TOPIC_RAW,
    TOPIC_STATUS_REPLIES,
    TOPIC_STATUS_REQUESTS,
)


def main() -> None:
    admin = KafkaAdminClient(bootstrap_servers=BOOTSTRAP_SERVERS, client_id="topic-bootstrap")
    topics = [
        TOPIC_RAW,
        TOPIC_ENRICHED,
        TOPIC_FRAUD,
        TOPIC_NOTIFICATIONS,
        TOPIC_LEDGER,
        TOPIC_CRM,
        TOPIC_STATUS_REQUESTS,
        TOPIC_STATUS_REPLIES,
    ]
    existing = set(admin.list_topics())
    to_create = [
        NewTopic(name=name, num_partitions=1, replication_factor=1)
        for name in topics
        if name not in existing
    ]
    if to_create:
        admin.create_topics(new_topics=to_create, validate_only=False)
        print("Created:", ", ".join(topic.name for topic in to_create))
    else:
        print("All topics already exist.")
    admin.close()


if __name__ == "__main__":
    main()
