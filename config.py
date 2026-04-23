from __future__ import annotations

BOOTSTRAP_SERVERS = "localhost:9092"

TOPIC_RAW = "transactions.raw"
TOPIC_ENRICHED = "transactions.enriched"
TOPIC_FRAUD = "fraud.alerts"
TOPIC_NOTIFICATIONS = "notifications"
TOPIC_LEDGER = "ledger.events"
TOPIC_CRM = "crm.updates"
TOPIC_STATUS_REQUESTS = "transaction.status.requests"
TOPIC_STATUS_REPLIES = "transaction.status.replies"

GROUP_ANTIFRAUD = "antifraud-group"
GROUP_ROUTER = "router-group"
GROUP_NOTIFICATIONS = "notifications-group"
GROUP_LEDGER = "ledger-group"
GROUP_CRM = "crm-group"
GROUP_STATUS = "status-group"

SQLITE_DB_PATH = "ledger.db"

FRAUD_AMOUNT_THRESHOLD = 150_000.0
TRANSFER_THRESHOLD = 50_000.0
USER_TX_LIMIT = 5
USER_TX_WINDOW_SECONDS = 30
CRM_WINDOW_SECONDS = 5 * 60
CRM_VIP_THRESHOLD = 200_000.0
