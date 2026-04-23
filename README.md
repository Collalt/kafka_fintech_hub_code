# FinTech Hub Kafka prototype

Учебный прототип интеграционного решения на базе Apache Kafka для сценария обработки транзакций в компании FinTech Hub.

## Что реализовано

- producer для публикации транзакций в `transactions.raw`
- anti-fraud consumer с тремя правилами проверки, включая stateful-логику по окну 30 секунд
- content-based router для маршрутизации безопасных сообщений
- consumer уведомлений
- consumer учётной системы с записью в SQLite
- CRM consumer с оконной агрегацией за 5 минут
- дополнительное задание request-reply через FastAPI

## Структура проекта

```text
project/
  config.py
  docker-compose.yml
  requirements.txt
  README.md
  utils.py
  scripts/
    create_topics.py
  models/
    transaction.py
  producers/
    transaction_producer.py
  consumers/
    antifraud_consumer.py
    router_consumer.py
    notifications_consumer.py
    ledger_consumer.py
    crm_consumer.py
    status_reply_consumer.py
  services/
    status_api.py
```

## Запуск

```bash
docker-compose up -d
python -m venv .venv
. .venv/bin/activate  # Windows: .venv\Scripts\activate
pip install -r requirements.txt
python scripts/create_topics.py
```

## Порядок запуска компонентов

В отдельных терминалах:

```bash
python consumers/antifraud_consumer.py
python consumers/router_consumer.py
python consumers/notifications_consumer.py
python consumers/ledger_consumer.py
python consumers/crm_consumer.py
python consumers/status_reply_consumer.py
python producers/transaction_producer.py
```

## Проверка request-reply

```bash
uvicorn services.status_api:app --reload
```

Пример запроса:

```bash
curl http://127.0.0.1:8000/status/<transaction_id>
```

## Логика потоков

- `transactions.raw` — входящие транзакции
- `transactions.enriched` — безопасные транзакции после anti-fraud
- `fraud.alerts` — подозрительные операции
- `ledger.events` — события для учётной системы
- `crm.updates` — покупки для CRM
- `notifications` — сообщения клиенту или службе безопасности
- `transaction.status.requests` / `transaction.status.replies` — request-reply для запроса статуса

## Важные упрощения

- для учебного задания используется один брокер Kafka
- состояние окон хранится в памяти consumer'ов
- SQLite используется как простая локальная имитация ledger
- статусы транзакций сохраняются в SQLite, чтобы показать request-reply сценарий
