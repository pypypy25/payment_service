# Payment Service

## Запуск

```bash
docker compose up --build
```

API поднимется на http://localhost:8000

---

## Примеры

### Создать платёж

```bash
curl -X POST http://localhost:8000/api/v1/payments \
  -H "Content-Type: application/json" \
  -H "X-API-Key: secret-api-key" \
  -H "Idempotency-Key: $(uuidgen)" \
  -d '{
    "amount": "1500.00",
    "currency": "RUB",
    "description": "Оплата заказа #42",
    "metadata": {"order_id": "42"},
    "webhook_url": "https://webhook.site/your-token"
  }'
```

Ответ:
```json
{
  "payment_id": "a1b2c3d4-...",
  "status": "pending",
  "created_at": "2024-01-01T12:00:00Z"
}
```

### Проверить статус

```bash
curl http://localhost:8000/api/v1/payments/<payment_id> \
  -H "X-API-Key: secret-api-key"
```

Через 2-5 секунд статус сменится на `succeeded` или `failed`.

---

RabbitMQ UI: http://localhost:15672 (guest / guest)
