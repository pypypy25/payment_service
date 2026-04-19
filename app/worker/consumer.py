"""
Payment Consumer — processes messages from payments.new queue via FastStream.

Flow per message:
  1. Parse payment_id from message body.
  2. Skip if payment is no longer 'pending' (idempotency guard).
  3. Simulate gateway processing: random 2-5 s delay, 90 % success / 10 % failure.
  4. Persist the new status (succeeded / failed) in PostgreSQL.
  5. Send a webhook notification with up to 3 retries and exponential back-off.
  6. On infrastructure error the handler retries up to MAX_RETRIES times with
     exponential back-off; if all attempts fail it raises, FastStream nacks the
     message with requeue=False, and RabbitMQ routes it to the Dead Letter Queue.
"""

import asyncio
import logging
import random
from datetime import datetime, timezone

import aio_pika
import aiohttp
from faststream import FastStream
from faststream.rabbit import (
    ExchangeType,
    RabbitBroker,
    RabbitExchange,
    RabbitQueue,
)
from sqlalchemy import select

from app.config import settings
from app.db.session import AsyncSessionLocal
from app.models.payment import Payment

logger = logging.getLogger(__name__)

MAX_RETRIES = 3
WEBHOOK_TIMEOUT = aiohttp.ClientTimeout(total=10)

# ---------------------------------------------------------------------------
# RabbitMQ topology
# ---------------------------------------------------------------------------

payments_exchange = RabbitExchange(
    "payments",
    type=ExchangeType.DIRECT,
    durable=True,
)

payments_queue = RabbitQueue(
    "payments.new",
    durable=True,
    arguments={
        "x-dead-letter-exchange": "payments.dlx",
        "x-dead-letter-routing-key": "payments.new",
    },
)

# ---------------------------------------------------------------------------
# FastStream app
# ---------------------------------------------------------------------------

broker = RabbitBroker(settings.RABBITMQ_URL)
app = FastStream(broker)


@app.on_startup
async def declare_dlq_topology() -> None:
    """Declare DLX and DLQ using raw aio_pika before FastStream begins consuming."""
    connection = await aio_pika.connect_robust(settings.RABBITMQ_URL)
    async with connection:
        channel = await connection.channel()
        dlx = await channel.declare_exchange(
            "payments.dlx", aio_pika.ExchangeType.DIRECT, durable=True
        )
        dlq = await channel.declare_queue("payments.dead", durable=True)
        await dlq.bind(dlx, routing_key="payments.new")
    logger.info("DLX / DLQ topology declared")


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


async def _simulate_gateway(payment_id: str) -> bool:
    """Emulate an external payment gateway: 2-5 s, 90 % success."""
    delay = random.uniform(2, 5)
    await asyncio.sleep(delay)
    success = random.random() < 0.9
    logger.info(
        "Gateway result for payment %s: %s (delay=%.1fs)",
        payment_id,
        "success" if success else "failed",
        delay,
    )
    return success


async def _send_webhook(url: str, payload: dict) -> None:
    """Send webhook with exponential back-off retry (up to MAX_RETRIES attempts)."""
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            async with aiohttp.ClientSession(timeout=WEBHOOK_TIMEOUT) as session:
                async with session.post(url, json=payload) as resp:
                    if resp.status < 500:
                        logger.info(
                            "Webhook delivered to %s (status=%d, attempt=%d)",
                            url,
                            resp.status,
                            attempt,
                        )
                        return
                    logger.warning(
                        "Webhook server error %d for %s (attempt %d)",
                        resp.status,
                        url,
                        attempt,
                    )
        except Exception as exc:
            logger.warning("Webhook attempt %d failed for %s: %s", attempt, url, exc)

        if attempt < MAX_RETRIES:
            backoff = 2 ** (attempt - 1)  # 1 s, 2 s, 4 s
            logger.info("Retrying webhook in %ds…", backoff)
            await asyncio.sleep(backoff)

    logger.error(
        "Webhook delivery permanently failed for %s after %d attempts", url, MAX_RETRIES
    )


async def _handle_payment_message(body: dict) -> None:
    """Core processing logic — may raise on infrastructure errors."""
    payment_id = body.get("payment_id")
    if not payment_id:
        logger.error("Received message without payment_id: %s", body)
        return

    async with AsyncSessionLocal() as session:
        result = await session.execute(select(Payment).where(Payment.id == payment_id))
        payment = result.scalar_one_or_none()

        if not payment:
            logger.error("Payment %s not found in DB", payment_id)
            return

        if payment.status != "pending":
            logger.info(
                "Payment %s already in status '%s', skipping", payment_id, payment.status
            )
            return

    # Simulate gateway (does not raise)
    success = await _simulate_gateway(payment_id)
    new_status = "succeeded" if success else "failed"

    async with AsyncSessionLocal() as session:
        result = await session.execute(select(Payment).where(Payment.id == payment_id))
        payment = result.scalar_one_or_none()
        if payment:
            payment.status = new_status
            payment.processed_at = datetime.now(timezone.utc)
            await session.commit()
            await session.refresh(payment)

    logger.info("Payment %s status updated to %s", payment_id, new_status)

    if payment and payment.webhook_url:
        webhook_payload = {
            "payment_id": payment_id,
            "status": new_status,
            "processed_at": (
                payment.processed_at.isoformat() if payment.processed_at else None
            ),
        }
        await _send_webhook(payment.webhook_url, webhook_payload)


# ---------------------------------------------------------------------------
# FastStream subscriber — one handler that does everything
# ---------------------------------------------------------------------------


@broker.subscriber(payments_queue, payments_exchange, retry=False)
async def handle_payment(body: dict) -> None:
    """
    Process a payment message with up to MAX_RETRIES attempts.

    On all retries exhausted: raise → FastStream nacks with requeue=False
    → RabbitMQ dead-letters the message to payments.dead via payments.dlx.
    """
    payment_id = body.get("payment_id", "<unknown>")

    for attempt in range(1, MAX_RETRIES + 1):
        try:
            logger.info(
                "Processing payment %s (attempt %d/%d)", payment_id, attempt, MAX_RETRIES
            )
            await _handle_payment_message(body)
            return  # success
        except Exception as exc:
            logger.error(
                "Attempt %d/%d failed for payment %s: %s",
                attempt,
                MAX_RETRIES,
                payment_id,
                exc,
            )
            if attempt < MAX_RETRIES:
                backoff = 2 ** (attempt - 1)  # 1 s, 2 s, …
                logger.info("Retrying in %ds…", backoff)
                await asyncio.sleep(backoff)

    # All retries exhausted — raise so FastStream dead-letters the message
    raise RuntimeError(
        f"Payment {payment_id} could not be processed after {MAX_RETRIES} attempts"
    )


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )
    asyncio.run(app.run())
