"""
Outbox Processor — polls the outbox table and publishes unpublished events to RabbitMQ.

Runs as a background asyncio task inside the API service so that it shares the same
process lifetime but does NOT share the DB transaction with the API handlers (it uses
its own sessions). This guarantees at-least-once delivery: if RabbitMQ is temporarily
unavailable the events remain in the outbox and will be retried on the next poll.
"""

import asyncio
import json
import logging
from datetime import datetime, timezone

import aio_pika
from aio_pika import DeliveryMode, Message
from sqlalchemy import select

from app.config import settings
from app.db.session import AsyncSessionLocal
from app.models.outbox import OutboxEvent

logger = logging.getLogger(__name__)

POLL_INTERVAL = 1  # seconds
BATCH_SIZE = 50


async def _setup_topology(channel: aio_pika.Channel) -> aio_pika.Exchange:
    """Declare all exchanges and queues. Idempotent — safe to call multiple times."""
    # Dead-letter exchange
    dlx = await channel.declare_exchange("payments.dlx", aio_pika.ExchangeType.DIRECT, durable=True)

    # Dead-letter queue
    dlq = await channel.declare_queue("payments.dead", durable=True)
    await dlq.bind(dlx, routing_key="payments.new")

    # Main exchange
    exchange = await channel.declare_exchange("payments", aio_pika.ExchangeType.DIRECT, durable=True)

    # Main queue with DLQ configuration
    queue = await channel.declare_queue(
        "payments.new",
        durable=True,
        arguments={
            "x-dead-letter-exchange": "payments.dlx",
            "x-dead-letter-routing-key": "payments.new",
        },
    )
    await queue.bind(exchange, routing_key="payments.new")

    return exchange


async def _publish_pending(exchange: aio_pika.Exchange) -> None:
    async with AsyncSessionLocal() as session:
        result = await session.execute(
            select(OutboxEvent)
            .where(OutboxEvent.published == False)  # noqa: E712
            .limit(BATCH_SIZE)
            .with_for_update(skip_locked=True)
        )
        events = result.scalars().all()

        for event in events:
            try:
                message = Message(
                    body=json.dumps(event.payload).encode(),
                    delivery_mode=DeliveryMode.PERSISTENT,
                    content_type="application/json",
                    headers={"event_type": event.event_type},
                )
                await exchange.publish(message, routing_key="payments.new")

                event.published = True
                event.published_at = datetime.now(timezone.utc)

                logger.info("Published outbox event %s (type=%s)", event.id, event.event_type)
            except Exception as exc:
                logger.error("Failed to publish outbox event %s: %s", event.id, exc)
                await session.rollback()
                return  # stop batch on broker error; retry next poll

        await session.commit()


async def run_outbox_processor() -> None:
    logger.info("Outbox processor starting…")
    while True:
        try:
            connection = await aio_pika.connect_robust(settings.RABBITMQ_URL)
            async with connection:
                channel = await connection.channel()
                exchange = await _setup_topology(channel)
                logger.info("Outbox processor connected to RabbitMQ")

                while True:
                    try:
                        await _publish_pending(exchange)
                    except Exception as exc:
                        logger.error("Outbox publish cycle error: %s", exc)
                    await asyncio.sleep(POLL_INTERVAL)

        except asyncio.CancelledError:
            logger.info("Outbox processor stopped")
            break
        except Exception as exc:
            logger.error("Outbox processor connection error: %s — retrying in 5s", exc)
            await asyncio.sleep(5)
