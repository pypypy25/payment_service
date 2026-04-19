import asyncio
import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.api.payments import router
from app.worker.outbox_processor import run_outbox_processor

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI):
    task = asyncio.create_task(run_outbox_processor())
    logger.info("Outbox processor background task started")
    try:
        yield
    finally:
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
        logger.info("Outbox processor stopped")


app = FastAPI(
    title="Payment Processing Service",
    description="Async payment processing microservice",
    version="1.0.0",
    lifespan=lifespan,
)

app.include_router(router)
