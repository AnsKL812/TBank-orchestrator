"""REST API оркестратора. Сага выполняется отдельным процессом — app.worker (outbox -> RabbitMQ)."""
import logging
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from . import config, db
from .api import router

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("orchestrator")


@asynccontextmanager
async def lifespan(app: FastAPI):
    await db.connect()
    app.state.http = httpx.AsyncClient(timeout=5.0)
    log.info("API запущен")
    try:
        yield
    finally:
        await app.state.http.aclose()
        await db.close()


app = FastAPI(title="Т-Путешествия: оркестратор составного бронирования", version="0.2.0", lifespan=lifespan)
app.add_middleware(
    CORSMiddleware,
    allow_origins=config.CORS_ORIGINS,
    allow_methods=["*"],
    allow_headers=["*"],
)
app.include_router(router)


@app.get("/health")
async def health():
    await db.fetchrow("SELECT 1")
    pending = await db.fetchrow("SELECT count(*) AS n FROM outbox WHERE published_at IS NULL")
    return {"status": "ok", "outboxPending": pending["n"]}
