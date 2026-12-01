import asyncio
import logging
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from . import config, db, saga
from .api import router

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("orchestrator")


@asynccontextmanager
async def lifespan(app: FastAPI):
    await db.connect()
    app.state.http = httpx.AsyncClient(timeout=5.0)

    # Воркер саги живёт вместе с API. При старте он сам подхватит
    # незавершённые заказы из БД — отдельный механизм восстановления не нужен.
    stop = asyncio.Event()
    worker = asyncio.create_task(saga.run_worker(stop))
    log.info("Оркестратор запущен, worker_id=%s", config.WORKER_ID)
    try:
        yield
    finally:
        stop.set()
        try:
            await asyncio.wait_for(worker, timeout=config.SUPPLIER_TIMEOUT + 2)
        except asyncio.TimeoutError:
            worker.cancel()
        await app.state.http.aclose()
        await db.close()


app = FastAPI(title="Т-Путешествия: оркестратор составного бронирования", version="0.1.0", lifespan=lifespan)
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
    return {"status": "ok", "workerId": config.WORKER_ID}
