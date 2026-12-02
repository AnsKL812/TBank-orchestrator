"""Интеграционные тесты transactional outbox + RabbitMQ.

Нужен запущенный `docker compose up -d`. Тесты лезут в Postgres (localhost:5433) и RabbitMQ
(localhost:5672) напрямую, а падение воркера имитируют через `docker compose kill worker`.
"""
import asyncio
import json
import os
import shutil
import subprocess
import time
import uuid
from pathlib import Path

import aio_pika
import asyncpg
import httpx
import pytest

ROOT = Path(__file__).resolve().parents[2]
API_URL = os.getenv("API_URL", "http://localhost:8000")
API = f"{API_URL}/api/v1"
DB_URL = os.getenv("TEST_DATABASE_URL", "postgresql://trip:trip@localhost:5433/trip")
RABBIT_URL = os.getenv("TEST_RABBITMQ_URL", "amqp://trip:trip@localhost:5672/")
BODY = json.loads((ROOT / "examples" / "trip.json").read_text(encoding="utf-8"))
ACTIVE = ("NEW", "IN_PROGRESS", "COMPENSATING")


def _stack_is_up() -> bool:
    try:
        return httpx.get(f"{API_URL}/health", timeout=2).status_code == 200
    except httpx.HTTPError:
        return False


pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(not _stack_is_up(), reason=f"API {API_URL} недоступен: запустите docker compose up -d"),
]

needs_docker = pytest.mark.skipif(shutil.which("docker") is None, reason="нет docker CLI")


def compose(*args: str) -> None:
    subprocess.run(["docker", "compose", *args], cwd=ROOT, check=True, capture_output=True)


@pytest.fixture
async def pg():
    conn = await asyncpg.connect(DB_URL)
    yield conn
    await conn.close()


@pytest.fixture
async def api():
    async with httpx.AsyncClient(base_url=API, timeout=10) as client:
        await client.post("/demo/reset-faults")
        await wait_idle(client)
        yield client


async def wait_idle(client, timeout=120):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if not any(t["status"] in ACTIVE for t in (await client.get("/trips", params={"limit": 100})).json()):
            return
        await asyncio.sleep(0.5)
    raise AssertionError("остались незавершённые заказы")


async def create(client) -> str:
    r = await client.post("/trips", json=BODY, headers={"Idempotency-Key": f"outbox-{uuid.uuid4()}"})
    assert r.status_code == 202
    return r.json()["tripId"]


async def wait_status(client, trip_id, statuses, timeout=90) -> dict:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        trip = (await client.get(f"/trips/{trip_id}")).json()
        if trip["status"] in statuses:
            return trip
        await asyncio.sleep(0.3)
    raise AssertionError(f"заказ {trip_id} не дошёл до {statuses}: {trip['status']}")


async def bookings(client, trip_id) -> dict[str, int]:
    data = (await client.get("/demo/supplier-reservations")).json()
    return {kind: sum(1 for i in v["items"] if i["tripId"] == trip_id) for kind, v in data.items()}


ONE_EACH = dict.fromkeys(("flight", "hotel", "insurance", "transfer"), 1)


# ---------------------------------------------------------------- outbox пишется вместе с заказом

async def test_order_and_outbox_task_are_written_together(api, pg):
    """Сразу после 202 у заказа уже есть задание в outbox (step_seq 0)."""
    compose_stop = shutil.which("docker") is not None
    if compose_stop:
        compose("stop", "worker")   # чтобы задание не успели забрать
    try:
        trip_id = await create(api)
        rows = await pg.fetch("SELECT step_seq, published_at FROM outbox WHERE order_id = $1", uuid.UUID(trip_id))
        assert [r["step_seq"] for r in rows] == [0]
        if compose_stop:
            assert rows[0]["published_at"] is None
    finally:
        if compose_stop:
            compose("start", "worker")
    await wait_status(api, trip_id, {"CONFIRMED"})


async def test_confirmed_order_leaves_no_pending_tasks(api, pg):
    trip_id = await create(api)
    await wait_status(api, trip_id, {"CONFIRMED"})
    oid = uuid.UUID(trip_id)
    pending = await pg.fetchval("SELECT count(*) FROM outbox WHERE order_id = $1 AND published_at IS NULL", oid)
    order = await pg.fetchrow("SELECT step_seq, locked_by, locked_until FROM orders WHERE id = $1", oid)
    assert pending == 0
    assert order["step_seq"] >= 5          # 4 позиции + финальный шаг
    assert order["locked_by"] is None and order["locked_until"] is None
    published = await pg.fetch("SELECT step_seq FROM outbox WHERE order_id = $1 ORDER BY id", oid)
    assert [r["step_seq"] for r in published] == list(range(order["step_seq"]))


# ---------------------------------------------------------------- дубли сообщений

async def test_duplicate_tasks_do_not_double_book(api, pg):
    """Пять одинаковых заданий на шаг 0 — заказ проходит один раз, брони не задваиваются."""
    trip_id = await create(api)
    oid = uuid.UUID(trip_id)
    for _ in range(5):
        await pg.execute("INSERT INTO outbox (order_id, step_seq) VALUES ($1, 0)", oid)
    await wait_status(api, trip_id, {"CONFIRMED"})
    assert await bookings(api, trip_id) == ONE_EACH
    books = await pg.fetchval("SELECT count(*) FROM saga_steps WHERE order_id = $1 AND action = 'book'", oid)
    assert books == 4


async def test_stale_task_for_finished_order_is_ignored(api, pg):
    trip_id = await create(api)
    await wait_status(api, trip_id, {"CONFIRMED"})
    oid = uuid.UUID(trip_id)
    before = await pg.fetchrow("SELECT version, step_seq FROM orders WHERE id = $1", oid)
    steps_before = await pg.fetchval("SELECT count(*) FROM saga_steps WHERE order_id = $1", oid)

    for seq in (0, 2, before["step_seq"]):
        await pg.execute("INSERT INTO outbox (order_id, step_seq) VALUES ($1, $2)", oid, seq)
    await asyncio.sleep(3)

    after = await pg.fetchrow("SELECT version, step_seq, status FROM orders WHERE id = $1", oid)
    assert after["status"] == "CONFIRMED"
    assert (after["version"], after["step_seq"]) == (before["version"], before["step_seq"])
    assert await pg.fetchval("SELECT count(*) FROM saga_steps WHERE order_id = $1", oid) == steps_before
    assert await pg.fetchval("SELECT count(*) FROM outbox WHERE order_id = $1 AND published_at IS NULL", oid) == 0


async def test_broken_message_does_not_stop_worker(api):
    connection = await aio_pika.connect_robust(RABBIT_URL)
    async with connection:
        channel = await connection.channel()
        for body in (b"not json", b'{"orderId": "x", "stepSeq": 0}', b'{"orderId": "%s", "stepSeq": -1}' % str(uuid.uuid4()).encode()):
            await channel.default_exchange.publish(aio_pika.Message(body), routing_key="saga.steps")
    trip_id = await create(api)
    assert (await wait_status(api, trip_id, {"CONFIRMED"}))["status"] == "CONFIRMED"


# ---------------------------------------------------------------- падение воркера

@needs_docker
async def test_worker_crash_mid_trip_resumes_without_double_booking(api, pg):
    await api.post("/demo/faults", json={"supplier": "TRANSFER", "mode": "slow", "count": 1})
    trip_id = await create(api)
    await wait_status(api, trip_id, {"IN_PROGRESS"})
    await asyncio.sleep(3)
    compose("kill", "worker")
    try:
        # API живёт без воркера; заказ стоит на месте
        frozen = (await api.get(f"/trips/{trip_id}")).json()
        assert frozen["status"] == "IN_PROGRESS"
        await asyncio.sleep(2)
        assert (await api.get(f"/trips/{trip_id}")).json()["steps"] == frozen["steps"]
    finally:
        compose("start", "worker")
    await wait_status(api, trip_id, {"CONFIRMED"}, timeout=120)
    assert await bookings(api, trip_id) == ONE_EACH


@needs_docker
async def test_orders_created_while_worker_is_down_are_processed_later(api, pg):
    compose("stop", "worker")
    try:
        trip_ids = [await create(api) for _ in range(3)]
        pending = await pg.fetchval("SELECT count(*) FROM outbox WHERE published_at IS NULL")
        assert pending >= 3
    finally:
        compose("start", "worker")
    for trip_id in trip_ids:
        await wait_status(api, trip_id, {"CONFIRMED"}, timeout=120)
        assert await bookings(api, trip_id) == ONE_EACH


@needs_docker
async def test_lost_task_is_recovered_by_reaper(api, pg):
    """Задание пропало (брокер потерял сообщение) — подстраховка ставит заказ в очередь заново.

    Долгий тест (~1 мин): заказ должен простоять STALE_SECONDS=30, подстраховка срабатывает раз в 15 с.
    """
    compose("stop", "worker")
    try:
        trip_id = await create(api)
        oid = uuid.UUID(trip_id)
        await pg.execute("DELETE FROM outbox WHERE order_id = $1", oid)
        await asyncio.sleep(31)
    finally:
        compose("start", "worker")
    trip = await wait_status(api, trip_id, {"CONFIRMED"}, timeout=90)
    assert trip["status"] == "CONFIRMED"
    assert await bookings(api, trip_id) == ONE_EACH
