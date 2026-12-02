"""Воркер саги: transactional outbox -> RabbitMQ -> шаг саги.

Запуск: python -m app.worker. В одном процессе три задачи:

1. Ретранслятор (relay) — шаблон «Опрашивающий издатель»: берёт из outbox неотправленные
   задания, которым пора (available_at <= now()), публикует в RabbitMQ с подтверждением
   брокера и ставит published_at. Упадёт между публикацией и коммитом — задание уйдёт
   ещё раз; дубль отсеет потребитель.
2. Потребитель (consumer): сообщение {orderId, stepSeq} -> аренда заказа -> один шаг саги ->
   одной транзакцией step_seq + 1 и следующее задание в outbox (с паузой) -> ack.
   Сообщение со старым stepSeq — дубль, его просто подтверждаем.
3. Подстраховка (reaper): активный заказ без неотправленных заданий и без движения
   STALE_SECONDS — снова ставим в outbox. Нужна, если брокер потерял сообщение.

Несколько воркеров можно запускать параллельно: outbox читается через SKIP LOCKED,
заказ арендуется (locked_by / locked_until), очередь общая.
"""
import asyncio
import json
import logging
import signal
import uuid

import aio_pika
from aio_pika.abc import AbstractIncomingMessage

from . import config, db, saga
from .suppliers import SupplierClient

log = logging.getLogger("orchestrator.worker")

ACTIVE_SQL = "(status IN ('NEW', 'IN_PROGRESS', 'COMPENSATING') OR (status = 'CONFIRMED' AND cancel_requested))"

# Аренда заказа под шаг step_seq. Не вышло — либо сообщение устарело, либо заказ занят.
CLAIM_SQL = f"""
UPDATE orders
   SET locked_by = $3,
       locked_until = now() + make_interval(secs => $4::double precision)
 WHERE id = $1 AND step_seq = $2 AND {ACTIVE_SQL}
   AND (locked_until IS NULL OR locked_until < now() OR locked_by = $3)
RETURNING id, status, cancel_requested, step_seq
"""

# После шага: следующий номер шага и снятие аренды. Только если аренда ещё наша.
FINISH_SQL = f"""
UPDATE orders
   SET step_seq = step_seq + 1, locked_by = NULL, locked_until = NULL
 WHERE id = $1 AND locked_by = $2
RETURNING step_seq, {ACTIVE_SQL} AS active
"""

RELAY_SELECT_SQL = """
SELECT id, order_id, step_seq FROM outbox
 WHERE published_at IS NULL AND available_at <= now()
 ORDER BY available_at, id
 LIMIT $1
   FOR UPDATE SKIP LOCKED
"""

REAPER_SQL = """
INSERT INTO outbox (order_id, step_seq)
SELECT o.id, o.step_seq FROM orders o
 WHERE (o.status IN ('NEW', 'IN_PROGRESS', 'COMPENSATING') OR (o.status = 'CONFIRMED' AND o.cancel_requested))
   AND (o.locked_until IS NULL OR o.locked_until < now())
   AND o.updated_at < now() - make_interval(secs => $1::double precision)
   AND NOT EXISTS (SELECT 1 FROM outbox x WHERE x.order_id = o.id AND x.published_at IS NULL)
RETURNING order_id
"""

CLEANUP_SQL = "DELETE FROM outbox WHERE published_at < now() - interval '1 hour'"


# ---------------------------------------------------------------- сообщения

def encode(order_id: uuid.UUID, step_seq: int) -> bytes:
    return json.dumps({"orderId": str(order_id), "stepSeq": step_seq}).encode()


def decode(body: bytes) -> tuple[uuid.UUID, int]:
    data = json.loads(body)
    step_seq = data["stepSeq"]
    if not isinstance(step_seq, int) or isinstance(step_seq, bool) or step_seq < 0:
        raise ValueError(f"плохой stepSeq: {step_seq!r}")
    return uuid.UUID(data["orderId"]), step_seq


# ---------------------------------------------------------------- шаг саги по сообщению

async def handle(order_id: uuid.UUID, step_seq: int, client: SupplierClient) -> str:
    """Обработать одно задание. Возвращает, что произошло: done | stale | busy."""
    pool = db.get_pool()
    order = await pool.fetchrow(CLAIM_SQL, order_id, step_seq, config.WORKER_ID, config.LEASE_SECONDS)
    if order is None:
        current = await pool.fetchrow("SELECT step_seq, locked_until FROM orders WHERE id = $1", order_id)
        if current is None or current["step_seq"] != step_seq or current["locked_until"] is None:
            return "stale"   # дубль, заказ уже ушёл дальше или завершён
        # Этот же шаг сейчас ведёт другой воркер (или упавший, чья аренда ещё не истекла).
        # Вернёмся, когда аренда кончится: если шаг уже сделан, задание окажется устаревшим.
        async with pool.acquire() as conn:
            await db.enqueue(conn, order_id, step_seq, delay=config.LEASE_SECONDS)
        return "busy"

    try:
        delay = await saga.advance(order, client)
    except Exception:
        log.exception("Ошибка на шаге %s заказа %s", step_seq, order_id)
        delay = 2.0

    async with pool.acquire() as conn:
        async with conn.transaction():
            row = await conn.fetchrow(FINISH_SQL, order_id, config.WORKER_ID)
            if row is not None and row["active"]:
                await db.enqueue(conn, order_id, row["step_seq"], delay)
    return "done"


async def on_message(message: AbstractIncomingMessage, client: SupplierClient) -> None:
    try:
        order_id, step_seq = decode(message.body)
    except (ValueError, KeyError, TypeError) as exc:
        log.error("Битое сообщение %r: %s", message.body[:200], exc)
        await message.reject(requeue=False)
        return
    try:
        result = await handle(order_id, step_seq, client)
    except Exception:
        # Например, БД недоступна. Вернём сообщение в очередь чуть позже.
        log.exception("Не удалось обработать заказ %s шаг %s", order_id, step_seq)
        await asyncio.sleep(1)
        await message.nack(requeue=True)
        return
    log.debug("Заказ %s шаг %s: %s", order_id, step_seq, result)
    await message.ack()


async def consume(channel: aio_pika.abc.AbstractChannel, client: SupplierClient, stop: asyncio.Event) -> None:
    queue = await channel.declare_queue(config.QUEUE_NAME, durable=True)
    tasks: set[asyncio.Task] = set()
    async with queue.iterator() as messages:
        async for message in messages:
            # prefetch ограничивает число сообщений в работе, поэтому задач не больше PREFETCH
            task = asyncio.create_task(on_message(message, client))
            tasks.add(task)
            task.add_done_callback(tasks.discard)
            if stop.is_set():
                break
    if tasks:
        await asyncio.gather(*tasks, return_exceptions=True)


# ---------------------------------------------------------------- ретранслятор и подстраховка

async def relay_once(channel: aio_pika.abc.AbstractChannel) -> int:
    """Опубликовать порцию заданий из outbox. Возвращает, сколько отправлено."""
    async with db.get_pool().acquire() as conn:
        async with conn.transaction():
            rows = await conn.fetch(RELAY_SELECT_SQL, config.RELAY_BATCH)
            for r in rows:
                # publisher confirms: publish ждёт подтверждения брокера
                await channel.default_exchange.publish(
                    aio_pika.Message(encode(r["order_id"], r["step_seq"]),
                                     delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                                     content_type="application/json",
                                     message_id=str(r["id"])),
                    routing_key=config.QUEUE_NAME,
                )
            if rows:
                await conn.execute("UPDATE outbox SET published_at = now() WHERE id = ANY($1::bigint[])",
                                   [r["id"] for r in rows])
    return len(rows)


async def relay(channel: aio_pika.abc.AbstractChannel, stop: asyncio.Event) -> None:
    while not stop.is_set():
        try:
            sent = await relay_once(channel)
        except Exception:
            log.exception("Ретранслятор: ошибка, повтор через 1 с")
            sent = 0
            await _sleep(stop, 1.0)
        if sent < config.RELAY_BATCH:
            await _sleep(stop, config.RELAY_INTERVAL)


async def reaper(stop: asyncio.Event) -> None:
    while not stop.is_set():
        await _sleep(stop, config.REAPER_INTERVAL)
        try:
            revived = await db.fetch(REAPER_SQL, config.STALE_SECONDS)
            for r in revived:
                log.warning("Заказ %s завис без задания — поставлен в outbox заново", r["order_id"])
            await db.get_pool().execute(CLEANUP_SQL)
        except Exception:
            log.exception("Подстраховка: ошибка")


async def _sleep(stop: asyncio.Event, seconds: float) -> None:
    try:
        await asyncio.wait_for(stop.wait(), timeout=seconds)
    except asyncio.TimeoutError:
        pass


# ---------------------------------------------------------------- запуск

async def connect_rabbit(retries: int = 60) -> aio_pika.abc.AbstractRobustConnection:
    for attempt in range(1, retries + 1):
        try:
            return await aio_pika.connect_robust(config.RABBITMQ_URL)
        except Exception as exc:  # брокер ещё стартует
            log.warning("RabbitMQ недоступен (%s), попытка %s/%s", exc.__class__.__name__, attempt, retries)
            await asyncio.sleep(1)
    raise RuntimeError("Не удалось подключиться к RabbitMQ")


async def main() -> None:
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
        except NotImplementedError:   # Windows
            pass

    await db.connect()
    connection = await connect_rabbit()
    publish_channel = await connection.channel(publisher_confirms=True)
    consume_channel = await connection.channel()
    await consume_channel.set_qos(prefetch_count=config.PREFETCH)
    await publish_channel.declare_queue(config.QUEUE_NAME, durable=True)
    client = SupplierClient()
    log.info("Воркер %s запущен: очередь %s, prefetch %s", config.WORKER_ID, config.QUEUE_NAME, config.PREFETCH)

    tasks = [
        asyncio.create_task(relay(publish_channel, stop), name="relay"),
        asyncio.create_task(reaper(stop), name="reaper"),
        asyncio.create_task(consume(consume_channel, client, stop), name="consume"),
    ]
    try:
        await stop.wait()
    finally:
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await client.close()
        await connection.close()
        await db.close()
        log.info("Воркер остановлен")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    asyncio.run(main())
