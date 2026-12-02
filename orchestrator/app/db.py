"""Доступ к БД (схема: schema.sql).

Таблицы: orders (заказ = сага), order_items (позиции), saga_steps (журнал обращений к поставщикам).
"""
import asyncio
import json
import logging
import uuid
from typing import Any, Iterable

import asyncpg

from . import config

log = logging.getLogger("orchestrator.db")

pool: asyncpg.Pool | None = None

# Порядок бронирования позиций
ITEM_ORDER = ["flight", "hotel", "insurance", "transfer"]
# Выражение для ORDER BY: позиции идут в порядке ITEM_ORDER
ITEM_POSITION_SQL = "array_position(ARRAY['flight','hotel','insurance','transfer']::text[], type)"

# Запись в журнал saga_steps: (action, request_id, outcome); action = book | check | cancel
Log = tuple[str, str, str | None]

ITEM_COLUMNS = {
    "status", "provider_ref", "attempt_count", "last_error",
    "details", "alternatives", "request_id", "check_count", "compensation_attempts", "note",
}


async def _init_conn(conn: asyncpg.Connection) -> None:
    await conn.set_type_codec("jsonb", encoder=json.dumps, decoder=json.loads, schema="pg_catalog")


async def connect(retries: int = 30) -> None:
    """Подключаемся к БД. В docker-compose Postgres может стартовать позже, поэтому ждём."""
    global pool
    for attempt in range(1, retries + 1):
        try:
            pool = await asyncpg.create_pool(config.DATABASE_URL, init=_init_conn, min_size=1, max_size=10)
            log.info("Подключились к БД")
            return
        except (OSError, asyncpg.PostgresError) as exc:
            log.warning("БД недоступна (%s), попытка %s/%s", exc, attempt, retries)
            await asyncio.sleep(1)
    raise RuntimeError("Не удалось подключиться к БД")


async def close() -> None:
    if pool is not None:
        await pool.close()


def get_pool() -> asyncpg.Pool:
    assert pool is not None, "БД не инициализирована"
    return pool


async def fetchrow(sql: str, *args: Any) -> asyncpg.Record | None:
    return await get_pool().fetchrow(sql, *args)


async def fetch(sql: str, *args: Any) -> list[asyncpg.Record]:
    return await get_pool().fetch(sql, *args)


async def enqueue(conn: asyncpg.Connection, order_id: uuid.UUID, step_seq: int, delay: float = 0.0) -> None:
    """Transactional outbox: задание «сделай шаг step_seq саги заказа» — в транзакции вызывающего.

    Ретранслятор опубликует его в RabbitMQ не раньше чем через delay секунд.
    """
    await conn.execute(
        """INSERT INTO outbox (order_id, step_seq, available_at)
           VALUES ($1, $2, now() + make_interval(secs => $3::double precision))""",
        order_id, step_seq, delay,
    )


async def _insert_logs(conn: asyncpg.Connection, order_id: uuid.UUID, item_id: int, logs: Iterable[Log]) -> int | None:
    last_id = None
    for action, request_id, outcome in logs:
        last_id = await conn.fetchval(
            """INSERT INTO saga_steps (order_id, item_id, action, request_id, outcome)
               VALUES ($1, $2, $3, $4, $5) RETURNING id""",
            order_id, item_id, action, request_id, outcome,
        )
    return last_id


async def save_item(
    order_id: uuid.UUID,
    item_id: int,
    fields: dict[str, Any],
    logs: Iterable[Log] = (),
    close_log: tuple[int, str] | None = None,
    order_status: str | None = None,
) -> int | None:
    """Меняем позицию, пишем журнал и (опционально) статус заказа — одной транзакцией.

    close_log = (id записи журнала, outcome): дописать результат к записи, созданной до вызова поставщика.
    Возвращает id последней вставленной записи журнала.
    """
    unknown = set(fields) - ITEM_COLUMNS
    if unknown:
        raise ValueError(f"Неизвестные колонки позиции: {unknown}")
    cols = list(fields)
    sets = "".join(f"{col} = ${i + 2}, " for i, col in enumerate(cols))
    async with get_pool().acquire() as conn:
        async with conn.transaction():
            await conn.execute(
                f"UPDATE order_items SET {sets}updated_at = now() WHERE id = $1",
                item_id, *[fields[c] for c in cols],
            )
            if close_log:
                await conn.execute("UPDATE saga_steps SET outcome = $2 WHERE id = $1", *close_log)
            log_id = await _insert_logs(conn, order_id, item_id, logs)
            if order_status:
                await conn.execute("UPDATE orders SET status = $2 WHERE id = $1", order_id, order_status)
    return log_id


async def save_order(order_id: uuid.UUID, status: str, cancel_pending: bool = False) -> None:
    """Меняем статус заказа. cancel_pending: позиции, до которых не дошли, помечаем отменёнными."""
    async with get_pool().acquire() as conn:
        async with conn.transaction():
            if cancel_pending:
                await conn.execute(
                    "UPDATE order_items SET status = 'CANCELLED', note = 'не бронировалась', updated_at = now() "
                    "WHERE order_id = $1 AND status = 'PENDING'",
                    order_id,
                )
            await conn.execute("UPDATE orders SET status = $2 WHERE id = $1", order_id, status)
