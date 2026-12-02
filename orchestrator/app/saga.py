"""Сага: один шаг машины состояний заказа (advance). Вызывает её воркер (worker.py) по сообщению из RabbitMQ.

Главное правило: перед каждым вызовом поставщика статус позиции (BOOKING) и запись
в журнале saga_steps с request_id уже закоммичены в БД. Поэтому после падения в любой
момент мы знаем, что делали, и можем уточнить результат у поставщика по request_id.

Статусы заказа:  NEW -> IN_PROGRESS -> CONFIRMED
                              \\-> COMPENSATING -> CANCELLED | FAILED (нужен ручной разбор)
Статусы позиции: PENDING -> BOOKING -> CONFIRMED | UNKNOWN | FAILED; CANCELLING -> CANCELLED
"""
import logging
import random
import uuid

from . import config, db
from .suppliers import SupplierClient, SupplierResult

log = logging.getLogger("orchestrator.saga")

NEXT_ITEM_SQL = f"""
SELECT * FROM order_items
 WHERE order_id = $1 AND status <> 'CONFIRMED'
 ORDER BY {db.ITEM_POSITION_SQL} LIMIT 1
"""

# Что могло быть забронировано: отменяем в обратном порядке
NEXT_TO_CANCEL_SQL = f"""
SELECT * FROM order_items
 WHERE order_id = $1 AND status IN ('CONFIRMED', 'UNKNOWN', 'BOOKING', 'CANCELLING')
 ORDER BY {db.ITEM_POSITION_SQL} DESC LIMIT 1
"""


def backoff(n: int) -> float:
    """Экспоненциальная задержка с jitter: ~1, 2, 4, 8 секунд."""
    return min(config.BACKOFF_BASE * 2 ** max(n - 1, 0), config.BACKOFF_MAX) + random.uniform(0, 0.3)


def outcome(res: SupplierResult) -> str:
    """Короткий текст результата для журнала saga_steps."""
    if res.kind == "confirmed":
        return f"CONFIRMED {res.booking_ref}"
    if res.kind == "rejected":
        return f"REJECTED {res.reason or ''}".strip()
    if res.kind in ("cancelled", "not_found"):
        return res.kind.upper()
    return f"UNKNOWN {res.reason or res.kind}"


# ---------------------------------------------------------------- один шаг саги

async def advance(order, client: SupplierClient) -> float:
    """Один шаг машины состояний. Возвращает, через сколько секунд вернуться к заказу."""
    order_id, status = order["id"], order["status"]

    if order["cancel_requested"] and status in ("NEW", "IN_PROGRESS", "CONFIRMED"):
        log.info("Заказ %s: клиент отменил, запускаем компенсацию", order_id)
        await db.save_order(order_id, "COMPENSATING")
        return 0

    if status == "NEW":
        await db.save_order(order_id, "IN_PROGRESS")
        status = "IN_PROGRESS"
    if status == "IN_PROGRESS":
        return await forward(order_id, client)
    if status == "COMPENSATING":
        return await compensate(order_id, client)
    return 0


# ---------------------------------------------------------------- прямой ход

async def forward(order_id: uuid.UUID, client: SupplierClient) -> float:
    item = await db.fetchrow(NEXT_ITEM_SQL, order_id)
    if item is None:
        await db.save_order(order_id, "CONFIRMED")
        log.info("Заказ %s подтверждён", order_id)
        return 0

    t, rid = item["type"], item["request_id"]

    if item["status"] == "PENDING":
        # 1. Сначала фиксируем намерение в БД (статус + запись в журнале), 2. потом вызываем поставщика.
        log_id = await db.save_item(order_id, item["id"],
                                    {"status": "BOOKING", "attempt_count": item["attempt_count"] + 1},
                                    logs=[("book", rid, None)])
        res = await client.reserve(t, rid, order_id, item["details"])
        return await on_reserve_result(order_id, item, res, log_id=log_id)

    if item["status"] in ("BOOKING", "UNKNOWN"):
        # Сюда попадаем после таймаута/неоднозначного ответа или после рестарта.
        # Не бронируем вслепую: сначала спрашиваем поставщика по request_id.
        res = await client.status(t, rid)
        if res.kind != "not_found":
            return await on_reserve_result(order_id, item, res)

        if item["attempt_count"] >= config.MAX_ATTEMPTS:
            await db.save_item(order_id, item["id"], {"status": "FAILED", "last_error": "supplier unreachable"},
                               logs=[("check", rid, "NOT_FOUND; поставщик недоступен, компенсация")],
                               order_status="COMPENSATING")
            return 0
        # Запрос до поставщика не дошёл — повторяем с ТЕМ ЖЕ request_id.
        log_id = await db.save_item(order_id, item["id"], {"status": "BOOKING",
                                                           "attempt_count": item["attempt_count"] + 1},
                                    logs=[("check", rid, "NOT_FOUND; повторяем бронь"), ("book", rid, None)])
        res = await client.reserve(t, rid, order_id, item["details"])
        return await on_reserve_result(order_id, item, res, log_id=log_id)

    # FAILED/CANCELLED и т.п. в заказе IN_PROGRESS быть не должно — откатываемся.
    log.warning("Позиция %s в неожиданном статусе %s, запускаем компенсацию", item["id"], item["status"])
    await db.save_order(order_id, "COMPENSATING")
    return 0


async def on_reserve_result(order_id: uuid.UUID, item, res: SupplierResult, log_id: int | None = None) -> float:
    """Разбираем ответ на book (log_id = запись журнала, созданная до вызова) или на check (log_id = None)."""
    t, rid = item["type"], item["request_id"]
    text = outcome(res)

    def journal(extra: str = "") -> dict:
        full = text + extra
        return {"close_log": (log_id, full)} if log_id is not None else {"logs": [("check", rid, full)]}

    if res.kind == "confirmed":
        await db.save_item(order_id, item["id"],
                           {"status": "CONFIRMED", "provider_ref": res.booking_ref, "check_count": 0, "last_error": None},
                           **journal())
        return config.STEP_DELAY

    if res.kind == "rejected":
        alternatives = list(item["alternatives"] or [])
        if t == "hotel" and alternatives:
            # Бизнес-отказ гостиницы: пробуем замену. Новый request_id — это новая бронь.
            alt = alternatives.pop(0)
            old = item["details"].get("hotelId")
            await db.save_item(order_id, item["id"], {
                "status": "PENDING",
                "details": {**item["details"], "hotelId": alt},
                "alternatives": alternatives,
                "request_id": f"{order_id}:{t}:{alt}",
                "check_count": 0,
                "note": f"замена: {old} -> {alt}",
                "last_error": res.reason,
            }, **journal(f"; замена {old} -> {alt}"))
            return 0.5

        # Замены нет — откатываем всё, что уже подтверждено.
        log.info("Заказ %s: %s отказал, компенсация", order_id, t)
        await db.save_item(order_id, item["id"], {"status": "FAILED", "last_error": res.reason},
                           order_status="COMPENSATING", **journal())
        return 0

    # pending / transient / прочее: результат неизвестен
    return await mark_unknown(order_id, item, res.reason or res.kind, journal())


async def mark_unknown(order_id: uuid.UUID, item, reason: str, journal: dict) -> float:
    checks = item["check_count"] + 1
    if checks > config.MAX_ATTEMPTS:
        # Так и не узнали результат. Позиция остаётся UNKNOWN — компенсация
        # отменит её по request_id (отмена у поставщика идемпотентна).
        await db.save_item(order_id, item["id"], {"status": "UNKNOWN", "check_count": checks, "last_error": reason},
                           order_status="COMPENSATING", **journal)
        return 0
    await db.save_item(order_id, item["id"], {"status": "UNKNOWN", "check_count": checks, "last_error": reason},
                       **journal)
    return backoff(checks)


# ---------------------------------------------------------------- компенсация

async def compensate(order_id: uuid.UUID, client: SupplierClient) -> float:
    item = await db.fetchrow(NEXT_TO_CANCEL_SQL, order_id)
    if item is None:
        await db.save_order(order_id, "CANCELLED", cancel_pending=True)
        log.info("Заказ %s отменён, компенсация завершена", order_id)
        return 0

    t, rid = item["type"], item["request_id"]
    if item["status"] != "CANCELLING":
        await db.save_item(order_id, item["id"], {"status": "CANCELLING"})

    res = await client.cancel(t, rid)
    if res.kind in ("cancelled", "not_found"):
        # not_found = бронь до поставщика не дошла, отменять нечего.
        await db.save_item(order_id, item["id"], {"status": "CANCELLED", "last_error": None},
                           logs=[("cancel", rid, outcome(res))])
        return config.STEP_DELAY

    n = item["compensation_attempts"] + 1
    reason = res.reason or res.kind
    if n >= config.MAX_COMPENSATION_ATTEMPTS:
        log.error("Заказ %s: не удалось отменить %s, нужен ручной разбор", order_id, t)
        await db.save_item(order_id, item["id"], {"compensation_attempts": n, "last_error": reason},
                           logs=[("cancel", rid, f"ERROR {reason}; нужен ручной разбор")], order_status="FAILED")
        return 0
    await db.save_item(order_id, item["id"], {"compensation_attempts": n, "last_error": reason},
                       logs=[("cancel", rid, f"ERROR {reason}; повтор")])
    return backoff(n)
