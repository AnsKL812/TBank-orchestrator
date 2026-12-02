import hashlib
import json
import uuid

import httpx
from fastapi import APIRouter, Header, HTTPException, Request, Response
from fastapi.responses import JSONResponse

from . import config, db
from .models import FaultRequest, TripCreate, TripCreated

router = APIRouter(prefix="/api/v1")


def _request_hash(body: TripCreate) -> str:
    canonical = json.dumps(body.model_dump(mode="json", by_alias=True), sort_keys=True, ensure_ascii=False)
    return hashlib.sha256(canonical.encode()).hexdigest()


# ---------------------------------------------------------------- заказы
# Пути /trips сохранены для фронта; в БД это таблица orders.

@router.post("/trips", status_code=202, response_model=TripCreated)
async def create_trip(
    body: TripCreate,
    response: Response,
    idempotency_key: str | None = Header(None, alias="Idempotency-Key"),
):
    if not idempotency_key or not (8 <= len(idempotency_key) <= 128):
        raise HTTPException(400, "Нужен заголовок Idempotency-Key (8–128 символов, лучше UUID)")

    req_hash = _request_hash(body)
    order_id = uuid.uuid4()

    async with db.get_pool().acquire() as conn:
        async with conn.transaction():
            # Если такой ключ уже есть, INSERT ничего не вставит (и дождётся
            # параллельной транзакции с тем же ключом, если она идёт).
            inserted = await conn.fetchval(
                """INSERT INTO orders (id, client_id, idempotency_key, status, request_hash, customer)
                   VALUES ($1, $2, $3, 'NEW', $4, $5)
                   ON CONFLICT (idempotency_key) DO NOTHING
                   RETURNING id""",
                order_id, body.customer.email, idempotency_key, req_hash, body.customer.model_dump(mode="json"),
            )

            if inserted is None:
                existing = await conn.fetchrow(
                    "SELECT id, request_hash, status FROM orders WHERE idempotency_key = $1", idempotency_key
                )
                if existing["request_hash"] != req_hash:
                    raise HTTPException(409, "Этот Idempotency-Key уже использован с другим телом запроса")
                response.status_code = 200
                return TripCreated(tripId=str(existing["id"]), status=existing["status"], duplicate=True)

            count = 0
            for item_type in db.ITEM_ORDER:
                part = getattr(body, item_type)
                if part is None:
                    continue
                count += 1
                details = part.model_dump(mode="json", by_alias=True, exclude={"alternativeHotelIds"})
                alternatives = getattr(part, "alternativeHotelIds", [])
                await conn.execute(
                    """INSERT INTO order_items (order_id, type, status, details, alternatives, request_id)
                       VALUES ($1, $2, 'PENDING', $3, $4, $5)""",
                    order_id, item_type, details, alternatives, f"{order_id}:{item_type}",
                )
            # Transactional outbox: задание для воркера в той же транзакции, что и заказ.
            # Нет заказа — нет задания, есть заказ — задание обязательно будет.
            await db.enqueue(conn, order_id, 0)

    return TripCreated(tripId=str(order_id), status="NEW", duplicate=False)


def _item_view(i) -> dict:
    return {
        "type": i["type"],
        "status": i["status"],
        "bookingRef": i["provider_ref"],
        "attempts": i["attempt_count"],
        "details": i["details"],
        "note": i["note"],
        "lastError": i["last_error"],
    }


@router.get("/trips/{trip_id}")
async def get_trip(trip_id: uuid.UUID):
    order = await db.fetchrow("SELECT * FROM orders WHERE id = $1", trip_id)
    if order is None:
        raise HTTPException(404, "Заказ не найден")
    items = await db.fetch(
        f"SELECT * FROM order_items WHERE order_id = $1 ORDER BY {db.ITEM_POSITION_SQL}", trip_id
    )
    return {
        "tripId": str(order["id"]),
        "status": order["status"],
        "customer": order["customer"],
        "cancelRequested": order["cancel_requested"],
        "steps": [_item_view(i) for i in items],
        "createdAt": order["created_at"].isoformat(),
        "updatedAt": order["updated_at"].isoformat(),
    }


FINAL_STATUSES = ("CONFIRMED", "CANCELLED", "FAILED")


@router.get("/trips/{trip_id}/events")
async def get_trip_events(trip_id: uuid.UUID):
    """Таймлайн: создание заказа + журнал saga_steps (book/check/cancel) + итоговый статус."""
    order = await db.fetchrow("SELECT status, created_at, updated_at FROM orders WHERE id = $1", trip_id)
    if order is None:
        raise HTTPException(404, "Заказ не найден")
    rows = await db.fetch(
        """SELECT i.type, s.action, s.request_id, s.outcome, s.created_at
             FROM saga_steps s JOIN order_items i ON i.id = s.item_id
            WHERE s.order_id = $1 ORDER BY s.id""",
        trip_id,
    )
    events = [{"at": order["created_at"].isoformat(), "step": None, "event": "CREATED", "details": None}]
    events += [{"at": r["created_at"].isoformat(), "step": r["type"], "event": r["action"],
                "details": r["outcome"] or "ждём ответ поставщика"} for r in rows]
    if order["status"] in FINAL_STATUSES:
        events.append({"at": order["updated_at"].isoformat(), "step": None, "event": order["status"], "details": None})
    return events


@router.get("/trips")
async def list_trips(limit: int = 20):
    rows = await db.fetch(
        "SELECT id, idempotency_key, status, created_at FROM orders ORDER BY created_at DESC LIMIT $1",
        min(max(limit, 1), 100),
    )
    return [{"tripId": str(r["id"]), "idempotencyKey": r["idempotency_key"], "status": r["status"],
             "createdAt": r["created_at"].isoformat()} for r in rows]


@router.post("/trips/{trip_id}/cancel", status_code=202)
async def cancel_trip(trip_id: uuid.UUID):
    async with db.get_pool().acquire() as conn:
        async with conn.transaction():
            row = await conn.fetchrow(
                """UPDATE orders SET cancel_requested = TRUE
                    WHERE id = $1 AND status IN ('NEW', 'IN_PROGRESS', 'CONFIRMED')
                RETURNING status, step_seq""",
                trip_id,
            )
            if row is None:
                current = await conn.fetchrow("SELECT status FROM orders WHERE id = $1", trip_id)
                if current is None:
                    raise HTTPException(404, "Заказ не найден")
                raise HTTPException(409, f"Нельзя отменить заказ в статусе {current['status']}")
            # Будим сагу сразу, не дожидаясь паузы. Если задание на этот шаг уже в очереди,
            # лишнее отсеется по step_seq.
            await db.enqueue(conn, trip_id, row["step_seq"])
    return {"tripId": str(trip_id), "status": row["status"], "cancelRequested": True}


@router.post("/trips/{trip_id}/retry-compensation", status_code=202)
async def retry_compensation(trip_id: uuid.UUID):
    """Ручной разбор: заказ в FAILED (отмена у поставщика не удалась) снова отправляется на компенсацию.

    Вызывать, когда поставщик снова доступен. Счётчики попыток отмены обнуляются,
    воркер продолжит с той позиции, на которой остановился. Отмена у поставщика идемпотентна,
    поэтому повтор безопасен.
    """
    async with db.get_pool().acquire() as conn:
        async with conn.transaction():
            row = await conn.fetchrow(
                """UPDATE orders SET status = 'COMPENSATING'
                    WHERE id = $1 AND status = 'FAILED'
                RETURNING status, step_seq""",
                trip_id,
            )
            if row is None:
                current = await conn.fetchrow("SELECT status FROM orders WHERE id = $1", trip_id)
                if current is None:
                    raise HTTPException(404, "Заказ не найден")
                raise HTTPException(409, f"Повторить компенсацию можно только для FAILED, сейчас {current['status']}")
            await conn.execute(
                """UPDATE order_items SET compensation_attempts = 0, updated_at = now()
                    WHERE order_id = $1 AND status IN ('CONFIRMED', 'UNKNOWN', 'BOOKING', 'CANCELLING')""",
                trip_id,
            )
            await db.enqueue(conn, trip_id, row["step_seq"])
    return {"tripId": str(trip_id), "status": row["status"]}


# ---------------------------------------------------------------- для показа

async def _proxy(request: Request, method: str, path: str, json_body: dict | None = None) -> JSONResponse:
    try:
        resp = await request.app.state.http.request(method, f"{config.SUPPLIER_URL}{path}", json=json_body)
    except httpx.HTTPError as exc:
        raise HTTPException(502, f"Имитатор поставщиков недоступен: {exc.__class__.__name__}")
    return JSONResponse(resp.json(), status_code=resp.status_code)


@router.post("/demo/faults")
async def set_fault(body: FaultRequest, request: Request):
    """Включить сбой у имитатора: reject, timeout, error500, ambiguous, slow, cancel_error."""
    return await _proxy(request, "POST", "/_control/faults", body.model_dump())


@router.get("/demo/faults")
async def get_faults(request: Request):
    return await _proxy(request, "GET", "/_control/faults")


@router.get("/demo/supplier-reservations")
async def supplier_reservations(request: Request):
    """Сколько броней реально создано у поставщиков (доказательство, что дублей нет)."""
    return await _proxy(request, "GET", "/_control/reservations")


@router.post("/demo/reset-faults")
async def reset_faults(request: Request):
    return await _proxy(request, "POST", "/_control/reset-faults")
