"""Имитатор четырёх поставщиков: авиакомпания, гостиница, страховка, трансфер.

Реальных бронирований и платежей нет. Состояние в памяти: при рестарте
имитатора всё сбрасывается (во время показа его не перезапускаем).

Режимы сбоев (включаются через POST /_control/faults):
  ok           — всё подтверждается
  reject       — бизнес-отказ (422, NO_AVAILABILITY)
  timeout      — бронь СОЗДАЁТСЯ, но ответ приходит позже таймаута клиента
  error500     — 500, бронь не создаётся
  ambiguous    — 202 PENDING, через AMBIGUOUS_SECONDS становится CONFIRMED
  slow         — подтверждение с задержкой SLOW_SECONDS (меньше таймаута)
  cancel_error — отмена брони отвечает 500
"""
import asyncio
import os
import random
import time
from typing import Literal

from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

TIMEOUT_SLEEP = float(os.getenv("TIMEOUT_SLEEP", "10"))
SLOW_SECONDS = float(os.getenv("SLOW_SECONDS", "2"))
AMBIGUOUS_SECONDS = float(os.getenv("AMBIGUOUS_SECONDS", "3"))

PREFIX = {"flight": "FL", "hotel": "HT", "insurance": "IN", "transfer": "TR"}
Mode = Literal["ok", "reject", "timeout", "error500", "ambiguous", "slow", "cancel_error"]

reservations: dict[str, dict[str, dict]] = {k: {} for k in PREFIX}
faults: dict[str, dict] = {k: {"mode": "ok", "count": 0} for k in PREFIX}

app = FastAPI(title="Имитатор поставщиков (Т-Путешествия)")


class ReserveIn(BaseModel):
    requestId: str
    tripId: str
    details: dict = Field(default_factory=dict)


class FaultIn(BaseModel):
    supplier: str
    mode: Mode
    count: int = 1  # -1 = пока не выключат


def _kind(kind: str) -> str:
    kind = kind.lower()
    if kind not in PREFIX:
        raise HTTPException(404, f"Неизвестный поставщик {kind}")
    return kind


def _take_fault(kind: str, op: str) -> str:
    """Возвращает режим для этого вызова и уменьшает счётчик."""
    f = faults[kind]
    mode = f["mode"]
    applies = (mode == "cancel_error") == (op == "cancel")
    if mode == "ok" or not applies:
        return "ok"
    if f["count"] > 0:
        f["count"] -= 1
        if f["count"] == 0:
            faults[kind] = {"mode": "ok", "count": 0}
    return mode


def _resolve(rec: dict) -> dict:
    if rec["status"] == "PENDING" and time.time() >= rec["resolveAt"]:
        rec["status"] = "CONFIRMED"
    return rec


def _view(rec: dict) -> dict:
    return {k: rec.get(k) for k in ("requestId", "status", "bookingRef", "reason")}


def _reserve_response(rec: dict) -> JSONResponse:
    code = {"CONFIRMED": 200, "REJECTED": 422, "PENDING": 202, "CANCELLED": 200}[rec["status"]]
    return JSONResponse(_view(rec), status_code=code)


@app.post("/suppliers/{kind}/reservations")
async def reserve(kind: str, body: ReserveIn):
    kind = _kind(kind)
    existing = reservations[kind].get(body.requestId)
    if existing:
        # Идемпотентность: тот же requestId -> тот же результат, без новой брони.
        return _reserve_response(_resolve(existing))

    mode = _take_fault(kind, "reserve")
    if mode == "error500":
        return JSONResponse({"error": "internal error"}, status_code=500)

    rec = {"requestId": body.requestId, "tripId": body.tripId, "details": body.details,
           "createdAt": time.time(), "bookingRef": None, "reason": None}
    if mode == "reject":
        rec.update(status="REJECTED", reason="NO_AVAILABILITY")
    elif mode == "ambiguous":
        rec.update(status="PENDING", resolveAt=time.time() + AMBIGUOUS_SECONDS,
                   bookingRef=f"{PREFIX[kind]}-{random.randint(1000, 9999)}")
    else:
        rec.update(status="CONFIRMED", bookingRef=f"{PREFIX[kind]}-{random.randint(1000, 9999)}")
    reservations[kind][body.requestId] = rec

    if mode == "timeout":
        await asyncio.sleep(TIMEOUT_SLEEP)   # бронь уже есть, а клиент ответа не дождётся
    elif mode == "slow":
        await asyncio.sleep(SLOW_SECONDS)
    return _reserve_response(rec)


@app.get("/suppliers/{kind}/reservations/{request_id}")
async def get_reservation(kind: str, request_id: str):
    rec = reservations[_kind(kind)].get(request_id)
    if rec is None:
        return JSONResponse({"requestId": request_id, "status": "NOT_FOUND"}, status_code=404)
    return _view(_resolve(rec))


@app.post("/suppliers/{kind}/reservations/{request_id}/cancel")
async def cancel_reservation(kind: str, request_id: str):
    kind = _kind(kind)
    if _take_fault(kind, "cancel") == "cancel_error":
        return JSONResponse({"error": "cancel failed"}, status_code=500)
    rec = reservations[kind].get(request_id)
    if rec is None:
        return JSONResponse({"requestId": request_id, "status": "NOT_FOUND"}, status_code=404)
    rec["status"] = "CANCELLED"   # повторная отмена тоже вернёт CANCELLED
    return _view(rec)


# ---------------------------------------------------------------- управление для показа

@app.post("/_control/faults")
async def set_fault(body: FaultIn):
    kind = _kind(body.supplier)
    faults[kind] = {"mode": body.mode, "count": body.count if body.mode != "ok" else 0}
    return faults


@app.get("/_control/faults")
async def get_faults():
    return faults


@app.post("/_control/reset-faults")
async def reset_faults():
    for k in faults:
        faults[k] = {"mode": "ok", "count": 0}
    return faults


@app.get("/_control/reservations")
async def list_reservations(tripId: str | None = None):
    result = {}
    for kind, recs in reservations.items():
        items = [_view(_resolve(r)) | {"tripId": r["tripId"]} for r in recs.values()
                 if tripId is None or r["tripId"] == tripId]
        result[kind] = {"total": len(items), "items": items}
    return result


@app.get("/health")
async def health():
    return {"status": "ok"}
