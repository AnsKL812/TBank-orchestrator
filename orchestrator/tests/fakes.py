"""Подделки для unit-тестов саги: БД в памяти и поставщик со сценарием ответов.

FakeDB подменяет функции app.db, которые вызывает saga.py (fetchrow, save_item, save_order).
FakeSupplier повторяет поведение имитатора: идемпотентность по request_id, отказ,
таймаут (бронь создана, ответ потерян), 500, «в обработке», ошибка отмены.
"""
import copy
import uuid

from app import db, saga
from app.suppliers import SupplierResult


class FakeDB:
    def __init__(self) -> None:
        self.orders: dict[uuid.UUID, dict] = {}
        self.items: dict[int, dict] = {}
        self.journal: list[dict] = []

    # -------------------------------------------------- данные

    def new_order(self, types=("flight", "hotel", "insurance", "transfer"), alternatives=("H-102",)) -> uuid.UUID:
        oid = uuid.uuid4()
        self.orders[oid] = {"id": oid, "status": "NEW", "cancel_requested": False}
        details = {"flight": {"from": "OMS", "to": "LED"}, "hotel": {"hotelId": "H-101"},
                   "insurance": {"plan": "basic"}, "transfer": {"from": "LED airport", "to": "hotel"}}
        for t in types:
            iid = len(self.items) + 1
            self.items[iid] = dict(
                id=iid, order_id=oid, type=t, status="PENDING", request_id=f"{oid}:{t}",
                details=copy.deepcopy(details[t]), alternatives=list(alternatives) if t == "hotel" else [],
                provider_ref=None, attempt_count=0, check_count=0, compensation_attempts=0,
                last_error=None, note=None,
            )
        return oid

    def items_of(self, oid) -> list[dict]:
        return sorted((i for i in self.items.values() if i["order_id"] == oid),
                      key=lambda i: db.ITEM_ORDER.index(i["type"]))

    def item(self, oid, item_type) -> dict:
        return next(i for i in self.items_of(oid) if i["type"] == item_type)

    def statuses(self, oid) -> dict[str, str]:
        return {i["type"]: i["status"] for i in self.items_of(oid)}

    def journal_of(self, oid) -> list[tuple[str, str, str | None]]:
        return [(j["type"], j["action"], j["outcome"]) for j in self.journal if j["order_id"] == oid]

    # -------------------------------------------------- подмена app.db

    async def fetchrow(self, sql, *args):
        oid = args[0]
        if sql is saga.NEXT_ITEM_SQL:
            rest = [i for i in self.items_of(oid) if i["status"] != "CONFIRMED"]
            return copy.deepcopy(rest[0]) if rest else None
        if sql is saga.NEXT_TO_CANCEL_SQL:
            rest = [i for i in self.items_of(oid) if i["status"] in ("CONFIRMED", "UNKNOWN", "BOOKING", "CANCELLING")]
            return copy.deepcopy(rest[-1]) if rest else None
        raise AssertionError(f"неожиданный SQL: {sql}")

    async def save_item(self, order_id, item_id, fields, logs=(), close_log=None, order_status=None):
        unknown = set(fields) - db.ITEM_COLUMNS
        assert not unknown, f"неизвестные колонки: {unknown}"
        item = self.items[item_id]
        item.update(copy.deepcopy(fields))
        if close_log:
            self.journal[close_log[0]]["outcome"] = close_log[1]
        last = None
        for action, rid, outcome in logs:
            assert action in ("book", "check", "cancel")
            self.journal.append(dict(order_id=order_id, type=item["type"], action=action,
                                     request_id=rid, outcome=outcome))
            last = len(self.journal) - 1
        if order_status:
            self.orders[order_id]["status"] = order_status
        return last

    async def save_order(self, order_id, status, cancel_pending=False):
        if cancel_pending:
            for i in self.items_of(order_id):
                if i["status"] == "PENDING":
                    i.update(status="CANCELLED", note="не бронировалась")
        self.orders[order_id]["status"] = status

    def install(self, monkeypatch) -> None:
        monkeypatch.setattr(db, "fetchrow", self.fetchrow)
        monkeypatch.setattr(db, "save_item", self.save_item)
        monkeypatch.setattr(db, "save_order", self.save_order)


class FakeSupplier:
    """reserve_plan / cancel_plan: тип позиции -> список действий на ближайшие вызовы.

    reserve: ok | reject | timeout | error | pending | pending_forever
    cancel:  ok | error
    """

    def __init__(self) -> None:
        self.bookings: dict[str, dict] = {}
        self.reserve_plan: dict[str, list[str]] = {}
        self.cancel_plan: dict[str, list[str]] = {}
        self.calls: list[tuple[str, str, str]] = []

    def plan_reserve(self, item_type: str, *actions: str) -> None:
        self.reserve_plan.setdefault(item_type, []).extend(actions)

    def plan_cancel(self, item_type: str, *actions: str) -> None:
        self.cancel_plan.setdefault(item_type, []).extend(actions)

    def booked(self, item_type: str) -> list[dict]:
        return [b for b in self.bookings.values() if b["type"] == item_type]

    def calls_of(self, op: str) -> list[tuple[str, str]]:
        return [(t, rid) for o, t, rid in self.calls if o == op]

    @staticmethod
    def _view(b: dict) -> SupplierResult:
        kind = {"CONFIRMED": "confirmed", "REJECTED": "rejected", "PENDING": "pending",
                "CANCELLED": "cancelled"}[b["status"]]
        return SupplierResult(kind, booking_ref=b["ref"], reason=b.get("reason"))

    async def reserve(self, item_type, request_id, order_id, details):
        self.calls.append(("reserve", item_type, request_id))
        if request_id in self.bookings:
            return self._view(self.bookings[request_id])
        plan = self.reserve_plan.get(item_type) or []
        action = plan.pop(0) if plan else "ok"
        ref = f"{item_type[:2].upper()}-{len(self.bookings) + 1:04d}"
        if action == "error":
            return SupplierResult("transient", reason="HTTP 500")
        if action == "reject":
            self.bookings[request_id] = dict(type=item_type, status="REJECTED", ref=None, reason="NO_AVAILABILITY")
            return self._view(self.bookings[request_id])
        if action in ("pending", "pending_forever"):
            self.bookings[request_id] = dict(type=item_type, status="PENDING", ref=ref,
                                             checks_left=10**9 if action == "pending_forever" else 2)
            return self._view(self.bookings[request_id])
        self.bookings[request_id] = dict(type=item_type, status="CONFIRMED", ref=ref, details=details)
        if action == "timeout":
            return SupplierResult("transient", reason="timeout")
        return self._view(self.bookings[request_id])

    async def status(self, item_type, request_id):
        self.calls.append(("status", item_type, request_id))
        b = self.bookings.get(request_id)
        if b is None:
            return SupplierResult("not_found")
        if b["status"] == "PENDING":
            b["checks_left"] -= 1
            if b["checks_left"] <= 0:
                b["status"] = "CONFIRMED"
        return self._view(b)

    async def cancel(self, item_type, request_id):
        self.calls.append(("cancel", item_type, request_id))
        plan = self.cancel_plan.get(item_type) or []
        if (plan.pop(0) if plan else "ok") == "error":
            return SupplierResult("transient", reason="HTTP 500")
        b = self.bookings.get(request_id)
        if b is None:
            return SupplierResult("not_found")
        b["status"] = "CANCELLED"
        return self._view(b)


async def run_order(fdb: FakeDB, supplier: FakeSupplier, oid, max_steps: int = 300, before_step=None) -> str:
    """Крутим saga.advance, пока заказ не придёт в итоговый статус. Задержки игнорируются."""
    for step in range(max_steps):
        if before_step:
            before_step(step)
        order = fdb.orders[oid]
        active = order["status"] in ("NEW", "IN_PROGRESS", "COMPENSATING") or (
            order["status"] == "CONFIRMED" and order["cancel_requested"])
        if not active:
            return order["status"]
        await saga.advance(dict(order), supplier)
    raise AssertionError(f"заказ не завершился за {max_steps} шагов: {fdb.orders[oid]['status']}")
