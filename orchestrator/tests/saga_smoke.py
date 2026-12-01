"""Смоук-тест саги: настоящий saga.py + настоящий имитатор поставщиков (HTTP), БД подменена памятью.

Запуск: поднять имитатор (docker compose up suppliers, или uvicorn main:app --port 8001 в папке suppliers),
затем из папки orchestrator: python tests/saga_smoke.py
SQL здесь не проверяется — для этого demo.ps1 на docker compose.
"""
import asyncio, os, sys, uuid, copy

os.environ.setdefault("SUPPLIER_URL", "http://127.0.0.1:8001")
# Ретраи рассчитаны так, чтобы дождаться AMBIGUOUS_SECONDS=3 (значение по умолчанию в имитаторе).
os.environ.update(SUPPLIER_TIMEOUT="1.5", STEP_DELAY="0",
                  BACKOFF_BASE="0.2", BACKOFF_MAX="1.0", MAX_ATTEMPTS="6", MAX_COMPENSATION_ATTEMPTS="3")
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
import httpx
from app import db, saga
from app.suppliers import SupplierClient

ORDERS, ITEMS, JOURNAL = {}, {}, {}   # JOURNAL: log_id -> dict(order_id, item_id, action, request_id, outcome)


def _items(oid):
    return sorted((i for i in ITEMS.values() if i["order_id"] == oid), key=lambda i: db.ITEM_ORDER.index(i["type"]))


async def fetchrow(sql, *a):
    oid = a[0]
    if sql is saga.NEXT_ITEM_SQL:
        c = [i for i in _items(oid) if i["status"] != "CONFIRMED"]
        return copy.deepcopy(c[0]) if c else None
    if sql is saga.NEXT_TO_CANCEL_SQL:
        c = [i for i in _items(oid) if i["status"] in ("CONFIRMED", "UNKNOWN", "BOOKING", "CANCELLING")]
        return copy.deepcopy(c[-1]) if c else None
    raise AssertionError(sql)


async def save_item(order_id, item_id, fields, logs=(), close_log=None, order_status=None):
    assert set(fields) <= db.ITEM_COLUMNS, fields
    ITEMS[item_id].update(copy.deepcopy(fields))
    if close_log:
        JOURNAL[close_log[0]]["outcome"] = close_log[1]
    last = None
    for action, rid, out in logs:
        assert action in ("book", "check", "cancel")
        last = len(JOURNAL) + 1
        JOURNAL[last] = dict(order_id=order_id, item_id=item_id, action=action, request_id=rid, outcome=out)
    if order_status:
        ORDERS[order_id]["status"] = order_status
    return last


async def save_order(order_id, status, cancel_pending=False):
    if cancel_pending:
        for i in _items(order_id):
            if i["status"] == "PENDING":
                i.update(status="CANCELLED", note="не бронировалась")
    ORDERS[order_id]["status"] = status


db.fetchrow, db.save_item, db.save_order = fetchrow, save_item, save_order


def new_order(alts=("H-102",)):
    oid = uuid.uuid4()
    ORDERS[oid] = {"id": oid, "status": "NEW", "cancel_requested": False}
    for t, d in [("flight", {"from": "OMS"}), ("hotel", {"hotelId": "H-101"}),
                 ("insurance", {"plan": "basic"}), ("transfer", {"to": "x"})]:
        iid = len(ITEMS) + 1
        ITEMS[iid] = dict(id=iid, order_id=oid, type=t, status="PENDING", request_id=f"{oid}:{t}", details=d,
                          alternatives=list(alts) if t == "hotel" else [], provider_ref=None, attempt_count=0,
                          check_count=0, compensation_attempts=0, last_error=None, note=None)
    return oid


async def run(oid, client, cancel_after=None):
    for i in range(200):
        o = ORDERS[oid]
        if cancel_after is not None and i == cancel_after:
            o["cancel_requested"] = True
        active = o["status"] in ("NEW", "IN_PROGRESS", "COMPENSATING") or (o["status"] == "CONFIRMED" and o["cancel_requested"])
        if not active:
            return o["status"]
        d = await saga.advance(dict(o), client)
        await asyncio.sleep(min(d, 0.6))
    return "STUCK"


async def main():
    client = SupplierClient()
    ctl = httpx.AsyncClient(base_url=os.environ["SUPPLIER_URL"])

    async def fault(s, m, c=1):
        await ctl.post("/_control/faults", json={"supplier": s, "mode": m, "count": c})

    async def counts(oid):
        r = (await ctl.get("/_control/reservations", params={"tripId": str(oid)})).json()
        return {k: [i["status"] for i in v["items"]] for k, v in r.items()}

    def items(oid):
        return [(i["type"], i["status"]) for i in _items(oid)]

    results = []

    async def case(name, expect, setup=None, alts=("H-102",), crash=None, cancel_after=None, check=None):
        await ctl.post("/_control/reset-faults")
        if setup:
            await setup()
        oid = new_order(alts)
        if crash:
            await crash(oid)
        st = await run(oid, client, cancel_after)
        await ctl.post("/_control/reset-faults")
        c = await counts(oid)
        open_logs = [j for j in JOURNAL.values() if j["order_id"] == oid and j["outcome"] is None]
        ok = st == expect and not open_logs and (check(c, oid) if check else True)
        results.append(ok)
        print(f"{'PASS' if ok else 'FAIL'} {name}: {st} | items={items(oid)} | supplier={c}")
        if not ok:
            print("   journal:", [(j["action"], j["outcome"]) for j in JOURNAL.values() if j["order_id"] == oid])

    one_each = lambda c, o: all(len(v) == 1 for v in c.values())
    await case("success", "CONFIRMED", check=one_each)
    await case("hotel reject -> alternative", "CONFIRMED", lambda: fault("HOTEL", "reject"),
               check=lambda c, o: c["hotel"] == ["REJECTED", "CONFIRMED"])
    await case("hotel reject, no alternative -> compensate", "CANCELLED", lambda: fault("HOTEL", "reject", -1), alts=(),
               check=lambda c, o: c["flight"] == ["CANCELLED"] and c["insurance"] == [])
    await case("insurance timeout -> status check, no dup", "CONFIRMED", lambda: fault("INSURANCE", "timeout"), check=one_each)
    await case("transfer ambiguous 202", "CONFIRMED", lambda: fault("TRANSFER", "ambiguous"), check=one_each)
    await case("flight 500 once -> resend same requestId", "CONFIRMED", lambda: fault("FLIGHT", "error500"), check=one_each)
    await case("cancel fails forever -> FAILED (manual)", "FAILED",
               lambda: fault("HOTEL", "reject", -1), alts=(),
               crash=lambda o: fault("FLIGHT", "cancel_error", -1))

    async def crash_before_send(oid):  # позиция BOOKING, процесс упал до HTTP-вызова
        i = next(i for i in _items(oid) if i["type"] == "flight")
        i.update(status="BOOKING", attempt_count=1)
        ORDERS[oid]["status"] = "IN_PROGRESS"
    await case("restart before send -> resend", "CONFIRMED", crash=crash_before_send, check=one_each)

    async def crash_after_send(oid):  # поставщик получил запрос, процесс упал до сохранения ответа
        i = next(i for i in _items(oid) if i["type"] == "flight")
        i.update(status="BOOKING", attempt_count=1)
        ORDERS[oid]["status"] = "IN_PROGRESS"
        await client.reserve("flight", i["request_id"], oid, i["details"])
    await case("restart after send -> no duplicate", "CONFIRMED", crash=crash_after_send, check=one_each)

    await case("client cancel mid-way", "CANCELLED", cancel_after=2,
               check=lambda c, o: all(st == "CANCELLED" for v in c.values() for st in v))

    await client.close()
    await ctl.aclose()
    print(f"\n{sum(results)}/{len(results)} passed")
    sys.exit(0 if all(results) else 1)


asyncio.run(main())
