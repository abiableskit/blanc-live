"""Blanc Live: real-time delivery tracking demo. API, server-sent events and the static front end."""
import asyncio
import json
import time
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field
from sqlalchemy import func, select, text, update

from . import geo
from .db import alerts, delivery_state, event_log, kv, make_engine, notifications, offsets, run_plan
from .engine import Engine
from .processor import CONSUMER
from .sim import SIM_EPOCH, label

FRONTEND = Path(__file__).resolve().parent.parent / "frontend"
engine = make_engine()
ENGINE = Engine(engine)


@asynccontextmanager
async def lifespan(_app):
    ENGINE.setup()
    if not getattr(_app.state, "no_background", False):
        ENGINE.start()
    yield
    ENGINE.stop()


app = FastAPI(title="Blanc Live - real-time delivery tracking demo", lifespan=lifespan)


def q(sql: str, **params) -> list[dict]:
    with engine.connect() as cx:
        return [dict(r._mapping) for r in cx.execute(text(sql), params)]


def kvget(key, default=None):
    with engine.connect() as cx:
        v = cx.execute(select(kv.c.value).where(kv.c.key == key)).scalar()
    return default if v is None else v


def snapshot() -> dict:
    sim_t = float(kvget("sim_time", 0))
    stream_t = float(kvget("stream_time", 0))
    with engine.connect() as cx:
        head = cx.execute(select(func.max(event_log.c.offset_id))).scalar() or 0
        off = cx.execute(select(offsets.c.offset_id).where(offsets.c.consumer == CONSUMER)).scalar() or 0
    day = SIM_EPOCH.date().fromordinal(SIM_EPOCH.date().toordinal() + int(sim_t // 86400)).isoformat()
    vehicles = q("""SELECT v.vehicle_id, v.run_id, v.lat, v.lon, v.speed_kmh, v.status, v.next_stop, v.eta_next,
                           v.last_event_time, v.stationary_since, p.depot, p.stops
                    FROM vehicle_state v LEFT JOIN run_plan p ON p.run_id = v.run_id ORDER BY v.vehicle_id""")
    for v in vehicles:
        v["stops"] = json.loads(v["stops"]) if v["stops"] else []
    open_alerts = q("""SELECT id, kind, entity, severity, message, raised_at, updated_at, notified_at FROM alerts
                       WHERE status = 'open' ORDER BY CASE severity WHEN 'high' THEN 0 ELSE 1 END, raised_at""")
    deliv = q("""SELECT status, COUNT(*) AS n,
                        SUM(CASE WHEN status = 'Delivered' AND status_time <= promised_end THEN 1 ELSE 0 END) AS on_time,
                        SUM(CASE WHEN status NOT IN ('Delivered', 'Failed') AND risk_min > 15 THEN 1 ELSE 0 END) AS at_risk
                 FROM delivery_state WHERE day = :d GROUP BY status""", d=day)
    totals = {"orders": sum(r["n"] for r in deliv), "delivered": 0, "failed": 0, "on_time": 0, "at_risk": 0, "open": 0}
    for r in deliv:
        totals["at_risk"] += r["at_risk"] or 0
        if r["status"] == "Delivered":
            totals["delivered"], totals["on_time"] = r["n"], r["on_time"] or 0
        elif r["status"] == "Failed":
            totals["failed"] = r["n"]
        else:
            totals["open"] += r["n"]
    lb = json.loads(kvget("last_batch", "{}"))
    return {
        "sim_time": sim_t, "sim_label": label(sim_t), "day": day, "stream_time": stream_t,
        "stream_label": label(stream_t) if stream_t else None,
        "speed": ENGINE.speed, "processor_paused": ENGINE.processor_paused,
        "log_head": head, "committed_offset": off, "lag": head - off,
        "last_batch": lb, "processed_total": int(kvget("processed_total", 0)),
        "vehicles": vehicles, "alerts": open_alerts, "totals": totals, "error": ENGINE.last_error,
    }


@app.get("/api/health")
def health():
    alive = ENGINE.thread is not None and ENGINE.thread.is_alive()
    return {"ok": ENGINE.last_error is None, "engine_running": alive, "error": ENGINE.last_error}


@app.get("/api/reference")
def reference():
    return {"towns": {k: {"lat": v[0], "lon": v[1], "border": k in geo.BORDERS} for k, v in geo.TOWNS.items()},
            "runs": [{**r, "stops": json.loads(r["stops"])} for r in q(
                "SELECT * FROM run_plan WHERE day = (SELECT MAX(day) FROM run_plan) ORDER BY run_id")]}


@app.get("/api/live")
def live():
    return snapshot()


@app.get("/api/stream")
async def stream():
    """Server-sent events: a fresh snapshot every second."""
    async def gen():
        for _ in range(600):                   # clients reconnect after ~10 minutes
            data = await asyncio.to_thread(snapshot)
            yield f"data: {json.dumps(data)}\n\n"
            await asyncio.sleep(1)
    return StreamingResponse(gen(), media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})


@app.get("/api/deliveries")
def deliveries(day: str | None = None, status: str | None = None, vehicle: str | None = None):
    day = day or snapshot()["day"]
    where, params = "day = :day", {"day": day}
    if status == "open":
        where += " AND status NOT IN ('Delivered', 'Failed')"
    elif status:
        where += " AND status = :status"; params["status"] = status
    if vehicle:
        where += " AND vehicle_id = :v"; params["v"] = vehicle
    rows = q(f"SELECT * FROM delivery_state WHERE {where} ORDER BY COALESCE(risk_min, -9999) DESC, order_id", **params)
    notified = {r["order_id"] for r in q("SELECT DISTINCT order_id FROM notifications")}
    for r in rows:
        r["notified"] = r["order_id"] in notified
    return rows


@app.get("/api/alerts")
def list_alerts(status: str = Query("all", pattern="^(all|open|resolved)$"), limit: int = Query(200, le=1000)):
    where = "" if status == "all" else f"WHERE status = '{status}'"
    return q(f"SELECT * FROM alerts {where} ORDER BY updated_at DESC LIMIT {int(limit)}")


@app.get("/api/notifications")
def list_notifications():
    return q("SELECT * FROM notifications ORDER BY id DESC LIMIT 200")


@app.post("/api/deliveries/{order_id}/notify")
def notify(order_id: str):
    d = q("SELECT * FROM delivery_state WHERE order_id = :o", o=order_id)
    if not d:
        raise HTTPException(404, "No such order")
    d = d[0]
    if d["status"] in ("Delivered", "Failed"):
        raise HTTPException(409, "Order already completed")
    eta = label(d["eta"])[-5:] if d["eta"] else "later today"
    msg = (f"Dear {d['customer']}, your delivery {order_id} to {d['town']} is running late. "
           f"New estimated arrival: {eta}. We apologise for the delay.")
    sent = float(kvget("sim_time", 0))
    with engine.begin() as cx:
        cx.execute(notifications.insert().values(order_id=order_id, customer=d["customer"], message=msg, sent_at=sent))
        cx.execute(update(alerts).where(alerts.c.kind == "late_risk", alerts.c.entity == order_id,
                                        alerts.c.status == "open").values(notified_at=sent))
    return {"ok": True, "message": msg}


@app.get("/api/metrics")
def stream_metrics(hours: float = 6):
    stream_t = float(kvget("stream_time", 0))
    rows = q("SELECT * FROM stream_metrics WHERE window_start >= :t ORDER BY window_start", t=stream_t - hours * 3600)
    for r in rows:
        r["label"] = label(r["window_start"])[-5:]
        r["avg_speed"] = r["speed_sum"] / r["speed_n"] if r["speed_n"] else None
    topics = q("SELECT topic, COUNT(*) AS n FROM event_log GROUP BY topic ORDER BY topic")
    return {"windows": rows, "topics": topics}


@app.get("/api/history")
def history():
    """Batch analysis over the same event log the live view uses: on-time delivery by day and route."""
    rows = q("SELECT payload FROM event_log WHERE topic = 'orders.cdc' ORDER BY offset_id")
    plans = {r["run_id"]: r for r in q("SELECT run_id, depot, stops FROM run_plan")}
    agg = {}
    for r in rows:
        p = json.loads(r["payload"])
        if p["status"] not in ("Delivered", "Failed"):
            continue
        plan = plans.get(p["run_id"])
        route = f"{plan['depot']} to {json.loads(plan['stops'])[-1]}" if plan else p["run_id"]
        for key in (("day", p["day"]), ("route", route)):
            a = agg.setdefault(key, {"group": key[0], "key": key[1], "delivered": 0, "on_time": 0, "failed": 0, "late_min": 0.0})
            if p["status"] == "Failed":
                a["failed"] += 1
                continue
            a["delivered"] += 1
            late = (p["changed_at"] - p["promised_end"]) / 60
            if late <= 0:
                a["on_time"] += 1
            else:
                a["late_min"] += late
    out = list(agg.values())
    for a in out:
        a["on_time_pct"] = a["on_time"] / a["delivered"] if a["delivered"] else None
        late_n = a["delivered"] - a["on_time"]
        a["avg_late_min"] = a["late_min"] / late_n if late_n else 0
    return {"by_day": sorted([a for a in out if a["group"] == "day"], key=lambda a: a["key"]),
            "by_route": sorted([a for a in out if a["group"] == "route"], key=lambda a: a["on_time_pct"] or 0),
            "events_scanned": len(rows)}


class SpeedIn(BaseModel):
    value: float = Field(ge=1, le=300)


class PauseIn(BaseModel):
    paused: bool


class BreakdownIn(BaseModel):
    vehicle_id: str
    minutes: int = Field(75, ge=15, le=240)


@app.post("/api/control/speed")
def set_speed(body: SpeedIn):
    return ENGINE.command("speed", value=body.value)


@app.post("/api/control/processor")
def pause(body: PauseIn):
    return ENGINE.command("pause_processor", paused=body.paused)


@app.post("/api/control/breakdown")
def breakdown(body: BreakdownIn):
    return ENGINE.command("breakdown", vehicle_id=body.vehicle_id.upper(), minutes=body.minutes)


@app.post("/api/control/replay")
def replay():
    return ENGINE.command("replay")


@app.post("/api/control/reset")
def reset():
    return ENGINE.command("reset")


@app.get("/")
def index():
    return FileResponse(FRONTEND / "index.html")


app.mount("/static", StaticFiles(directory=FRONTEND), name="static")
