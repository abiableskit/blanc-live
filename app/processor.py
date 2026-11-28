"""Stream processor: consumes the event log from its committed offset and maintains live state.

Each batch is processed in one database transaction that also commits the new offset, so a
crash or restart resumes exactly where it stopped and state is never applied twice.

Event-time handling: the stream clock is the latest event time seen. GPS pings older than
the stream clock minus ALLOWED_LATENESS are counted as late and left out of the 5-minute
metrics. Pings that are late but within that bound still count, but never move a vehicle
backwards on the map.
"""
import json
import time

from sqlalchemy import delete, func, insert, select, update

from . import geo
from .db import (alerts, delivery_state, event_log, kv, metrics, offsets, run_plan, run_state,
                 vehicle_state)

CONSUMER = "ops-processor"
ALLOWED_LATENESS = 10 * 60
WINDOW = 5 * 60
GEOFENCE_KM = 2.0
STATIONARY_ALERT = 20 * 60
BORDER_ALERT = 75 * 60
LATE_RISK_MIN = 15
LATE_DEPARTURE = 20 * 60
DWELL = 20 * 60
BORDER_DWELL = 45 * 60
DONE = ("Delivered", "Failed")


def _kv_get(cx, key, default=None):
    v = cx.execute(select(kv.c.value).where(kv.c.key == key)).scalar()
    return default if v is None else v


def _kv_set(cx, key, value):
    cx.execute(delete(kv).where(kv.c.key == key))
    cx.execute(insert(kv).values(key=key, value=str(value)))


def _upsert(cx, table, keycol, rows: dict):
    if not rows:
        return
    cx.execute(delete(table).where(table.c[keycol].in_(list(rows))))
    cx.execute(insert(table), list(rows.values()))


def process(engine, max_events: int = 3000) -> int:
    """Process one batch. Returns the number of events consumed."""
    with engine.begin() as cx:
        off = cx.execute(select(offsets.c.offset_id).where(offsets.c.consumer == CONSUMER)).scalar() or 0
        evs = cx.execute(select(event_log).where(event_log.c.offset_id > off)
                         .order_by(event_log.c.offset_id).limit(max_events)).all()
        if not evs:
            return 0
        stream_t = float(_kv_get(cx, "stream_time", 0))
        plans = {r.run_id: dict(r._mapping) for r in cx.execute(select(run_plan))}
        veh = {r.vehicle_id: dict(r._mapping) for r in cx.execute(select(vehicle_state))}
        runs = {r.run_id: dict(r._mapping) for r in cx.execute(select(run_state))}
        open_alerts = {(r.kind, r.entity): dict(r._mapping)
                       for r in cx.execute(select(alerts).where(alerts.c.status == "open"))}
        dirty_v, dirty_d, dirty_r, dirty_m, new_alerts, upd_alerts = set(), {}, set(), {}, [], {}
        win = {}

        def window(t):
            ws = float(int(t // WINDOW) * WINDOW)
            if ws not in win:
                row = cx.execute(select(metrics).where(metrics.c.window_start == ws)).first()
                win[ws] = dict(row._mapping) if row else {"window_start": ws, "gps": 0, "orders": 0, "dock": 0,
                                                          "speed_sum": 0.0, "speed_n": 0, "late_dropped": 0}
            dirty_m[ws] = win[ws]
            return win[ws]

        def raise_alert(kind, entity, severity, message, t):
            k = (kind, entity)
            if k in open_alerts:
                a = open_alerts[k]
                if a["message"] != message or a["severity"] != severity:
                    a.update(message=message, severity=severity, updated_at=t)
                    upd_alerts[a["id"]] = a
                return
            a = {"kind": kind, "entity": entity, "severity": severity, "message": message, "raised_at": t,
                 "updated_at": t, "status": "open", "notified_at": None}
            open_alerts[k] = a
            new_alerts.append(a)

        def resolve(kind, entity, t):
            a = open_alerts.pop((kind, entity), None)
            if a is None:
                return
            if "id" in a:
                a.update(status="resolved", updated_at=t)
                upd_alerts[a["id"]] = a
            else:
                a.update(status="resolved", updated_at=t)

        deliveries_touched = set()
        latencies = []
        now_wall = time.time()
        for e in evs:
            p = json.loads(e.payload)
            latencies.append(now_wall - e.appended_wall)
            if e.topic == "telematics.gps":
                watermark = stream_t - ALLOWED_LATENESS
                if e.event_time < watermark:
                    window(stream_t)["late_dropped"] += 1
                    continue
                stream_t = max(stream_t, e.event_time)
                m = window(e.event_time)
                m["gps"] += 1
                if p["speed_kmh"] > 5:
                    m["speed_sum"] += p["speed_kmh"]; m["speed_n"] += 1
                v = veh.get(p["vehicle_id"]) or {"vehicle_id": p["vehicle_id"], "avg_speed_kmh": None,
                                                 "last_event_time": None, "stationary_since": None,
                                                 "next_idx": 0, "stop_arrived": None, "status": "loading"}
                if v.get("run_id") != p["run_id"]:          # a new day's run: start over
                    v.update(run_id=p["run_id"], next_idx=0, stop_arrived=None, stationary_since=None,
                             avg_speed_kmh=None, last_event_time=None, status="loading")
                if v["last_event_time"] is not None and e.event_time <= v["last_event_time"]:
                    veh[v["vehicle_id"]] = v
                    continue                                # late but in bounds: metrics only
                v.update(lat=p["lat"], lon=p["lon"], speed_kmh=p["speed_kmh"], last_event_time=e.event_time)
                if p["speed_kmh"] > 5:
                    v["avg_speed_kmh"] = p["speed_kmh"] if v["avg_speed_kmh"] is None else 0.7 * v["avg_speed_kmh"] + 0.3 * p["speed_kmh"]
                    v["stationary_since"] = None
                elif v["stationary_since"] is None:
                    v["stationary_since"] = e.event_time
                _advance_stops(v, plans.get(p["run_id"]), runs.get(p["run_id"]), e.event_time)
                veh[v["vehicle_id"]] = v
                dirty_v.add(v["vehicle_id"])
            elif e.topic == "orders.cdc":
                stream_t = max(stream_t, e.event_time)
                window(e.event_time)["orders"] += 1
                d = cx.execute(select(delivery_state).where(delivery_state.c.order_id == p["order_id"])).first()
                d = dict(d._mapping) if d else {}
                d.update(order_id=p["order_id"], run_id=p["run_id"], vehicle_id=p["vehicle_id"],
                         customer=p["customer"], town=p["town"], stop_seq=p["stop_seq"],
                         promised_start=p["promised_start"], promised_end=p["promised_end"],
                         status=p["status"], status_time=p["changed_at"], day=p["day"])
                d.setdefault("eta", None); d.setdefault("risk_min", None)
                if p["status"] in DONE:
                    d["eta"], d["risk_min"] = p["changed_at"], (p["changed_at"] - p["promised_end"]) / 60
                    resolve("late_risk", p["order_id"], e.event_time)
                dirty_d[p["order_id"]] = d
                deliveries_touched.add(p["order_id"])
            elif e.topic == "wms.dock":
                stream_t = max(stream_t, e.event_time)
                window(e.event_time)["dock"] += 1
                r = runs.get(p["run_id"]) or {"run_id": p["run_id"], "loading_started": None, "departed": None}
                if p["event"] == "loading_started":
                    r["loading_started"] = e.event_time
                else:
                    r["departed"] = e.event_time
                    resolve("late_departure", p["run_id"], e.event_time)
                runs[p["run_id"]] = r
                dirty_r.add(p["run_id"])

        # ---- derived state at the new stream time: ETAs, risks and alerts
        open_d = {r.order_id: dict(r._mapping) for r in cx.execute(
            select(delivery_state).where(delivery_state.c.status.notin_(DONE)))}
        for k, v in dirty_d.items():               # this batch's changes win over what was stored
            if v["status"] in DONE:
                open_d.pop(k, None)
            else:
                open_d[k] = v
        by_run = {}
        for d in open_d.values():
            by_run.setdefault(d["run_id"], []).append(d)
        for run_id, plan in plans.items():
            v = next((x for x in veh.values() if x.get("run_id") == run_id), None)
            r = runs.get(run_id, {})
            if not r.get("departed") and stream_t > plan["planned_departure"] + LATE_DEPARTURE and by_run.get(run_id):
                late = (stream_t - plan["planned_departure"]) / 60
                raise_alert("late_departure", run_id, "medium", f"{run_id} ({plan['vehicle_id']}) has not left {plan['depot']}: {late:.0f} min past planned departure", stream_t)
            if v is not None and not by_run.get(run_id) and r.get("departed") and v.get("status") == "at_stop" \
                    and (v.get("next_idx") or 0) >= len(json.loads(plan["stops"])) - 1:
                v.update(status="finished", next_stop=None, eta_next=None)   # last drop done: run complete
                dirty_v.add(v["vehicle_id"])
            if v is None or not by_run.get(run_id):
                continue
            etas = _etas(v, plan, r, stream_t)
            v["next_stop"] = etas.get("_next_stop")
            v["eta_next"] = etas.get("_next_eta")
            dirty_v.add(v["vehicle_id"])
            for d in by_run[run_id]:
                eta = etas.get(d["town"])
                if eta is None:
                    continue
                d["eta"], d["risk_min"] = eta, (eta - d["promised_end"]) / 60
                dirty_d[d["order_id"]] = d
                if d["risk_min"] > LATE_RISK_MIN:
                    sev = "high" if d["risk_min"] > 60 else "medium"
                    raise_alert("late_risk", d["order_id"], sev,
                                f"{d['order_id']} for {d['customer']} in {d['town']} ({v['vehicle_id']}) is forecast {d['risk_min']:.0f} min late", stream_t)
                elif d["risk_min"] < 0:
                    resolve("late_risk", d["order_id"], stream_t)
        for v in veh.values():
            ss = v.get("stationary_since")
            if v.get("status") == "at_border" and v.get("stop_arrived") and stream_t - v["stop_arrived"] > BORDER_ALERT:
                raise_alert("border_delay", v["vehicle_id"], "medium",
                            f"{v['vehicle_id']} has waited {(stream_t - v['stop_arrived']) / 60:.0f} min at the border post", stream_t)
            elif v.get("status") != "at_border":
                resolve("border_delay", v["vehicle_id"], stream_t)
            if ss and v.get("status") == "moving" and stream_t - ss > STATIONARY_ALERT:
                raise_alert("stationary", v["vehicle_id"], "high",
                            f"{v['vehicle_id']} has been stationary off-route-stop for {(stream_t - ss) / 60:.0f} min (possible breakdown)", stream_t)
            elif not ss or v.get("status") != "moving":
                resolve("stationary", v["vehicle_id"], stream_t)

        # ---- write state and offset in the same transaction
        _upsert(cx, vehicle_state, "vehicle_id", {k: _vrow(veh[k]) for k in dirty_v})
        _upsert(cx, delivery_state, "order_id", dirty_d)
        _upsert(cx, run_state, "run_id", {k: runs[k] for k in dirty_r})
        _upsert(cx, metrics, "window_start", dirty_m)
        if new_alerts:
            cx.execute(insert(alerts), [a for a in new_alerts])
        for aid, a in upd_alerts.items():
            cx.execute(update(alerts).where(alerts.c.id == aid).values(
                status=a["status"], message=a["message"], severity=a["severity"], updated_at=a["updated_at"]))
        last = evs[-1].offset_id
        cx.execute(delete(offsets).where(offsets.c.consumer == CONSUMER))
        cx.execute(insert(offsets).values(consumer=CONSUMER, offset_id=last))
        _kv_set(cx, "stream_time", stream_t)
        latencies.sort()
        _kv_set(cx, "last_batch", json.dumps({
            "events": len(evs), "offset": last, "at_wall": now_wall,
            "latency_p50_ms": round(latencies[len(latencies) // 2] * 1000),
            "latency_p95_ms": round(latencies[int(len(latencies) * 0.95) - 1 if len(latencies) > 1 else 0] * 1000)}))
        total = int(_kv_get(cx, "processed_total", 0)) + len(evs)
        _kv_set(cx, "processed_total", total)
        return len(evs)


VCOLS = [c.name for c in vehicle_state.columns]


def _vrow(v):
    return {c: v.get(c) for c in VCOLS}


def _advance_stops(v, plan, run, t):
    """Geofence logic: arriving within GEOFENCE_KM of the next stop, then leaving it, moves the run on."""
    if plan is None:
        return
    stops = json.loads(plan["stops"])
    pos = (v["lat"], v["lon"])
    depot = geo.TOWNS[plan["depot"]]
    idx = v.get("next_idx") or 0
    if v.get("status") == "finished":
        return
    if idx >= len(stops):
        v["status"] = "finished"
        return
    target = stops[idx]
    dist = geo.km(pos, geo.TOWNS[target]) / geo.ROAD_FACTOR
    if v.get("stop_arrived") is not None:
        if dist > GEOFENCE_KM * 1.5:                 # left the stop
            v["next_idx"], v["stop_arrived"] = idx + 1, None
            v["status"] = "finished" if idx + 1 >= len(stops) else "moving"
        return
    if dist <= GEOFENCE_KM:
        v["stop_arrived"] = t
        v["status"] = "at_border" if target in geo.BORDERS else "at_stop"
        v["stationary_since"] = None
        if idx == len(stops) - 1:
            v["status"] = "at_stop"
        return
    near_depot = geo.km(pos, depot) / geo.ROAD_FACTOR <= GEOFENCE_KM
    v["status"] = "loading" if (near_depot and idx == 0 and not (run or {}).get("departed")) else "moving"
    if v["status"] == "loading":
        v["stationary_since"] = None


def _etas(v, plan, run, now):
    """Arrival estimate per remaining stop: distance / recent speed plus planned dwell times."""
    stops = json.loads(plan["stops"])
    idx = v.get("next_idx") or 0
    speed = min(max(v.get("avg_speed_kmh") or 75.0, 50.0), 90.0)
    t, pos, out = now, (v["lat"], v["lon"]), {}
    if v.get("status") == "loading" and not (run or {}).get("departed"):
        t = max(t, plan["planned_departure"])
    for j in range(idx, len(stops)):
        town = stops[j]
        dwell = BORDER_DWELL if town in geo.BORDERS else DWELL
        if j == idx and v.get("stop_arrived") is not None:
            arrive = v["stop_arrived"]
            t = max(now, arrive + dwell)
        else:
            t += geo.km(pos, geo.TOWNS[town]) / speed * 3600
            arrive = t
            t += dwell
        out[town] = arrive + (0 if town in geo.BORDERS else 10 * 60)
        if "_next_stop" not in out:
            out["_next_stop"], out["_next_eta"] = town, arrive
        pos = geo.TOWNS[town]
    return out
