"""Streaming demo tests: change capture, processing guarantees, late data, alerts and the API."""
import json

from sqlalchemy import insert, select, text, update

from app import geo
from app.db import event_log, orders, orders_changelog
from app.sim import Plan, day_start


def rows(engine, sql):
    with engine.connect() as cx:
        return [dict(r._mapping) for r in cx.execute(text(sql))]


def state_fingerprint(engine):
    return {
        "deliveries": rows(engine, "SELECT order_id, status, status_time, risk_min FROM delivery_state ORDER BY order_id"),
        "vehicles": rows(engine, "SELECT vehicle_id, run_id, lat, lon, status, next_idx FROM vehicle_state ORDER BY vehicle_id"),
        "metrics": rows(engine, "SELECT * FROM stream_metrics ORDER BY window_start"),
        # Alerts are evaluated at the end of each batch, and a late-risk alert opens above 15 min
        # and closes only below 0 min (hysteresis, so it does not flap). Inside that band the
        # outcome depends on the path taken, so compare only orders outside the band.
        "open_alerts": rows(engine, """SELECT a.kind, a.entity FROM alerts a
            LEFT JOIN delivery_state d ON d.order_id = a.entity
            WHERE a.status = 'open' AND (a.kind <> 'late_risk' OR d.risk_min > 15 OR d.risk_min < 0)
            ORDER BY a.kind, a.entity"""),
    }


def test_plan_is_deterministic():
    a, b = Plan(3), Plan(3)
    assert a.runs == b.runs and [o["order_id"] for o in a.orders] == [o["order_id"] for o in b.orders]


def test_road_distance_estimate():
    # Gaborone to Francistown straight line is roughly 400 km; with the 1.25 road factor ~ 500 km.
    d = geo.km(geo.TOWNS["Gaborone"], geo.TOWNS["Francistown"])
    assert 450 < d < 550


def test_change_capture_records_order_updates(fresh):
    _, E = fresh
    with E.db.begin() as cx:
        oid = cx.execute(select(orders.c.order_id).limit(1)).scalar()
        before = cx.execute(select(orders_changelog)).all()
        cx.execute(update(orders).where(orders.c.order_id == oid).values(status="Cancelled", updated_at=1.0))
        after = cx.execute(select(orders_changelog)).all()
        cx.execute(update(orders).where(orders.c.order_id == oid).values(updated_at=2.0))   # no status change
        again = cx.execute(select(orders_changelog)).all()
    assert len(after) == len(before) + 1 and after[-1].op == "u" and after[-1].status == "Cancelled"
    assert len(again) == len(after)


def test_warm_start_fills_all_topics_and_processor_is_caught_up(fresh):
    client, E = fresh
    s = client.get("/api/live").json()
    topics = {t["topic"] for t in client.get("/api/metrics").json()["topics"]}
    assert topics == {"telematics.gps", "orders.cdc", "wms.dock"}
    assert s["lag"] == 0 and s["committed_offset"] == s["log_head"] > 0
    assert len(s["vehicles"]) == 12


def test_pause_resume_and_replay_give_identical_state(fresh):
    client, E = fresh
    client.post("/api/control/processor", json={"paused": True})
    E.advance(3600)
    assert client.get("/api/live").json()["lag"] > 0
    client.post("/api/control/processor", json={"paused": False})
    E.advance(1)                                   # one tick: the processor catches up
    assert client.get("/api/live").json()["lag"] == 0
    live = state_fingerprint(E.db)
    r = client.post("/api/control/replay").json()
    assert r["ok"]
    assert state_fingerprint(E.db) == live         # rebuilt from the log: nothing lost or doubled


def test_late_gps_ping_is_dropped_and_does_not_move_vehicle(fresh):
    client, E = fresh
    v = client.get("/api/live").json()["vehicles"][0]
    stream_t = client.get("/api/live").json()["stream_time"]
    before = rows(E.db, "SELECT COALESCE(SUM(late_dropped), 0) AS n FROM stream_metrics")[0]["n"]
    with E.db.begin() as cx:
        cx.execute(insert(event_log).values(topic="telematics.gps", key=v["vehicle_id"], event_time=stream_t - 3600,
                                            ingest_time=stream_t, appended_wall=0.0, payload=json.dumps(
                {"vehicle_id": v["vehicle_id"], "run_id": v["run_id"], "lat": -20.0, "lon": 24.0, "speed_kmh": 50})))
    from app import processor
    processor.process(E.db)
    after = rows(E.db, "SELECT COALESCE(SUM(late_dropped), 0) AS n FROM stream_metrics")[0]["n"]
    moved = client.get("/api/live").json()["vehicles"][0]
    assert after == before + 1
    assert (moved["lat"], moved["lon"]) != (-20.0, 24.0)


def test_injected_breakdown_raises_stationary_alert(fresh):
    client, E = fresh
    moving = [v for v in client.get("/api/live").json()["vehicles"] if v["status"] == "moving"]
    assert moving, "expected a moving vehicle after warm start"
    vid = moving[0]["vehicle_id"]
    r = client.post("/api/control/breakdown", json={"vehicle_id": vid, "minutes": 90}).json()
    assert r["ok"], r["message"]
    E.advance(40 * 60)
    open_alerts = client.get("/api/alerts?status=open").json()
    assert any(a["kind"] == "stationary" and a["entity"] == vid for a in open_alerts)
    E.advance(80 * 60)                             # back on the road: alert resolves
    open_alerts = client.get("/api/alerts?status=open").json()
    assert not any(a["kind"] == "stationary" and a["entity"] == vid for a in open_alerts)


def test_full_day_completes_and_late_risk_alerts_resolve(fresh):
    client, E = fresh
    E.advance(11.6 * 3600)                         # 09:30 -> 21:06: rolls into day 2
    day1 = client.get("/api/deliveries?day=2026-12-01").json()
    assert day1 and all(d["status"] in ("Delivered", "Failed") for d in day1)
    open_late = [a for a in client.get("/api/alerts?status=open").json()
                 if a["kind"] == "late_risk" and a["entity"].startswith("O1201")]
    assert open_late == []
    assert client.get("/api/live").json()["day"] == "2026-12-02"
    h = client.get("/api/history").json()
    d1 = [x for x in h["by_day"] if x["key"] == "2026-12-01"][0]
    assert d1["delivered"] + d1["failed"] == len(day1)
    assert d1["on_time"] == sum(1 for d in day1 if d["status"] == "Delivered" and d["status_time"] <= d["promised_end"])


def test_notify_customer(fresh):
    client, E = fresh
    open_orders = client.get("/api/deliveries?status=open").json()
    oid = open_orders[0]["order_id"]
    r = client.post(f"/api/deliveries/{oid}/notify").json()
    assert r["ok"] and oid in r["message"]
    assert client.get("/api/notifications").json()[0]["order_id"] == oid
    done = [d for d in client.get("/api/deliveries").json() if d["status"] == "Delivered"]
    if done:
        assert client.post(f"/api/deliveries/{done[0]['order_id']}/notify").status_code == 409
    assert client.post("/api/deliveries/NOPE/notify").status_code == 404


def test_controls_validate_input(client):
    assert client.post("/api/control/speed", json={"value": 0}).status_code == 422
    assert client.post("/api/control/breakdown", json={"vehicle_id": "V99"}).json()["ok"] is False
    assert client.get("/api/alerts?status=bogus").status_code == 422


def test_reference_and_health(client):
    ref = client.get("/api/reference").json()
    assert "Gaborone" in ref["towns"] and len(ref["runs"]) == 12
    assert client.get("/api/health").json()["ok"] is True
