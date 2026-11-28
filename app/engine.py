"""The running system: simulator -> event log <- change-capture connector, and the processor.

One background thread drives everything in small ticks so the demo can run on a single free
web service. In production these are separate services: sources publish to Kafka or Event Hubs,
a CDC connector (for example Debezium) reads the order database log, and Spark Structured
Streaming does the processing. Controls from the API are queued and applied by this thread,
so they never race with a running batch.
"""
import json
import queue
import threading
import time

from sqlalchemy import delete, insert, inspect, select, text, update

from . import processor
from .db import (STATE_TABLES, alerts, event_log, install_change_capture, kv, meta, orders,
                 orders_changelog, run_plan)
from .sim import DAY_END_H, DAY_START_H, Simulator, day_start, day_str

TICK = 0.5
WARM_START_H = 9.5           # on a fresh start, fast-forward to 09:30 so the map is busy at once
KEEP_DAYS = 3


class Engine:
    def __init__(self, eng):
        self.db = eng
        self.cmds: queue.Queue = queue.Queue()
        self.speed = 60.0                 # simulated seconds per real second
        self.processor_paused = False
        self.sim: Simulator | None = None
        self.thread: threading.Thread | None = None
        self.stop_flag = threading.Event()
        self.last_error = None
        self.lock = threading.Lock()      # held while a tick runs

    # ------------------------------------------------------------------ lifecycle
    def setup(self, fresh: bool = False):
        if fresh:
            with self.db.begin() as cx:
                if self.db.dialect.name == "postgresql":
                    cx.execute(text("DROP TRIGGER IF EXISTS orders_cdc_trg ON orders"))
            meta.drop_all(self.db)
        meta.create_all(self.db)
        install_change_capture(self.db)
        with self.db.connect() as cx:
            t = cx.execute(select(kv.c.value).where(kv.c.key == "sim_time")).scalar()
        if t is None:
            t0 = day_start(0) + DAY_START_H * 3600
            self._start_day(0, t0)
            self._fast_forward(day_start(0) + WARM_START_H * 3600)
        else:
            t = float(t)
            self.sim = Simulator(int(t // 86400), t)

    def start(self):
        self.thread = threading.Thread(target=self._loop, name="engine", daemon=True)
        self.thread.start()

    def stop(self):
        self.stop_flag.set()
        if self.thread:
            self.thread.join(timeout=5)

    def _loop(self):
        last = time.time()
        while not self.stop_flag.is_set():
            now = time.time()
            dt, last = now - last, now
            try:
                with self.lock:
                    self._apply_commands()
                    self._tick(self.sim.t + dt * self.speed)
                self.last_error = None
            except Exception as e:  # keep the demo alive; surface the error in /api/health
                self.last_error = f"{type(e).__name__}: {e}"
            time.sleep(TICK)

    # ------------------------------------------------------------------ one step
    def _tick(self, t_new: float, process: bool = True):
        day = int(self.sim.t // 86400)
        if t_new >= day_start(day) + DAY_END_H * 3600:
            self._start_day(day + 1, day_start(day + 1) + DAY_START_H * 3600)
            return
        events, updates = self.sim.step(t_new)
        wall = time.time()
        with self.db.begin() as cx:
            if events:
                cx.execute(insert(event_log), [dict(e, appended_wall=wall) for e in events])
            for order_id, status, at in updates:       # the order system's own writes
                cx.execute(update(orders).where(orders.c.order_id == order_id).values(status=status, updated_at=at))
            self._connector(cx, t_new, wall)
            cx.execute(delete(kv).where(kv.c.key == "sim_time"))
            cx.execute(insert(kv).values(key="sim_time", value=str(t_new)))
        if process and not self.processor_paused:
            while processor.process(self.db) >= 3000:
                pass

    def _connector(self, cx, t_now, wall):
        """Change-data-capture connector: move captured order changes into the event log."""
        rows = cx.execute(select(orders_changelog, orders.c.run_id, orders.c.vehicle_id, orders.c.customer,
                                 orders.c.town, orders.c.stop_seq, orders.c.promised_start, orders.c.promised_end)
                          .join(orders, orders.c.order_id == orders_changelog.c.order_id)
                          .order_by(orders_changelog.c.change_id)).all()
        if not rows:
            return
        evs = []
        for r in rows:
            day = day_str(int(r.promised_end // 86400))
            payload = {"op": r.op, "order_id": r.order_id, "status": r.status, "changed_at": r.changed_at,
                       "run_id": r.run_id, "vehicle_id": r.vehicle_id, "customer": r.customer, "town": r.town,
                       "stop_seq": r.stop_seq, "promised_start": r.promised_start, "promised_end": r.promised_end,
                       "day": day}
            evs.append({"topic": "orders.cdc", "key": r.order_id, "event_time": r.changed_at,
                        "ingest_time": max(t_now, r.changed_at), "appended_wall": wall, "payload": json.dumps(payload)})
        cx.execute(insert(event_log), evs)
        cx.execute(delete(orders_changelog).where(orders_changelog.c.change_id <= rows[-1].change_id))

    def _start_day(self, day: int, t: float):
        self.sim = Simulator(day, t)
        plan = self.sim.plan
        with self.db.begin() as cx:
            exists = cx.execute(select(run_plan.c.run_id).where(run_plan.c.day == day_str(day)).limit(1)).first()
            if not exists:
                cx.execute(insert(run_plan), [{**r, "stops": json.dumps(r["stops"])} for r in plan.runs])
                cx.execute(insert(orders), [{k: o[k] for k in ("order_id", "run_id", "vehicle_id", "customer", "town",
                                                               "stop_seq", "promised_start", "promised_end")}
                                            | {"status": "Booked", "updated_at": t} for o in plan.orders])
            cutoff = day_start(day - KEEP_DAYS)
            cx.execute(delete(event_log).where(event_log.c.event_time < cutoff))
            cx.execute(delete(kv).where(kv.c.key == "sim_time"))
            cx.execute(insert(kv).values(key="sim_time", value=str(t)))

    def _fast_forward(self, until: float):
        while self.sim.t < until:
            self._tick(min(self.sim.t + 120, until))

    # ------------------------------------------------------------------ controls (queued)
    def command(self, name: str, **kw) -> dict:
        done = threading.Event()
        box = {}
        self.cmds.put((name, kw, done, box))
        if self.thread is None or not self.thread.is_alive():   # tests / no background thread
            with self.lock:
                self._apply_commands()
        done.wait(timeout=60)
        return box.get("result", {"ok": False, "message": "timed out"})

    def _apply_commands(self):
        while True:
            try:
                name, kw, done, box = self.cmds.get_nowait()
            except queue.Empty:
                return
            try:
                box["result"] = getattr(self, "_cmd_" + name)(**kw)
            except Exception as e:
                box["result"] = {"ok": False, "message": f"{type(e).__name__}: {e}"}
            done.set()

    def _cmd_speed(self, value: float):
        self.speed = float(value)
        return {"ok": True, "message": f"Simulated clock at {self.speed:g}x"}

    def _cmd_pause_processor(self, paused: bool):
        self.processor_paused = bool(paused)
        return {"ok": True, "message": "Processor paused: events keep arriving and lag will grow"
                if paused else "Processor resumed from its committed offset"}

    def _cmd_breakdown(self, vehicle_id: str, minutes: int = 75):
        if vehicle_id not in self.sim.plan.segments:
            return {"ok": False, "message": "Unknown vehicle"}
        msg = self.sim.plan.inject_breakdown(vehicle_id, self.sim.t, minutes)
        return {"ok": "broke down" in msg, "message": msg}

    def _cmd_replay(self):
        """Throw away all derived state and rebuild it by reprocessing the event log from offset 0."""
        with self.db.begin() as cx:
            for name in STATE_TABLES:
                if name != "notifications":
                    cx.execute(meta.tables[name].delete())
            cx.execute(delete(kv).where(kv.c.key.in_(["stream_time", "last_batch", "processed_total"])))
        t0 = time.time()
        n = 0
        while True:
            k = processor.process(self.db)
            n += k
            if k == 0:
                break
        return {"ok": True, "message": f"Rebuilt all live state from {n:,} logged events in {time.time() - t0:.1f} s"}

    def _cmd_reset(self):
        self.setup(fresh=True)
        self.processor_paused = False
        return {"ok": True, "message": "Demo reset"}

    def advance(self, seconds: float):
        """Move the simulated clock forward without waiting (used by tests)."""
        with self.lock:
            end = self.sim.t + seconds
            while self.sim.t < end:
                self._tick(min(self.sim.t + 120, end))
