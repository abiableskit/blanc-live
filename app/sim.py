"""Simulated operations: vehicles on delivery runs, a warehouse dock and an order system.

The simulator plays the part of the real sources. It produces:
  telematics.gps   a position ping per vehicle every 2 minutes, some delayed in transit
                   (about 4% arrive 6 to 15 minutes late, so the stream sees out-of-order data)
  wms.dock         loading started / completed per run at the depot
  orders           rows in the order system's own table; status changes are captured by
                   database triggers, not emitted by the simulator (see connector.py)

Everything is synthetic and determined by the day number and SEED. Each day includes one
vehicle breakdown and variable border waiting time; more breakdowns can be injected live.
"""
import heapq
import json
import random
from datetime import datetime, timedelta

from . import geo

SEED = 20261201
SIM_EPOCH = datetime(2026, 12, 1)            # simulated clock: seconds since this local midnight
DAY_START_H, DAY_END_H = 5.5, 21.0
PING_EVERY = 120
PLAN_SPEED = 75.0                            # km/h used to promise delivery windows
PLAN_DWELL = 20 * 60
PLAN_BORDER = 45 * 60

CUSTOMERS = ["Kalahari Fresh Foods", "Okavango Building Supplies", "Chobe Beverages", "Serowe Agro Co-op",
             "Limpopo Pharma Distributors", "Tati Hardware", "Morning Star Bakeries", "Delta Clinics Group"]

RUN_TEMPLATES = [
    ("Gaborone", ["Lobatse"]),
    ("Gaborone", ["Kanye", "Lobatse"]),
    ("Gaborone", ["Molepolole"]),
    ("Gaborone", ["Mahalapye", "Palapye"]),
    ("Gaborone", ["Palapye", "Serowe"]),
    ("Gaborone", ["Border post", "Johannesburg"]),
    ("Gaborone", ["Mahalapye", "Francistown"]),
    ("Francistown", ["Selebi-Phikwe"]),
    ("Francistown", ["Nata", "Kasane"]),
    ("Francistown", ["Nata", "Maun"]),
    ("Francistown", ["Palapye"]),
    ("Francistown", ["Selebi-Phikwe", "Palapye"]),
]


def day_start(day: int) -> float:
    return day * 86400.0


def label(t: float) -> str:
    return (SIM_EPOCH + timedelta(seconds=t)).strftime("%Y-%m-%d %H:%M")


def day_str(day: int) -> str:
    return (SIM_EPOCH + timedelta(days=day)).date().isoformat()


class Plan:
    """One day's runs, orders and each vehicle's timeline of segments."""

    def __init__(self, day: int):
        self.day = day
        rng = random.Random(f"{SEED}-{day}")
        base = day_start(day)
        self.runs, self.orders, self.segments = [], [], {}
        breakdown_run = rng.randrange(len(RUN_TEMPLATES))
        n_order = 0
        for i, (depot, stops) in enumerate(RUN_TEMPLATES):
            vid = f"V{i + 1:02d}"
            run_id = f"R{(SIM_EPOCH + timedelta(days=day)):%m%d}-{i + 1:02d}"
            dep_planned = base + 3600 * (6 + rng.random() * 3)
            load_delay = rng.choice([0, 0, 0, 0, 0, 10, 25, 40]) * 60
            # Planned arrivals (what customers are promised) use plan speed and dwell times.
            t, pos, planned_arrival = dep_planned, geo.TOWNS[depot], {}
            for town in stops:
                t += geo.km(pos, geo.TOWNS[town]) / PLAN_SPEED * 3600
                planned_arrival[town] = t
                t += PLAN_BORDER if town in geo.BORDERS else PLAN_DWELL
                pos = geo.TOWNS[town]
            for seq, town in enumerate(stops):
                if town in geo.BORDERS:
                    continue
                for _ in range(rng.randint(1, 3)):
                    n_order += 1
                    slack = rng.choice([0, 20, 35, 50, 70, 90]) * 60
                    end = planned_arrival[town] + slack
                    self.orders.append({
                        "order_id": f"O{(SIM_EPOCH + timedelta(days=day)):%m%d}{n_order:03d}",
                        "run_id": run_id, "vehicle_id": vid, "customer": rng.choice(CUSTOMERS),
                        "town": town, "stop_seq": seq, "promised_start": end - 2 * 3600, "promised_end": end,
                        "failed": rng.random() < 0.03,
                    })
            self.runs.append({"run_id": run_id, "vehicle_id": vid, "depot": depot, "stops": stops,
                              "planned_departure": dep_planned, "day": day_str(day)})
            # Actual timeline.
            segs = [{"kind": "load", "t0": dep_planned - 45 * 60, "t1": dep_planned + load_delay,
                     "p0": geo.TOWNS[depot], "p1": geo.TOWNS[depot], "town": depot, "speed": 0}]
            t, pos = dep_planned + load_delay, geo.TOWNS[depot]
            for town in stops:
                dest = geo.TOWNS[town]
                speed = rng.uniform(66, 86)
                dur = geo.km(pos, dest) / speed * 3600
                if i == breakdown_run and town == stops[-1]:
                    f = rng.uniform(0.3, 0.7)
                    mid = geo.lerp(pos, dest, f)
                    stop_len = rng.randint(60, 100) * 60
                    segs.append({"kind": "drive", "t0": t, "t1": t + dur * f, "p0": pos, "p1": mid, "town": town, "speed": speed})
                    segs.append({"kind": "breakdown", "t0": t + dur * f, "t1": t + dur * f + stop_len, "p0": mid, "p1": mid, "town": town, "speed": 0})
                    segs.append({"kind": "drive", "t0": t + dur * f + stop_len, "t1": t + dur + stop_len, "p0": mid, "p1": dest, "town": town, "speed": speed})
                    t += dur + stop_len
                else:
                    segs.append({"kind": "drive", "t0": t, "t1": t + dur, "p0": pos, "p1": dest, "town": town, "speed": speed})
                    t += dur
                dwell = (rng.randint(30, 150) if town in geo.BORDERS else rng.randint(12, 30)) * 60
                segs.append({"kind": "border" if town in geo.BORDERS else "stop", "t0": t, "t1": t + dwell,
                             "p0": dest, "p1": dest, "town": town, "speed": 0})
                t += dwell
                pos = dest
            self.segments[vid] = segs
        self.run_of = {r["vehicle_id"]: r for r in self.runs}

    def position(self, vid: str, t: float):
        segs = self.segments[vid]
        if t < segs[0]["t0"]:
            return None
        for s in segs:
            if s["t0"] <= t <= s["t1"]:
                f = 0 if s["t1"] == s["t0"] else (t - s["t0"]) / (s["t1"] - s["t0"])
                return geo.lerp(s["p0"], s["p1"], f), s
        return segs[-1]["p1"], None          # finished: parked at the last stop

    def inject_breakdown(self, vid: str, t: float, minutes: int = 75) -> str:
        segs = self.segments[vid]
        d = minutes * 60
        for i, s in enumerate(segs):
            if s["t0"] <= t < s["t1"]:
                if s["kind"] == "drive":
                    f = (t - s["t0"]) / (s["t1"] - s["t0"])
                    mid = geo.lerp(s["p0"], s["p1"], f)
                    a = dict(s, t1=t, p1=mid)
                    b = {"kind": "breakdown", "t0": t, "t1": t + d, "p0": mid, "p1": mid, "town": s["town"], "speed": 0}
                    c = dict(s, t0=t + d, t1=s["t1"] + d, p0=mid)
                    later = [dict(x, t0=x["t0"] + d, t1=x["t1"] + d) for x in segs[i + 1:]]
                    self.segments[vid] = segs[:i] + [a, b, c] + later
                    return f"{vid} broke down on the way to {s['town']}: stopped for {minutes} minutes"
                return f"{vid} is not driving right now ({s['kind']}), so no breakdown was injected"
        return f"{vid} is not on the road right now"


class Simulator:
    def __init__(self, day: int, t: float):
        self.plan = Plan(day)
        self.t = t
        self.pending: list = []              # (release_time, seq, event) for delayed pings
        self.seq = 0

    def step(self, t_new: float) -> tuple[list[dict], list[tuple]]:
        """Advance the clock. Returns (events for the log, order status updates)."""
        t_old, out, updates = self.t, [], []
        rng = random.Random(f"{SEED}-step-{int(t_new)}")
        for vid, segs in self.plan.segments.items():
            run = self.plan.run_of[vid]
            for s in segs:
                for edge, at in (("start", s["t0"]), ("end", s["t1"])):
                    if not (t_old < at <= t_new):
                        continue
                    if s["kind"] == "load":
                        ev = "loading_started" if edge == "start" else "loading_completed"
                        out.append(self._ev("wms.dock", run["run_id"], at, at + rng.uniform(0, 20),
                                            {"run_id": run["run_id"], "vehicle_id": vid, "depot": run["depot"], "event": ev}))
                        if edge == "end":
                            updates += [(o["order_id"], "Dispatched", at) for o in self._orders(run, None)]
                    elif s["kind"] == "stop":
                        for o in self._orders(run, s["town"]):
                            if edge == "start":
                                updates.append((o["order_id"], "Arrived", at))
                            else:
                                updates.append((o["order_id"], "Failed" if o["failed"] else "Delivered", at))
            # GPS pings
            first, last = segs[0]["t0"], segs[-1]["t1"] + 300
            offset = int(vid[1:]) * 9
            k0 = int((max(t_old, first) - first - offset) // PING_EVERY) + 1
            k = max(k0, 0)
            while True:
                at = first + offset + k * PING_EVERY
                if at > t_new or at > last:
                    break
                if at > t_old:
                    pos, seg = self.plan.position(vid, at)
                    speed = (seg["speed"] * rng.uniform(0.9, 1.1)) if seg and seg["kind"] == "drive" else rng.uniform(0, 1.5)
                    delay = rng.uniform(5, 90) if rng.random() > 0.04 else rng.uniform(360, 900)
                    payload = {"vehicle_id": vid, "run_id": run["run_id"], "lat": round(pos[0], 5),
                               "lon": round(pos[1], 5), "speed_kmh": round(speed, 1)}
                    self.seq += 1
                    heapq.heappush(self.pending, (at + delay, self.seq, ("telematics.gps", vid, at, payload)))
                k += 1
        while self.pending and self.pending[0][0] <= t_new:
            release, _, (topic, key, at, payload) = heapq.heappop(self.pending)
            out.append(self._ev(topic, key, at, release, payload))
        self.t = t_new
        out.sort(key=lambda e: e["ingest_time"])
        updates.sort(key=lambda u: u[2])
        return out, updates

    def _orders(self, run, town):
        return [o for o in self.plan.orders if o["run_id"] == run["run_id"] and (town is None or o["town"] == town)]

    @staticmethod
    def _ev(topic, key, event_time, ingest_time, payload):
        return {"topic": topic, "key": key, "event_time": event_time, "ingest_time": ingest_time,
                "payload": json.dumps(payload)}
