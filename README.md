# Blanc Live: real-time delivery tracking

A working demo of Project 2 in the Blanc Data logistics portfolio: operational events stream
into one event log, a processor turns them into a live view of the fleet, forecasts late
deliveries before the customer calls, and raises alerts. The same log is replayed for analysis.

**Everything is synthetic.** Vehicles, runs, orders, customers and events are simulated on a
speeded-up clock (60x by default). Town positions are approximate and road distances are
estimated as straight-line distance x 1.25. Nothing here is from a real client.

## What it shows
- **Three sources, one event log.** Vehicle GPS pings every 2 minutes (about 4% arrive 6 to 15
  minutes late, so data is out of order), warehouse dock events (loading started and
  completed), and order status changes.
- **Change data capture.** Order status changes are written to the order system's own table.
  Database triggers record each change, and a connector publishes them to the log. The code
  that writes orders knows nothing about the stream.
- **Stream processing.** Event-time 5-minute windows, a 10-minute allowed lateness (later
  pings are counted as dropped; late pings never move a vehicle backwards), geofenced stop
  arrival and departure, ETAs from recent speed plus planned dwell times, and a join against
  the day's planned runs (reference data).
- **Alerts.** Late-delivery risk (forecast more than 15 min past the promised window; closes
  when the forecast is back inside it), vehicle stationary away from a stop for 20 min
  (possible breakdown), border wait over 75 min, and late departure from the depot.
- **Acting on it.** "Notify customer" writes a simulated message to an outbox table.
- **Processing guarantees you can try.** Each batch updates state and commits its offset in one
  database transaction. Pause the processor and lag grows; resume and it catches up with nothing
  lost or counted twice. "Replay" deletes all live state and rebuilds it from the log; a test
  checks the rebuilt state matches.
- **History from the same log.** On-time delivery by day and route is computed by scanning the
  order events in the log.
- **Demo controls.** Clock speed, inject a breakdown on any vehicle, pause/resume, replay, reset.

## Stack
| Layer | Demo build | Production equivalent |
|---|---|---|
| Event backbone | append-only `event_log` table, offsets = primary key (one partition) | Apache Kafka or Azure Event Hubs |
| Change capture | database triggers + connector loop | log-based CDC (for example Debezium) |
| Processing | Python processor, state in SQL tables, offset committed with state | Spark Structured Streaming on Databricks with checkpoints |
| Storage | SQLite (default) or PostgreSQL via `DATABASE_URL` | Delta Lake |
| Serving | FastAPI, server-sent events (falls back to polling) | Lakeview or Power BI, plus Teams/email alerts |
| Front end | HTML/CSS/JS, SVG map, Chart.js 4.4.1 bundled locally | |
| Tests | pytest, 11 tests | |

The simulator, connector and processor run in one background thread of the web process so the
demo fits on a single free web service. That is a demo shortcut: in production they are
separate services.

```
app/
  geo.py        towns (approximate coordinates) and distance estimate
  sim.py        day plans, vehicle timelines, GPS/dock events, order status changes
  db.py         event log, order system + change-capture triggers, processor state tables
  processor.py  the stream processor
  engine.py     the background loop, connector and demo controls
  main.py       API, server-sent events
frontend/       index.html, app.js, vendor/chart-4.4.1.umd.js
tests/
```

## Run locally
```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt
uvicorn app.main:app            # first start fast-forwards the simulation to 09:30
# open http://localhost:8000   (API docs at /docs)
pytest -q
```
Run a single worker: the simulation lives inside the web process.

## Tested and not tested
- Tested: 11 tests pass on SQLite and on PostgreSQL 16. The live server ran against both
  databases with the background thread, server-sent events, breakdown injection and replay,
  with no errors. The UI was checked in Chromium at desktop and phone widths with no console errors.
- Not tested: the Docker image build (no Docker daemon was available) and a Render deploy.
  Server-sent events through Render's proxy are untested; the page falls back to polling only
  when the browser lacks EventSource, not when a proxy buffers the stream.

## Demo shortcuts to replace before real use
- One process does everything; there is no real message broker.
- Anyone with the link can change the clock, inject breakdowns or reset; there is no sign-in.
- Customer notifications are written to a table, not sent.
- ETAs use recent speed and fixed dwell times; a real build would use road-network routing and
  historical stop times.
- Alert history depends on batch size (alerts are evaluated per batch); the open alerts at any
  moment do not, apart from late-risk alerts inside the 0 to 15 minute band, which stay as they were.
