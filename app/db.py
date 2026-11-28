"""Tables for the event log, the order system (with change capture) and the processor's state."""
import os

from sqlalchemy import (Column, Float, Integer, MetaData, String, Table, Text, create_engine, event,
                        text)


def _url() -> str:
    url = os.getenv("DATABASE_URL") or "sqlite:///./tracking.db"
    if url.startswith("postgres://"):
        url = "postgresql+psycopg://" + url[len("postgres://"):]
    elif url.startswith("postgresql://"):
        url = "postgresql+psycopg://" + url[len("postgresql://"):]
    return url


def make_engine(url: str | None = None):
    url = url or _url()
    if url.startswith("sqlite"):
        eng = create_engine(url, connect_args={"check_same_thread": False, "timeout": 30})

        @event.listens_for(eng, "connect")
        def _wal(dbapi_conn, _rec):
            cur = dbapi_conn.cursor()
            cur.execute("PRAGMA journal_mode=WAL")
            cur.execute("PRAGMA synchronous=NORMAL")
            cur.close()
        return eng
    return create_engine(url, pool_pre_ping=True, pool_size=5, max_overflow=5)


meta = MetaData()

# ---- event backbone: one append-only log, offsets are the primary key (a single partition)
event_log = Table(
    "event_log", meta,
    Column("offset_id", Integer, primary_key=True, autoincrement=True),
    Column("topic", String(32), nullable=False, index=True),
    Column("key", String(32), nullable=False),
    Column("event_time", Float, nullable=False),        # when it happened (simulated clock, seconds)
    Column("ingest_time", Float, nullable=False),       # when it reached the log (simulated clock)
    Column("appended_wall", Float, nullable=False),     # real wall-clock time, for latency metrics
    Column("payload", Text, nullable=False),
)

# ---- the source order system. Status changes are captured by triggers into orders_changelog.
orders = Table(
    "orders", meta,
    Column("order_id", String(16), primary_key=True),
    Column("run_id", String(16), nullable=False),
    Column("vehicle_id", String(8), nullable=False),
    Column("customer", String(64), nullable=False),
    Column("town", String(32), nullable=False),
    Column("stop_seq", Integer, nullable=False),
    Column("promised_start", Float, nullable=False),
    Column("promised_end", Float, nullable=False),
    Column("status", String(16), nullable=False),
    Column("updated_at", Float, nullable=False),
)
orders_changelog = Table(
    "orders_changelog", meta,
    Column("change_id", Integer, primary_key=True, autoincrement=True),
    Column("op", String(1), nullable=False),            # c = insert, u = update
    Column("order_id", String(16), nullable=False),
    Column("status", String(16), nullable=False),
    Column("changed_at", Float, nullable=False),
)

# ---- planned runs: reference data the stream is joined against
run_plan = Table(
    "run_plan", meta,
    Column("run_id", String(16), primary_key=True),
    Column("vehicle_id", String(8), nullable=False),
    Column("depot", String(32), nullable=False),
    Column("stops", Text, nullable=False),              # JSON list of town names, in order
    Column("planned_departure", Float, nullable=False),
    Column("day", String(10), nullable=False),
)

# ---- processor state, committed in the same transaction as its offset
offsets = Table("consumer_offsets", meta, Column("consumer", String(32), primary_key=True),
                Column("offset_id", Integer, nullable=False))
vehicle_state = Table(
    "vehicle_state", meta,
    Column("vehicle_id", String(8), primary_key=True),
    Column("run_id", String(16)),
    Column("lat", Float), Column("lon", Float), Column("speed_kmh", Float),
    Column("avg_speed_kmh", Float),
    Column("last_event_time", Float),
    Column("stationary_since", Float),
    Column("status", String(24)),                       # loading, moving, at_stop, at_border, stationary, finished
    Column("next_idx", Integer),                         # index into the run's stop list
    Column("stop_arrived", Float),                       # when it entered the current stop's geofence
    Column("next_stop", String(32)),
    Column("eta_next", Float),
)
delivery_state = Table(
    "delivery_state", meta,
    Column("order_id", String(16), primary_key=True),
    Column("run_id", String(16)), Column("vehicle_id", String(8)), Column("customer", String(64)),
    Column("town", String(32)), Column("stop_seq", Integer),
    Column("promised_start", Float), Column("promised_end", Float),
    Column("status", String(16)), Column("status_time", Float),
    Column("eta", Float), Column("risk_min", Float),
    Column("day", String(10)),
)
run_state = Table(
    "run_state", meta,
    Column("run_id", String(16), primary_key=True),
    Column("loading_started", Float), Column("departed", Float),
)
alerts = Table(
    "alerts", meta,
    Column("id", Integer, primary_key=True, autoincrement=True),
    Column("kind", String(24), nullable=False),         # late_risk, stationary, late_departure
    Column("entity", String(32), nullable=False),       # order or vehicle or run id
    Column("severity", String(8), nullable=False),
    Column("message", Text, nullable=False),
    Column("raised_at", Float, nullable=False),         # stream time
    Column("updated_at", Float, nullable=False),
    Column("status", String(12), nullable=False),       # open, resolved
    Column("notified_at", Float),
)
notifications = Table(
    "notifications", meta,
    Column("id", Integer, primary_key=True, autoincrement=True),
    Column("order_id", String(16), nullable=False),
    Column("customer", String(64), nullable=False),
    Column("message", Text, nullable=False),
    Column("sent_at", Float, nullable=False),
)
metrics = Table(
    "stream_metrics", meta,
    Column("window_start", Float, primary_key=True),    # 5-minute event-time windows
    Column("gps", Integer, default=0), Column("orders", Integer, default=0), Column("dock", Integer, default=0),
    Column("speed_sum", Float, default=0), Column("speed_n", Integer, default=0),
    Column("late_dropped", Integer, default=0),
)
kv = Table("kv", meta, Column("key", String(32), primary_key=True), Column("value", Text))

STATE_TABLES = ["vehicle_state", "delivery_state", "run_state", "alerts", "notifications",
                "stream_metrics", "consumer_offsets"]


def install_change_capture(engine) -> None:
    """Database triggers that record every order insert/update: the application writing orders
    needs no change. (A stand-in for log-based CDC such as Debezium.)"""
    with engine.begin() as cx:
        if engine.dialect.name == "sqlite":
            cx.execute(text("""CREATE TRIGGER IF NOT EXISTS orders_cdc_ins AFTER INSERT ON orders BEGIN
                INSERT INTO orders_changelog(op, order_id, status, changed_at)
                VALUES ('c', NEW.order_id, NEW.status, NEW.updated_at); END"""))
            cx.execute(text("""CREATE TRIGGER IF NOT EXISTS orders_cdc_upd AFTER UPDATE OF status ON orders
                WHEN NEW.status <> OLD.status BEGIN
                INSERT INTO orders_changelog(op, order_id, status, changed_at)
                VALUES ('u', NEW.order_id, NEW.status, NEW.updated_at); END"""))
        else:
            cx.execute(text("""CREATE OR REPLACE FUNCTION orders_cdc() RETURNS trigger AS $$
                BEGIN
                  IF TG_OP = 'INSERT' OR NEW.status IS DISTINCT FROM OLD.status THEN
                    INSERT INTO orders_changelog(op, order_id, status, changed_at)
                    VALUES (CASE WHEN TG_OP = 'INSERT' THEN 'c' ELSE 'u' END, NEW.order_id, NEW.status, NEW.updated_at);
                  END IF;
                  RETURN NEW;
                END $$ LANGUAGE plpgsql"""))
            cx.execute(text("DROP TRIGGER IF EXISTS orders_cdc_trg ON orders"))
            cx.execute(text("""CREATE TRIGGER orders_cdc_trg AFTER INSERT OR UPDATE ON orders
                FOR EACH ROW EXECUTE FUNCTION orders_cdc()"""))
