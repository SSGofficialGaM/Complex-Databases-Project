"""
FastAPI app for "Smart Garage" (Variant 8).

Integrates MongoDB (config/rules), Redis (live state + cache), and ScyllaDB (time-series history).

Run:
    uvicorn main:app --reload
"""

from __future__ import annotations

import json
import math
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from cassandra.cluster import Cluster, Session
from fastapi import Body, FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from pymongo import MongoClient
from pymongo.collection import Collection
import redis


# -----------------------------
# Configuration
# -----------------------------
MONGO_URI = "mongodb://localhost:27017"
MONGO_DB = "app_db"

REDIS_HOST = "localhost"
REDIS_PORT = 6379

SCYLLA_HOSTS = ["localhost"]
SCYLLA_PORT = 9042
KEYSPACE = "smart_monitoring"

OBJECT_ID = "smart_garage_01"
OBJECT_NAME = "Розумний гараж"
DEVICE_MAC = "A4:C1:38:5B:2C:91"

CACHE_KEY = "cache:dashboard:analytics"
CACHE_TTL_SECONDS = 60

BASE_DIR = Path(__file__).resolve().parent


app = FastAPI(title="Smart Garage Monitoring (Variant 8)")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


# -----------------------------
# Clients (initialized on startup)
# -----------------------------
mongo_client: MongoClient | None = None
sensors_col: Collection | None = None
rules_col: Collection | None = None

redis_client: redis.Redis | None = None

scylla_cluster: Cluster | None = None
scylla_session: Session | None = None
insert_history_stmt = None


def get_redis() -> redis.Redis:
    if redis_client is None:
        raise HTTPException(status_code=503, detail="Redis is not initialized")
    return redis_client


def get_sensors_col() -> Collection:
    if sensors_col is None:
        raise HTTPException(status_code=503, detail="MongoDB is not initialized")
    return sensors_col


def get_rules_col() -> Collection:
    if rules_col is None:
        raise HTTPException(status_code=503, detail="MongoDB is not initialized")
    return rules_col


def get_scylla() -> Session:
    if scylla_session is None:
        raise HTTPException(status_code=503, detail="ScyllaDB is not initialized")
    return scylla_session


def serialize_doc(doc: dict[str, Any]) -> dict[str, Any]:
    """Convert MongoDB document to JSON-serializable dict."""
    out = dict(doc)
    if "_id" in out:
        out["_id"] = str(out["_id"])
    return out


def get_current_rule() -> dict[str, Any]:
    rule = get_rules_col().find_one({"object_id": OBJECT_ID})
    if not rule:
        # Fallback default matching variant 8
        rule = {
            "object_name": OBJECT_NAME,
            "object_id": OBJECT_ID,
            "metric": "co_gas",
            "operator": ">",
            "threshold": 50,
            "active_state": "MAX_SPEED",
            "normal_state": "NORMAL",
        }
        get_rules_col().insert_one(rule)
        rule = get_rules_col().find_one({"object_id": OBJECT_ID})
    return rule  # type: ignore[return-value]


def evaluate_rule(metric_value: float, rule: dict[str, Any]) -> bool:
    op = str(rule.get("operator", ">"))
    threshold = float(rule.get("threshold", 50))
    if op == ">":
        return metric_value > threshold
    if op == ">=":
        return metric_value >= threshold
    if op == "<":
        return metric_value < threshold
    if op == "<=":
        return metric_value <= threshold
    if op == "==":
        return metric_value == threshold
    if op == "!=":
        return metric_value != threshold
    # Default to variant behavior
    return metric_value > threshold


def compute_actuator_status(state: dict[str, Any], rule: dict[str, Any]) -> str:
    metric = str(rule.get("metric", "co_gas"))
    raw_value = state.get(metric, 0)
    try:
        metric_value = float(raw_value)
    except (TypeError, ValueError):
        metric_value = 0.0
    triggered = evaluate_rule(metric_value, rule)
    return str(rule.get("active_state", "MAX_SPEED") if triggered else rule.get("normal_state", "NORMAL"))


def parse_numeric(value: Any, default: float = 0.0) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


@app.on_event("startup")
def on_startup() -> None:
    global mongo_client, sensors_col, rules_col, redis_client, scylla_cluster, scylla_session, insert_history_stmt

    mongo_client = MongoClient(MONGO_URI)
    db = mongo_client[MONGO_DB]
    sensors_col = db["sensors"]
    rules_col = db["rules"]

    redis_client = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)

    scylla_cluster = Cluster(SCYLLA_HOSTS, port=SCYLLA_PORT)
    scylla_session = scylla_cluster.connect()
    # Ensure keyspace/table exist (safe if seed_data.py was already run).
    scylla_session.execute(
        f"""
        CREATE KEYSPACE IF NOT EXISTS {KEYSPACE}
        WITH replication = {{'class': 'NetworkTopologyStrategy', 'datacenter1': 1}}
        AND tablets = {{'enabled': false}}
        """
    )
    scylla_session.set_keyspace(KEYSPACE)
    scylla_session.execute(
        """
        CREATE TABLE IF NOT EXISTS sensor_history (
            object_id text,
            ts timestamp,
            val1 double,
            val2 double,
            val3 double,
            alert_triggered int,
            device_mac text,
            linkquality int,
            battery_mv int,
            PRIMARY KEY (object_id, ts)
        ) WITH CLUSTERING ORDER BY (ts DESC)
        """
    )
    insert_history_stmt = scylla_session.prepare(
        """
        INSERT INTO sensor_history (
            object_id, ts, val1, val2, val3, alert_triggered, device_mac, linkquality, battery_mv
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """
    )


@app.on_event("shutdown")
def on_shutdown() -> None:
    global mongo_client, redis_client, scylla_cluster, scylla_session
    if mongo_client is not None:
        mongo_client.close()
    if redis_client is not None:
        redis_client.close()
    if scylla_session is not None:
        scylla_session.shutdown()
    if scylla_cluster is not None:
        scylla_cluster.shutdown()


# -----------------------------
# Routes
# -----------------------------
@app.get("/")
def root() -> FileResponse:
    index_path = BASE_DIR / "index.html"
    if not index_path.exists():
        raise HTTPException(status_code=404, detail="index.html not found. Place index.html next to main.py.")
    return FileResponse(index_path)


# -------- MongoDB --------
@app.get("/api/mongo/config")
def get_mongo_config() -> dict[str, Any]:
    sensors = [serialize_doc(doc) for doc in get_sensors_col().find({}).sort("code", 1)]
    rule = get_current_rule()
    return {
        "object_name": OBJECT_NAME,
        "object_id": OBJECT_ID,
        "sensors": sensors,
        "rule": serialize_doc(rule),
    }


@app.post("/api/mongo/sensors")
def add_sensor(payload: dict[str, Any] = Body(...)) -> dict[str, Any]:
    code = str(payload.get("code", "")).strip()
    name = str(payload.get("name", "")).strip()
    unit = str(payload.get("unit", "")).strip()
    specs = payload.get("specs")

    if not code or not name or not unit:
        raise HTTPException(status_code=400, detail="Fields 'code', 'name', and 'unit' are required.")
    if specs is None or not isinstance(specs, dict):
        raise HTTPException(status_code=400, detail="Field 'specs' must be an object.")

    col = get_sensors_col()
    if col.find_one({"code": code}):
        raise HTTPException(status_code=409, detail=f"Sensor with code '{code}' already exists.")

    doc = {
        "code": code,
        "name": name,
        "unit": unit,
        "specs": specs,
    }
    # Preserve optional metadata if provided (keeps schema flexible).
    for optional in ("ieee_address", "vendor", "model"):
        if optional in payload and payload[optional] not in (None, ""):
            doc[optional] = payload[optional]

    result = col.insert_one(doc)

    # Initialize an initial value for the new sensor in Redis Hash device:state.
    r = get_redis()
    # Use a neutral default; user can later simulate ticks / frontend can set values.
    if not r.hexists("device:state", code):
        r.hset("device:state", mapping={code: 0, "updated_at": datetime.now(timezone.utc).isoformat()})

    return {"ok": True, "inserted_id": str(result.inserted_id), "sensor": serialize_doc(doc)}


@app.delete("/api/mongo/sensors/{code}")
def delete_sensor(code: str) -> dict[str, Any]:
    col = get_sensors_col()
    result = col.delete_one({"code": code})
    if result.deleted_count == 0:
        raise HTTPException(status_code=404, detail=f"Sensor '{code}' not found.")

    # Remove the field from Redis live state as well (keeps UI consistent).
    r = get_redis()
    r.hdel("device:state", code)
    r.hset("device:state", "updated_at", datetime.now(timezone.utc).isoformat())

    return {"ok": True, "deleted": code}


@app.put("/api/mongo/rules")
def update_rule_threshold(payload: dict[str, Any] = Body(...)) -> dict[str, Any]:
    if "threshold" not in payload:
        raise HTTPException(status_code=400, detail="Field 'threshold' is required.")

    try:
        threshold = float(payload["threshold"])
    except (TypeError, ValueError):
        raise HTTPException(status_code=400, detail="'threshold' must be a number.")

    col = get_rules_col()
    rule = get_current_rule()
    col.update_one({"_id": rule["_id"]}, {"$set": {"threshold": threshold}})
    rule = get_current_rule()

    # Immediately check current sensor value in Redis and auto-switch actuator_status.
    r = get_redis()
    state = r.hgetall("device:state")
    actuator_status = compute_actuator_status(state, rule)
    metric = str(rule.get("metric", "co_gas"))
    metric_value = parse_numeric(state.get(metric, 0), 0.0)
    alert_triggered = 1 if evaluate_rule(metric_value, rule) else 0

    r.hset(
        "device:state",
        mapping={
            "actuator_status": actuator_status,
            "alert_triggered": alert_triggered,
            "updated_at": datetime.now(timezone.utc).isoformat(),
        },
    )

    # Rule affects analytics/automation view; invalidate cached dashboard.
    r.delete(CACHE_KEY)

    return {
        "ok": True,
        "rule": serialize_doc(rule),
        "actuator_status": actuator_status,
        "alert_triggered": alert_triggered,
        "checked_metric": metric,
        "checked_value": metric_value,
    }


# -------- Redis Live State --------
@app.get("/api/redis/state")
def get_redis_state() -> dict[str, Any]:
    r = get_redis()
    state = r.hgetall("device:state")
    return {"ok": True, "state": state}


@app.post("/api/redis/simulate-tick")
def simulate_tick() -> dict[str, Any]:
    """
    Generates a new measurement, checks it against the current MongoDB rule,
    updates Redis Hash `device:state`, and inserts a row into ScyllaDB.
    """
    r = get_redis()
    rule = get_current_rule()
    state = r.hgetall("device:state")

    # Previous values (fallbacks for first run).
    prev_co = parse_numeric(state.get("co_gas"), 20.0)
    prev_door = int(parse_numeric(state.get("door_status"), 0))
    prev_motion = int(parse_numeric(state.get("motion"), 0))
    prev_battery = int(parse_numeric(state.get("battery_mv"), 3000))
    prev_link = int(parse_numeric(state.get("linkquality"), 200))

    # Generate realistic next values.
    # CO drifts smoothly; occasional spikes create alert events.
    drift = random.uniform(-4.0, 4.0)
    spike = random.uniform(18, 45) if random.random() < 0.18 else 0.0
    co_gas = max(5.0, min(180.0, prev_co + drift + spike))
    # Pull back toward baseline sometimes to avoid staying high forever.
    if co_gas > 70 and random.random() < 0.5:
        co_gas = max(15.0, co_gas - random.uniform(15, 35))
    co_gas = round(co_gas, 2)

    # Door/motion as 0/1 with some persistence.
    if random.random() < 0.15:
        door_status = 1 - prev_door
    else:
        door_status = prev_door
    # occasional random door event
    if random.random() < 0.05:
        door_status = 1
    motion = 1 if (door_status == 1 or random.random() < 0.20) else 0

    alert_triggered = 1 if evaluate_rule(co_gas, rule) else 0
    actuator_status = str(rule.get("active_state", "MAX_SPEED") if alert_triggered else rule.get("normal_state", "NORMAL"))

    linkquality = int(max(110, min(255, prev_link + random.randint(-12, 12) - (8 if alert_triggered else 0))))
    battery_mv = int(max(2850, min(3100, prev_battery + random.randint(-2, 1))))
    rssi_dbm = random.randint(-75, -42)

    ts = datetime.now(timezone.utc)
    updated_state = {
        "object_id": OBJECT_ID,
        "object_name": OBJECT_NAME,
        "co_gas": co_gas,
        "door_status": door_status,
        "motion": motion,
        "actuator_status": actuator_status,
        "alert_triggered": alert_triggered,
        "linkquality": linkquality,
        "battery_mv": battery_mv,
        "rssi_dbm": rssi_dbm,
        "device_mac": DEVICE_MAC,
        "updated_at": ts.isoformat(),
    }

    # Update Redis live state.
    r.hset("device:state", mapping=updated_state)

    # Insert into ScyllaDB history.
    session = get_scylla()
    if insert_history_stmt is None:
        raise HTTPException(status_code=503, detail="Scylla insert statement not ready")
    session.execute(
        insert_history_stmt,
        (
            OBJECT_ID,
            ts,
            float(co_gas),
            float(door_status),
            float(motion),
            int(alert_triggered),
            DEVICE_MAC,
            int(linkquality),
            int(battery_mv),
        ),
    )

    return {
        "ok": True,
        "message": "Tick simulated: Redis updated and row inserted into ScyllaDB.",
        "state": updated_state,
        "rule": {
            "metric": rule.get("metric"),
            "operator": rule.get("operator"),
            "threshold": rule.get("threshold"),
            "active_state": rule.get("active_state"),
            "normal_state": rule.get("normal_state"),
        },
    }


# -------- ScyllaDB Analytics + Cache-Aside --------
def _floor_to_hour(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).replace(minute=0, second=0, microsecond=0)


def _compute_hourly_analytics(rows: list[dict[str, Any]], hours: int = 12) -> list[dict[str, Any]]:
    now = datetime.now(timezone.utc)
    current_hour = _floor_to_hour(now)
    start_hour = current_hour - timedelta(hours=hours - 1)

    buckets: dict[datetime, dict[str, Any]] = {}
    for i in range(hours):
        h = start_hour + timedelta(hours=i)
        buckets[h] = {
            "hour_start": h.isoformat(),
            "label": h.strftime("%H:00"),
            "min_val": None,
            "avg_val": None,
            "max_val": None,
            "alerts_count": 0,
            "samples": 0,
        }

    # Aggregate rows into buckets.
    for row in rows:
        ts = row.get("ts")
        if ts is None:
            continue
        if isinstance(ts, datetime):
            dt = ts
        else:
            # Fallback: try parse
            try:
                dt = datetime.fromisoformat(str(ts))
            except Exception:
                continue
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        bucket_key = _floor_to_hour(dt)
        if bucket_key not in buckets:
            continue

        val = parse_numeric(row.get("val1"), 0.0)
        alert = int(parse_numeric(row.get("alert_triggered"), 0))
        b = buckets[bucket_key]
        if b["min_val"] is None or val < b["min_val"]:
            b["min_val"] = val
        if b["max_val"] is None or val > b["max_val"]:
            b["max_val"] = val
        # running average
        prev_avg = b["avg_val"] if b["avg_val"] is not None else 0.0
        prev_count = b["samples"]
        b["avg_val"] = ((prev_avg * prev_count) + val) / (prev_count + 1)
        b["samples"] = prev_count + 1
        b["alerts_count"] += alert

    result = []
    for h in sorted(buckets.keys()):
        b = buckets[h]
        result.append(
            {
                "hour_start": b["hour_start"],
                "label": b["label"],
                "min_val": round(b["min_val"], 2) if b["min_val"] is not None else None,
                "avg_val": round(b["avg_val"], 2) if b["avg_val"] is not None else None,
                "max_val": round(b["max_val"], 2) if b["max_val"] is not None else None,
                "alerts_count": int(b["alerts_count"]),
                "samples": b["samples"],
            }
        )
    return result


@app.get("/api/analytics")
def get_analytics() -> dict[str, Any]:
    r = get_redis()

    cached = r.get(CACHE_KEY)
    if cached:
        ttl = r.ttl(CACHE_KEY)
        payload = json.loads(cached)
        return {
            "ok": True,
            "source": "REDIS_CACHE_HIT",
            "ttl": ttl,
            "cache_key": CACHE_KEY,
            "points": payload.get("points", []),
            "meta": payload.get("meta", {}),
        }

    # Cache MISS -> read from ScyllaDB for last 12 hours.
    session = get_scylla()
    now = datetime.now(timezone.utc)
    start = now - timedelta(hours=12)

    query = """
        SELECT object_id, ts, val1, val2, val3, alert_triggered, device_mac, linkquality, battery_mv
        FROM sensor_history
        WHERE object_id = %s AND ts >= %s AND ts <= %s
    """
    rows = list(session.execute(query, (OBJECT_ID, start, now)))

    # Convert Row objects to dicts.
    row_dicts: list[dict[str, Any]] = []
    for row in rows:
        row_dicts.append(
            {
                "object_id": row.object_id,
                "ts": row.ts,
                "val1": row.val1,
                "val2": row.val2,
                "val3": row.val3,
                "alert_triggered": row.alert_triggered,
                "device_mac": row.device_mac,
                "linkquality": row.linkquality,
                "battery_mv": row.battery_mv,
            }
        )

    points = _compute_hourly_analytics(row_dicts, hours=12)
    meta = {
        "object_id": OBJECT_ID,
        "object_name": OBJECT_NAME,
        "metric": "co_gas (val1)",
        "window_hours": 12,
        "from": start.isoformat(),
        "to": now.isoformat(),
        "rows_scanned": len(row_dicts),
        "points_count": len(points),
    }
    payload = {"points": points, "meta": meta}

    r.setex(CACHE_KEY, CACHE_TTL_SECONDS, json.dumps(payload, ensure_ascii=False))

    return {
        "ok": True,
        "source": "SCYLLADB_AGGREGATED_MISS",
        "ttl": CACHE_TTL_SECONDS,
        "cache_key": CACHE_KEY,
        "points": points,
        "meta": meta,
    }


@app.post("/api/cache/clear")
def clear_cache() -> dict[str, Any]:
    r = get_redis()
    deleted = r.delete(CACHE_KEY)
    return {
        "ok": True,
        "cache_key": CACHE_KEY,
        "deleted": bool(deleted),
        "message": "Dashboard analytics cache cleared." if deleted else "Cache key was already absent.",
    }


@app.get("/api/health")
def health() -> dict[str, Any]:
    """Simple health check for all three DB connections."""
    status: dict[str, Any] = {"mongo": False, "redis": False, "scylla": False}
    errors: dict[str, str] = {}

    try:
        get_sensors_col().database.client.admin.command("ping")
        status["mongo"] = True
    except Exception as e:
        errors["mongo"] = str(e)

    try:
        get_redis().ping()
        status["redis"] = True
    except Exception as e:
        errors["redis"] = str(e)

    try:
        get_scylla().execute("SELECT now() FROM system.local")
        status["scylla"] = True
    except Exception as e:
        errors["scylla"] = str(e)

    return {"ok": all(status.values()), "status": status, "errors": errors}
