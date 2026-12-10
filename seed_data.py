"""
Seed script for the "Smart Garage" (Variant 8) project.

Populates:
- MongoDB (app_db): collections `sensors` and `rules`
- ScyllaDB (smart_monitoring): table `sensor_history` with 720 rows (last 12 hours)
- Redis: Hash `device:state` with current sensor values and telemetry

Run:
    python seed_data.py
"""

from __future__ import annotations

import math
import random
from datetime import datetime, timedelta, timezone

from cassandra.cluster import Cluster
from pymongo import MongoClient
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


def seed_mongo() -> None:
    client = MongoClient(MONGO_URI)
    db = client[MONGO_DB]

    sensors_col = db["sensors"]
    rules_col = db["rules"]

    # Idempotent seed: clear collections before inserting.
    sensors_col.delete_many({})
    rules_col.delete_many({})

    sensors = [
        {
            "code": "co_gas",
            "name": "CO Gas Sensor",
            "ieee_address": "0x00158d00045b2c91",
            "vendor": "Sensirion",
            "model": "SCD41-CO",
            "unit": "ppm",
            "specs": {
                "value_min": 0,
                "value_max": 1000,
                "accuracy": "±5 ppm",
                "interface": "Analog/MQ-7",
                "calibration_date": "2026-03-01",
                "mount_zone": "garage_ceiling",
            },
        },
        {
            "code": "door_status",
            "name": "Garage Door Contact",
            "ieee_address": "0x00158d00045b2c92",
            "vendor": "Aqara",
            "model": "MCCGQ11LM",
            "unit": "state",
            "specs": {
                "value_min": 0,
                "value_max": 1,
                "accuracy": "N/A",
                "interface": "Zigbee 3.0",
                "calibration_date": "2026-02-15",
                "mount_zone": "garage_door",
            },
        },
        {
            "code": "motion",
            "name": "Motion Sensor",
            "ieee_address": "0x00158d00045b2c93",
            "vendor": "Sonoff",
            "model": "SNZB-03",
            "unit": "state",
            "specs": {
                "value_min": 0,
                "value_max": 1,
                "accuracy": "N/A",
                "interface": "Zigbee 3.0",
                "calibration_date": "2026-01-20",
                "mount_zone": "garage_entrance",
            },
        },
    ]

    rule = {
        "object_name": OBJECT_NAME,
        "object_id": OBJECT_ID,
        "metric": "co_gas",
        "operator": ">",
        "threshold": 50,
        "active_state": "MAX_SPEED",
        "normal_state": "NORMAL",
    }

    sensors_col.insert_many(sensors)
    rules_col.insert_one(rule)

    client.close()
    print("[MongoDB] Seeded sensors (3) and rules (1).")


def seed_scylla() -> tuple[float, int, int, int, int, int]:
    """
    Creates keyspace/table and inserts 720 historical rows (last 12 hours, 1-minute step).

    Returns the latest generated values so Redis can be initialized consistently:
    (co_gas, door_status, motion, alert_triggered, linkquality, battery_mv)
    """
    cluster = Cluster(SCYLLA_HOSTS, port=SCYLLA_PORT)
    session = cluster.connect()

    # ScyllaDB 2026.x: use NetworkTopologyStrategy with tablets disabled
    # (SimpleStrategy fails with tablet replication error).
    session.execute(
        f"""
        CREATE KEYSPACE IF NOT EXISTS {KEYSPACE}
        WITH replication = {{'class': 'NetworkTopologyStrategy', 'datacenter1': 1}}
        AND tablets = {{'enabled': false}}
        """
    )
    session.set_keyspace(KEYSPACE)

    session.execute(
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

    # Clear old data for a clean demo run.
    session.execute("TRUNCATE sensor_history")

    insert_stmt = session.prepare(
        """
        INSERT INTO sensor_history (
            object_id, ts, val1, val2, val3, alert_triggered, device_mac, linkquality, battery_mv
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """
    )

    random.seed(42)
    now = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    start = now - timedelta(minutes=719)  # 720 points total including "now"

    latest = (0.0, 0, 0, 0, 180, 3000)

    for i in range(720):
        ts = start + timedelta(minutes=i)
        minutes_from_start = i

        # Realistic CO baseline (ppm) with mild drift and periodic peaks above threshold (50).
        base = 18 + 6 * math.sin(minutes_from_start / 45)
        noise = random.uniform(-2.5, 2.5)
        co_gas = max(5.0, base + noise)

        # Periodic peaks (simulate engine start / poor ventilation).
        if minutes_from_start % 180 in (0, 1, 2, 3, 4, 5):
            # Strong peak around these windows.
            peak_boost = 45 + (5 - abs(2 - (minutes_from_start % 180))) * 6
            co_gas += peak_boost
        if minutes_from_start % 360 in (30, 31, 32):
            co_gas += 35

        co_gas = round(min(co_gas, 180.0), 2)

        # Door/motion: mostly 0, occasionally 1 (correlated a bit with activity windows).
        door_status = 1 if (minutes_from_start % 120 < 3 or random.random() < 0.03) else 0
        motion = 1 if (door_status == 1 or random.random() < 0.08) else 0

        alert_triggered = 1 if co_gas > 50 else 0

        linkquality = int(max(110, min(255, 200 + random.randint(-35, 35) - (10 if alert_triggered else 0))))
        battery_mv = int(max(2850, min(3100, 3000 - (minutes_from_start // 60) * 2 + random.randint(-8, 8))))

        session.execute(
            insert_stmt,
            (
                OBJECT_ID,
                ts,
                float(co_gas),
                float(door_status),
                float(motion),
                alert_triggered,
                DEVICE_MAC,
                linkquality,
                battery_mv,
            ),
        )

        latest = (co_gas, door_status, motion, alert_triggered, linkquality, battery_mv)

    session.shutdown()
    cluster.shutdown()
    print("[ScyllaDB] Keyspace/table ready and 720 history rows inserted.")
    return latest


def seed_redis(latest: tuple[float, int, int, int, int, int]) -> None:
    co_gas, door_status, motion, alert_triggered, linkquality, battery_mv = latest
    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)

    # Current actuator status derived from the rule (co_gas > 50 => MAX_SPEED).
    actuator_status = "MAX_SPEED" if co_gas > 50 else "NORMAL"

    state = {
        "object_id": OBJECT_ID,
        "object_name": OBJECT_NAME,
        "co_gas": co_gas,
        "door_status": door_status,
        "motion": motion,
        "actuator_status": actuator_status,
        "alert_triggered": alert_triggered,
        "linkquality": linkquality,
        "battery_mv": battery_mv,
        "rssi_dbm": random.randint(-70, -45),
        "device_mac": DEVICE_MAC,
        "updated_at": datetime.now(timezone.utc).isoformat(),
    }

    r.delete("device:state")
    r.hset("device:state", mapping=state)

    # Ensure dashboard cache is clean after reseed.
    r.delete("cache:dashboard:analytics")

    r.close()
    print("[Redis] device:state hash initialized (including telemetry).")


def main() -> None:
    print("Seeding Smart Garage (Variant 8) data...")
    seed_mongo()
    latest = seed_scylla()
    seed_redis(latest)
    print("Done. You can now run: uvicorn main:app --reload")


if __name__ == "__main__":
    main()
