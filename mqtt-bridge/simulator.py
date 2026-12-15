import json
import os
import random
import time
import uuid
from datetime import datetime, timezone
import paho.mqtt.client as mqtt

MQTT_HOST = os.getenv("MQTT_HOST", "127.0.0.1")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
MQTT_USER = os.getenv("MQTT_USER", "station01")
MQTT_PASSWORD = os.getenv("MQTT_PASSWORD", "")
INTERVAL_SEC = float(os.getenv("SIM_INTERVAL_SEC", "5"))

DEFAULT_STATIONS = ("station01", "station02", "station03")
STATIONS = [station.strip() for station in
            os.getenv("SIM_STATIONS", ",".join(DEFAULT_STATIONS)).split(",")]
if len(STATIONS) != len(set(STATIONS)) or any(station not in DEFAULT_STATIONS for station in STATIONS):
    raise ValueError("SIM_STATIONS must contain distinct IDs from station01, station02, station03")

state = {
    st: {
        "temperature_c": round(random.uniform(4.0, 12.0), 2),
        "humidity_pct": round(random.uniform(11.0, 14.0), 2),
        "pressure_hpa": round(random.uniform(2150.0, 2350.0), 1),
        "pm25_ugm3": round(random.uniform(12.0, 45.0), 1),
    }
    for st in STATIONS
}

client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="ecostream-sim-r2")
if MQTT_USER:
    client.username_pw_set(MQTT_USER, MQTT_PASSWORD)

client.connect(MQTT_HOST, MQTT_PORT, keepalive=60)
client.loop_start()

try:
    while True:
        now_utc = datetime.now(timezone.utc).strftime("%Y/%m/%dT")
        now_utc = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        for st in STATIONS:
            s = state[st]
            s["temperature_c"] = round(max(-1.0, min(15.0, s["temperature_c"] + random.uniform(-0.3, 0.3))), 2)
            s["humidity_pct"] = round(max(10.0, min(15.0, s["humidity_pct"] + random.uniform(-0.2, 0.2))), 2)
            s["pressure_hpa"] = round(max(2000.0, min(2500.0, s["pressure_hpa"] + random.uniform(-2.0, 2.0))), 1)
            s["pm25_ugm3"] = round(max(0.0, min(120.0, s["pm25_ugm3"] + random.uniform(-2.0, 2.0))), 1)

            roll = random.random()
            pm25_val = None if roll < 0.05 else s["pm25_ugm3"]
            quality_flag = "ok"

            if 0.05 <= roll < 0.10:
                pm25_val = round(random.uniform(520.0, 680.0), 1)
                quality_flag = "suspect"

            payload = {
                "event_id": str(uuid.uuid4()),
                "schema_version": "1.1",
                "station_id": st,
                "timestamp_utc": now_utc,
                "temperature_c": s["temperature_c"],
                "humidity_pct": s["humidity_pct"],
                "pressure_hpa": s["pressure_hpa"],
                "pm25_ugm3": pm25_val,
                "source": "synthetic",
                "quality_flag": quality_flag,
            }

            topic = f"env/stations/{st}/measurements"
            client.publish(topic, json.dumps(payload), qos=1)
        time.sleep(INTERVAL_SEC)
finally:
    client.loop_stop()
    client.disconnect()
