import json
import logging
import os
import signal
import sys
import time
from collections import deque
from datetime import datetime, timezone

import paho.mqtt.client as mqtt
from confluent_kafka import KafkaException, Producer

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%SZ",
)
logger = logging.getLogger("mqtt-bridge")

MQTT_HOST = os.getenv("MQTT_HOST", "localhost")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
MQTT_USER = os.getenv("MQTT_USER", "")
MQTT_PASSWORD = os.getenv("MQTT_PASSWORD", "")
MQTT_TOPIC = os.getenv("MQTT_TOPIC", "env/stations/+/measurements")
MQTT_QOS = 1

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC_RAW", "environment.raw")
MAX_BUFFER_SIZE = int(os.getenv("BRIDGE_MAX_BUFFER", "10000"))

buffer: deque[tuple[str, bytes, str]] = deque(maxlen=MAX_BUFFER_SIZE)
running = True


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def extract_station_id(mqtt_topic: str, raw_payload: bytes) -> str:
    parts = mqtt_topic.split("/")
    if len(parts) >= 3 and parts[0] == "env" and parts[1] == "stations" and parts[2]:
        return parts[2]
    try:
        data = json.loads(raw_payload.decode("utf-8"))
        if isinstance(data, dict) and data.get("station_id"):
            return str(data["station_id"])
    except Exception:
        pass
    return "unknown"


def create_kafka_producer() -> Producer:
    conf = {
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "acks": "all",
        "retries": 5,
        "retry.backoff.ms": 500,
        "socket.timeout.ms": 5000,
        "message.timeout.ms": 10000,
    }
    return Producer(conf)


def delivery_callback(err, msg):
    if err is not None:
        logger.error("Échec livraison Kafka : %s", err)
    else:
        logger.info(
            "Kafka OK | topic=%s partition=%s offset=%s key=%s",
            msg.topic(),
            msg.partition(),
            msg.offset(),
            msg.key().decode("utf-8") if msg.key() else "None",
        )


def flush_buffer(producer: Producer) -> None:
    while buffer:
        station_id, payload, ingestion_ts = buffer[0]
        try:
            producer.produce(
                topic=KAFKA_TOPIC,
                key=station_id.encode("utf-8"),
                value=payload,
                headers=[("ingestion_ts_utc", ingestion_ts.encode("utf-8"))],
                on_delivery=delivery_callback,
            )
            producer.poll(0)
            buffer.popleft()
        except BufferError:
            producer.poll(0.5)
            break
        except KafkaException as exc:
            logger.warning("Kafka indisponible, mise en tampon (%d msg) : %s", len(buffer), exc)
            break


def main():
    global running

    def handle_signal(signum, _frame):
        global running
        logger.info("Signal %s reçu, arrêt en cours...", signum)
        running = False

    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)

    producer = create_kafka_producer()

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="ecostream-mqtt-bridge")
    if MQTT_USER:
        client.username_pw_set(MQTT_USER, MQTT_PASSWORD)

    client.reconnect_delay_set(min_delay=1, max_delay=30)

    def on_connect(mqtt_client, _userdata, _flags, reason_code, _properties):
        if reason_code == 0:
            logger.info("Connecté au broker MQTT %s:%s", MQTT_HOST, MQTT_PORT)
            mqtt_client.subscribe(MQTT_TOPIC, qos=MQTT_QOS)
            logger.info("Abonné au topic %s (QoS %d)", MQTT_TOPIC, MQTT_QOS)
        else:
            logger.error("Échec connexion MQTT : %s", reason_code)

    def on_disconnect(_mqtt_client, _userdata, _flags, reason_code, _properties):
        if running:
            logger.warning("Déconnecté du broker MQTT (%s), reconnexion automatique...", reason_code)

    def on_message(_mqtt_client, _userdata, msg):
        ingestion_ts = utc_now_iso()
        station_id = extract_station_id(msg.topic, msg.payload)
        logger.info("MQTT reçu | topic=%s station=%s taille=%d octets", msg.topic, station_id, len(msg.payload))
        buffer.append((station_id, msg.payload, ingestion_ts))
        flush_buffer(producer)

    client.on_connect = on_connect
    client.on_disconnect = on_disconnect
    client.on_message = on_message

    while running:
        try:
            client.connect(MQTT_HOST, MQTT_PORT, keepalive=60)
            break
        except Exception as exc:
            logger.warning("Broker MQTT injoignable (%s), nouvelle tentative dans 3s...", exc)
            time.sleep(3)

    client.loop_start()

    try:
        while running:
            if buffer:
                flush_buffer(producer)
            producer.poll(0.2)
            time.sleep(0.1)
    finally:
        logger.info("Vidage final du tampon (%d messages)...", len(buffer))
        flush_buffer(producer)
        producer.flush(timeout=5)
        client.loop_stop()
        client.disconnect()
        logger.info("Pont MQTT -> Kafka arrêté proprement.")


if __name__ == "__main__":
    sys.exit(main())
