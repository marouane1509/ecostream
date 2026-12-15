"""Read-only unit tests for the shipped R2 bridge and simulator."""

import json
import runpy
import sys
import time
import unittest
from contextlib import ExitStack
from datetime import datetime
from pathlib import Path
from types import ModuleType, SimpleNamespace
from unittest.mock import Mock, patch
from uuid import UUID


SOURCE = Path(__file__).resolve().parents[1] / "mqtt-bridge"


class KafkaError(Exception):
    pass


def client_modules(mqtt_client=None):
    paho = ModuleType("paho")
    mqtt = ModuleType("paho.mqtt")
    client = ModuleType("paho.mqtt.client")
    paho.mqtt = mqtt
    mqtt.client = client
    client.CallbackAPIVersion = SimpleNamespace(VERSION2=2)
    client.Client = Mock(return_value=mqtt_client)
    kafka = ModuleType("confluent_kafka")
    kafka.KafkaException = KafkaError
    kafka.Producer = Mock()
    return {
        "paho": paho,
        "paho.mqtt": mqtt,
        "paho.mqtt.client": client,
        "confluent_kafka": kafka,
    }


class BridgeDeliveryTests(unittest.TestCase):
    def setUp(self):
        with patch.dict(sys.modules, client_modules()):
            module = runpy.run_path(str(SOURCE / "bridge.py"))
        self.buffer = module["DeliveryBuffer"](2)
        self.producer = Mock()
        self.ack = Mock()
        self.ack.topic.return_value = "environment.raw"
        self.ack.partition.return_value = 0
        self.ack.offset.return_value = 42
        self.ack.key.return_value = b"station01"

    def test_delivery_timeout_retries_the_same_bytes_key_and_timestamp(self):
        payload = b'{"event_id":"test-event"}'
        self.assertTrue(self.buffer.append("station01", payload, "2026-12-15T16:20:00Z"))
        self.assertTrue(self.buffer.append("station02", b"second", "2026-12-15T16:20:01Z"))
        self.assertFalse(self.buffer.append("station03", b"third", "2026-12-15T16:20:02Z"))
        with patch.object(time, "monotonic", return_value=10):
            self.buffer.send_next(self.producer)
            first = self.producer.produce.call_args.kwargs
            self.buffer.send_next(self.producer)
            first["on_delivery"]("simulated delivery timeout", self.ack)
            self.buffer.send_next(self.producer)
            self.assertEqual(self.producer.produce.call_count, 1)
            self.assertEqual(self.buffer.pending(), 2)

        with patch.object(time, "monotonic", return_value=12):
            self.buffer.send_next(self.producer)
            retry = self.producer.produce.call_args.kwargs
            self.assertEqual(self.producer.produce.call_count, 2)
            for field in ("topic", "key", "value", "headers"):
                self.assertEqual(retry[field], first[field])
            retry["on_delivery"](None, self.ack)
            self.assertEqual(self.buffer.pending(), 1)
            self.buffer.send_next(self.producer)
            second = self.producer.produce.call_args.kwargs
            self.assertEqual(second["key"], b"station02")
            self.assertEqual(second["value"], b"second")
            second["on_delivery"](None, self.ack)
            self.assertEqual(self.buffer.pending(), 0)

    def test_producer_queue_full_does_not_remove_the_record(self):
        self.buffer.append("station01", b"test", "2026-12-15T16:20:00Z")
        self.producer.produce.side_effect = BufferError("simulated full producer")
        with patch.object(time, "monotonic", return_value=10):
            self.buffer.send_next(self.producer)
            self.assertEqual(self.buffer.pending(), 1)
            self.assertFalse(self.buffer.in_flight)
        self.producer.produce.side_effect = None
        with patch.object(time, "monotonic", return_value=12):
            self.buffer.send_next(self.producer)
            self.assertEqual(self.producer.produce.call_args.kwargs["value"], b"test")


class SimulatorTests(unittest.TestCase):
    def test_station02_only_uses_the_team_schema_and_mqtt_qos1(self):
        mqtt_client = Mock()
        environment = {
            "SIM_STATIONS": "station02",
            "MQTT_USER": "sim-test",
            "MQTT_PASSWORD": "fake-unit-test-password",
        }
        with ExitStack() as context:
            context.enter_context(patch.dict("os.environ", environment, clear=True))
            context.enter_context(patch.dict(sys.modules, client_modules(mqtt_client)))
            context.enter_context(patch.object(time, "sleep", side_effect=KeyboardInterrupt))
            context.enter_context(self.assertRaises(KeyboardInterrupt))
            runpy.run_path(str(SOURCE / "simulator.py"))
        mqtt_client.publish.assert_called_once()
        topic, payload = mqtt_client.publish.call_args.args
        self.assertEqual(topic, "env/stations/station02/measurements")
        self.assertEqual(mqtt_client.publish.call_args.kwargs["qos"], 1)
        row = json.loads(payload)
        self.assertEqual(set(row), {
            "event_id", "schema_version", "station_id", "timestamp_utc",
            "temperature_c", "humidity_pct", "pressure_hpa", "pm25_ugm3",
            "source", "quality_flag",
        })
        self.assertEqual(row["station_id"], "station02")
        self.assertEqual(row["source"], "synthetic")
        self.assertEqual(row["schema_version"], "1.1")
        self.assertEqual(UUID(row["event_id"]).version, 4)
        datetime.strptime(row["timestamp_utc"], "%Y-%m-%dT%H:%M:%SZ")
        mqtt_client.disconnect.assert_called_once()

    def test_duplicate_station_configuration_is_rejected_before_connection(self):
        modules = client_modules()
        with ExitStack() as context:
            context.enter_context(patch.dict("os.environ", {"SIM_STATIONS": "station01,station01"}, clear=True))
            context.enter_context(patch.dict(sys.modules, modules))
            context.enter_context(self.assertRaisesRegex(ValueError, "distinct IDs"))
            runpy.run_path(str(SOURCE / "simulator.py"))
        modules["paho.mqtt.client"].Client.assert_not_called()


if __name__ == "__main__":
    unittest.main()
