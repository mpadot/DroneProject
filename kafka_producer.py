"""Part A — publish CoDrone EDU telemetry to the Kafka topic drone_telemetry.

Each message is JSON with the six fields Spark expects:

    timestamp  epoch seconds
    height     centimeters
    pitch      degrees
    roll       degrees
    yaw        degrees
    battery    percent remaining

codrone-edu does not provide get_gyro_pitch, get_gyro_roll, get_gyro_yaw,
or get_battery_percentage. Those names in the starter code map to:

    pitch   = get_angle_y()    # anglePitch, degrees
    roll    = get_angle_x()    # angleRoll, degrees
    yaw     = get_angle_z()    # angleYaw, degrees
    height  = get_height("cm")
    battery = get_battery()    # 0-100

Start the broker, then run this file on its own or fly with drone.py
(the flight loop publishes while the drone is airborne):

    docker compose up -d
    python kafka_producer.py --simulate --dry-run --seconds 2
    python kafka_producer.py --simulate
    python kafka_producer.py
"""

from __future__ import annotations

import argparse
import json
import math
import os
import socket
import time
from typing import Any

TOPIC = "drone_telemetry"
DEFAULT_BOOTSTRAP = "localhost:9092"
DEFAULT_HZ = 2.0
DEFAULT_SECONDS = 60.0

FIELDS = ("timestamp", "height", "pitch", "roll", "yaw", "battery")


def _as_float(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    if math.isnan(number) or math.isinf(number):
        return None
    return number


def _safe_get(drone: Any, method_name: str, *args: Any) -> Any:
    try:
        method = getattr(drone, method_name)
        return method(*args) if args else method()
    except Exception:
        return None


def reading_from_drone(drone: Any) -> dict[str, float | None]:
    """Read height, orientation, and battery with as few radio requests as possible."""
    motion = _safe_get(drone, "get_motion_data")
    roll = pitch = yaw = None
    if isinstance(motion, (list, tuple)) and len(motion) >= 10:
        roll, pitch, yaw = motion[7], motion[8], motion[9]
    else:
        roll = _safe_get(drone, "get_angle_x")
        pitch = _safe_get(drone, "get_angle_y")
        yaw = _safe_get(drone, "get_angle_z")

    return {
        "timestamp": time.time(),
        "height": _as_float(_safe_get(drone, "get_height", "cm")),
        "pitch": _as_float(pitch),
        "roll": _as_float(roll),
        "yaw": _as_float(yaw),
        "battery": _as_float(_safe_get(drone, "get_battery")),
    }


def reading_from_sample(sample: dict[str, Any] | None, timestamp: float | None = None) -> dict[str, float | None]:
    """Build a Kafka message from a data_pipeline sample already read in the flight loop."""
    sample = sample or {}
    return {
        "timestamp": time.time() if timestamp is None else timestamp,
        "height": _as_float(sample.get("height_cm")),
        "pitch": _as_float(sample.get("angle_pitch")),
        "roll": _as_float(sample.get("angle_roll")),
        "yaw": _as_float(sample.get("angle_yaw")),
        "battery": _as_float(sample.get("battery_pct")),
    }


def simulated_reading(index: int) -> dict[str, float]:
    """A smooth fake flight so the pipeline can be tested without the drone."""
    t = index / DEFAULT_HZ
    return {
        "timestamp": time.time(),
        "height": round(40 + 25 * math.sin(t / 3), 2),
        "pitch": round(6 * math.sin(t / 2), 2),
        "roll": round(4 * math.cos(t / 2), 2),
        "yaw": round((index * 3) % 360 - 180, 2),
        "battery": round(max(15.0, 90 - index * 0.15), 2),
    }


def broker_reachable(bootstrap: str, timeout: float = 1.5) -> bool:
    host, sep, port_text = bootstrap.rpartition(":")
    if not sep:
        host, port_text = bootstrap, "9092"
    try:
        port = int(port_text)
    except ValueError:
        return False
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


class RecordingProducer:
    """In-memory stand-in used by --dry-run. Records the JSON objects that would be sent."""

    def __init__(self) -> None:
        self.messages: list[dict[str, Any]] = []

    def send(self, topic: str, value: dict[str, Any]) -> None:
        self.messages.append({"topic": topic, "value": value})

    def flush(self, timeout: float | None = None) -> None:
        return None

    def close(self, timeout: float | None = None) -> None:
        return None


class TelemetryProducer:
    """JSON producer for drone_telemetry. Sends at a fixed rate and closes cleanly."""

    def __init__(
        self,
        bootstrap_servers: str | None = None,
        topic: str | None = None,
        hz: float = DEFAULT_HZ,
        producer: Any | None = None,
    ) -> None:
        self.bootstrap_servers = bootstrap_servers or os.environ.get("KAFKA_BOOTSTRAP", DEFAULT_BOOTSTRAP)
        self.topic = topic or os.environ.get("KAFKA_TOPIC", TOPIC)
        if hz <= 0:
            raise ValueError("hz must be positive")
        self.hz = hz
        self.interval_s = 1.0 / hz
        self._producer = producer
        self._owns_producer = producer is None
        self._last_sent_at: float | None = None
        self._last_event_timestamp: float | None = None
        self.sent_count = 0
        self.error_count = 0

    def connect(self) -> None:
        """Open a real Kafka producer. Raises if the broker cannot be reached."""
        if self._producer is not None:
            return
        if not broker_reachable(self.bootstrap_servers):
            raise ConnectionError(
                f"Kafka broker is not accepting connections at {self.bootstrap_servers}. "
                "Start it with: docker compose up -d"
            )
        from kafka import KafkaProducer

        self._producer = KafkaProducer(
            bootstrap_servers=self.bootstrap_servers,
            value_serializer=lambda value: json.dumps(value).encode("utf-8"),
            acks=1,
            retries=3,
            linger_ms=0,
            max_block_ms=3000,
            request_timeout_ms=5000,
        )
        self._owns_producer = True

    def send(self, reading: dict[str, Any]) -> bool:
        if self._producer is None:
            raise RuntimeError("Call connect() before send().")
        payload = {field: reading.get(field) for field in FIELDS}
        event_timestamp = _as_float(payload.get("timestamp"))
        try:
            future = self._producer.send(self.topic, payload)
            if event_timestamp is not None:
                self._last_event_timestamp = event_timestamp
            errback = getattr(future, "add_errback", None)
            if callable(errback):
                errback(self._on_send_error)
            self.sent_count += 1
            return True
        except Exception as exc:
            self._note_error(exc)
            return False

    def send_if_due(self, reading: dict[str, Any], now: float | None = None) -> bool:
        """Send when at least one interval has passed. Safe to call from a faster flight loop."""
        now = time.monotonic() if now is None else now
        if self._last_sent_at is not None and now - self._last_sent_at < self.interval_s:
            return False
        self._last_sent_at = now
        return self.send(reading)

    def _on_send_error(self, exc: Exception) -> None:
        self._note_error(exc)

    def _note_error(self, exc: Exception) -> None:
        self.error_count += 1
        if self.error_count == 1 or self.error_count % 10 == 0:
            print(f"\nKafka send failed ({self.error_count}): {exc}")

    def close(self) -> None:
        producer = self._producer
        self._producer = None
        if producer is None or not self._owns_producer:
            return
        # Advance Spark's event-time watermark so append-mode windows at the
        # end of a flight can be emitted. The all-null sensor values are
        # ignored by avg(), and Spark filters the marker-only window.
        if self._last_event_timestamp is not None:
            marker = {field: None for field in FIELDS}
            marker["timestamp"] = max(time.time(), self._last_event_timestamp) + 20.0
            try:
                future = producer.send(self.topic, marker)
                errback = getattr(future, "add_errback", None)
                if callable(errback):
                    errback(self._on_send_error)
            except Exception as exc:
                self._note_error(exc)
        try:
            producer.flush(timeout=5)
        except Exception as exc:
            print(f"Kafka flush failed: {exc}")
        try:
            producer.close(timeout=5)
        except Exception as exc:
            print(f"Kafka close failed: {exc}")
        print(
            f"Kafka producer closed. Sent {self.sent_count} message(s) "
            f"to {self.topic} ({self.error_count} error(s))."
        )


def stream_readings(
    producer: TelemetryProducer,
    seconds: float = DEFAULT_SECONDS,
    hz: float | None = None,
    simulate: bool = False,
    drone: Any | None = None,
) -> int:
    """Publish readings until `seconds` elapse. Returns how many were queued."""
    rate = producer.hz if hz is None else hz
    interval = 1.0 / rate
    deadline = time.monotonic() + seconds
    next_tick = time.monotonic()
    index = 0
    starting_count = producer.sent_count

    while time.monotonic() < deadline:
        if simulate or drone is None:
            reading = simulated_reading(index)
        else:
            reading = reading_from_drone(drone)
        producer.send(reading)
        index += 1
        height = reading["height"]
        battery = reading["battery"]
        print(
            f"#{index:03d}  t={reading['timestamp']:.3f}  "
            f"height={height}  pitch={reading['pitch']}  "
            f"roll={reading['roll']}  yaw={reading['yaw']}  battery={battery}",
            end="\r",
        )
        next_tick += interval
        delay = next_tick - time.monotonic()
        if delay > 0:
            time.sleep(delay)
        else:
            next_tick = time.monotonic()

    print()
    return producer.sent_count - starting_count


def _run_dry(seconds: float, hz: float) -> int:
    recorder = RecordingProducer()
    producer = TelemetryProducer(producer=recorder, hz=hz)
    started = time.monotonic()
    count = stream_readings(producer, seconds=seconds, hz=hz, simulate=True)
    elapsed = time.monotonic() - started
    messages = recorder.messages
    if not messages:
        raise SystemExit("Dry run produced no messages.")
    missing = [field for field in FIELDS if field not in messages[0]["value"]]
    if missing:
        raise SystemExit(f"Message is missing fields: {missing}")
    if messages[0]["topic"] != producer.topic:
        raise SystemExit(f"Unexpected topic: {messages[0]['topic']}")
    measured = count / elapsed if elapsed else 0
    print(f"Dry run: {count} messages in {elapsed:.2f}s ({measured:.2f} Hz) on topic {producer.topic}.")
    print("First message:", json.dumps(messages[0]["value"]))
    print("Last message:", json.dumps(messages[-1]["value"]))
    return count


def main() -> None:
    parser = argparse.ArgumentParser(description="Publish CoDrone EDU telemetry to Kafka.")
    parser.add_argument("--seconds", type=float, default=DEFAULT_SECONDS, help="How long to publish (default 60).")
    parser.add_argument("--hz", type=float, default=DEFAULT_HZ, help="Messages per second (default 2).")
    parser.add_argument("--simulate", action="store_true", help="Send fake readings instead of pairing a drone.")
    parser.add_argument("--dry-run", action="store_true", help="Print messages locally and do not contact Kafka.")
    parser.add_argument("--bootstrap", default=None, help="Broker address. Defaults to KAFKA_BOOTSTRAP or localhost:9092.")
    args = parser.parse_args()

    if args.dry_run:
        _run_dry(args.seconds, args.hz)
        return

    producer = TelemetryProducer(bootstrap_servers=args.bootstrap, hz=args.hz)
    drone = None
    try:
        producer.connect()
        print(f"Connected to {producer.bootstrap_servers}. Publishing to {producer.topic} at {args.hz:g} Hz.")
        if args.simulate:
            print(f"Simulated flight for {args.seconds:g}s. Start Spark before this if you want live aggregates.")
            stream_readings(producer, seconds=args.seconds, hz=args.hz, simulate=True)
        else:
            from codrone_edu.drone import Drone

            drone = Drone()
            print("Pairing drone...")
            drone.pair()
            print("Paired. Fly with the controller. Streaming for the next "
                  f"{args.seconds:g}s.")
            stream_readings(producer, seconds=args.seconds, hz=args.hz, drone=drone)
    except KeyboardInterrupt:
        print("\nStopped early.")
    finally:
        producer.close()
        if drone is not None:
            try:
                drone.close()
            except Exception as exc:
                print(f"Drone close failed: {exc}")


if __name__ == "__main__":
    main()
