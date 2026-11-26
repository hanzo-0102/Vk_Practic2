#!/usr/bin/env python3
import json
import os
import random
import time
import uuid
from datetime import datetime, timedelta, timezone

from kafka import KafkaProducer

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = os.getenv("TOPIC", "events.raw")

EPS = float(os.getenv("EVENTS_PER_SECOND", "20"))
DUP_RATE = float(os.getenv("DUP_RATE", "0.02"))
LATE_RATE = float(os.getenv("LATE_RATE", "0.05"))
MALFORMED_RATE = float(os.getenv("MALFORMED_RATE", "0.003"))
DEVICES = int(os.getenv("DEVICES", "200"))

DEVICE_PROFILES = [
    ("temperature", "iot", (-30.0, 45.0)),
    ("humidity", "iot", (5.0, 100.0)),
    ("pressure", "iot", (950.0, 1050.0)),
    ("click_latency_ms", "web", (10.0, 3000.0)),
    ("requests_per_sec", "agent", (0.0, 5000.0)),
]


def build_devices(n):
    devices = []
    for i in range(n):
        metric, source, _ = DEVICE_PROFILES[i % len(DEVICE_PROFILES)]
        devices.append((f"dev-{i:05d}", metric, source))
    return devices


def make_event(device):
    device_id, metric, source = device
    now = datetime.now(timezone.utc)

    is_late = random.random() < LATE_RATE
    event_time = now - timedelta(minutes=random.uniform(11, 30)) if is_late else now

    low, high = next(p[2] for p in DEVICE_PROFILES if p[0] == metric)
    value = round(random.uniform(low, high), 3)

    return {
        "event_id": str(uuid.uuid4()),
        "device_id": device_id,
        "device_type": metric,
        "metric": metric,
        "value": value,
        "event_time": event_time.isoformat(),
        "produced_at": now.isoformat(),
        "source": source,
    }, is_late


def main():
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP,
        acks="all",
        retries=10,
        linger_ms=20,
        batch_size=32 * 1024,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: v.encode("utf-8"),
    )

    devices = build_devices(DEVICES)
    interval = 1.0 / EPS if EPS > 0 else 0.0

    sent = duplicates = late = malformed = 0
    started = time.time()
    print(f"producer -> {BOOTSTRAP} topic={TOPIC} eps={EPS} devices={DEVICES}", flush=True)

    try:
        while True:
            tick = time.time()
            device = random.choice(devices)
            event, is_late = make_event(device)

            if random.random() < MALFORMED_RATE:
                payload = '{"event_id": "%s", "device_id": "%s", "value": ' % (
                    event["event_id"], event["device_id"])
                malformed += 1
            else:
                payload = json.dumps(event)

            producer.send(TOPIC, key=event["device_id"], value=payload)
            sent += 1

            if random.random() < DUP_RATE:
                producer.send(TOPIC, key=event["device_id"], value=payload)
                duplicates += 1

            if is_late:
                late += 1

            if sent % 200 == 0:
                producer.flush()
                elapsed = time.time() - started
                print(
                    f"sent={sent} dup={duplicates} late={late} bad={malformed} "
                    f"rate={sent / elapsed:.1f} ev/s",
                    flush=True,
                )

            sleep_for = interval - (time.time() - tick)
            if sleep_for > 0:
                time.sleep(sleep_for)
    except KeyboardInterrupt:
        print("stopping producer...", flush=True)
    finally:
        producer.flush(timeout=10)
        producer.close(timeout=10)
        print(
            f"total sent={sent} duplicates={duplicates} late={late} malformed={malformed}",
            flush=True,
        )


if __name__ == "__main__":
    main()
