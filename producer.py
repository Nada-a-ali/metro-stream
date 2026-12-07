import json
import math
import os
import random
import time
from datetime import datetime, timezone
from uuid import uuid4

TOPIC = "metro-station-telemetry"
STATIONS = (
    ("CEN", "Central", "Red", 105, 145),
    ("NPK", "North Park", "Red", 52, 100),
    ("UNI", "University", "Gold", 87, 125),
    ("RIV", "Riverside", "Gold", 44, 90),
    ("HBR", "Harbor", "Blue", 66, 105),
    ("AIR", "Airport", "Blue", 80, 130),
)


def events():
    rng = random.Random()
    crowd = {}
    disruption = {}
    tick = 0
    while True:
        station_id, name, line, baseline, capacity = STATIONS[tick % len(STATIONS)]
        surge = 0.18 * math.sin(tick / 58)
        if rng.random() < 0.045:
            disruption[station_id] = rng.randint(5, 13)
        incident = disruption.get(station_id, 0)
        target = baseline * (1 + surge) + (48 if incident else 0)
        previous = crowd.get(station_id, baseline)
        count = max(0, round(0.67 * previous + 0.33 * target + rng.gauss(0, 5)))
        crowd[station_id] = count
        disruption[station_id] = max(0, incident - 1)
        yield {
            "event_id": str(uuid4()),
            "observed_at": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
            "station_id": station_id,
            "station_name": name,
            "line": line,
            "platform_count": count,
            "platform_capacity": capacity,
            "headway_seconds": max(75, round(rng.gauss(195 + 18 * incident, 20))),
        }
        tick += 1


def main():
    from confluent_kafka import Producer
    from confluent_kafka.admin import AdminClient, NewTopic
    from confluent_kafka import KafkaException, KafkaError

    config = {"bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")}
    admin = AdminClient(config)
    try:
        admin.create_topics([NewTopic(TOPIC, 3, 1)], operation_timeout=20)[TOPIC].result()
    except KafkaException as exc:
        if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
            raise
    producer = Producer({**config, "enable.idempotence": True})
    for event in events():
        errors = []
        producer.produce(TOPIC, key=event["station_id"], value=json.dumps(event),
                         on_delivery=lambda error, _: errors.append(error) if error else None)
        if producer.flush(20) or errors:
            raise RuntimeError(f"Delivery failed for {event['event_id']}: {errors}")
        time.sleep(1)


if __name__ == "__main__":
    main()
