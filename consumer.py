import argparse
import json
import os

from confluent_kafka import Consumer, KafkaError, KafkaException

from producer import TOPIC
from storage import analyze, archive, connect


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("role", choices=("archive", "analytics"))
    role = parser.parse_args().role
    handler = archive if role == "archive" else analyze
    db = connect()
    consumer = Consumer({
        "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
        "group.id": f"metro-{role}-v1",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe([TOPIC])
    try:
        while True:
            message = consumer.poll(1)
            if message is None:
                continue
            if message.error():
                if message.error().code() == KafkaError.UNKNOWN_TOPIC_OR_PART:
                    continue
                raise KafkaException(message.error())
            db.execute("BEGIN IMMEDIATE")
            with db:
                handler(db, json.loads(message.value()))
            consumer.commit(message=message, asynchronous=False)
    finally:
        consumer.close()
        db.close()


if __name__ == "__main__":
    main()
