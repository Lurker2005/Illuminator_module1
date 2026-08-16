"""
Kafka producer. Publishes the same live transaction stream (real CSV
replay + scripted attack injection) to a Kafka topic instead of yielding
it directly in-process. Run this in its own terminal, separate from the
consumer (main_kafka.py).

Prereqs:
  pip install kafka-python
  docker compose up -d   (starts the local Kafka broker)

Run:
  python producer.py
"""
import asyncio
import json
import sys
import time
from kafka import KafkaProducer
from kafka.errors import KafkaError

from generator import TransactionGenerator

TOPIC = "transactions"
BOOTSTRAP_SERVERS = "localhost:9092"


def json_serializer(value):
    return json.dumps(value, default=str).encode("utf-8")


def connect_and_verify_producer(retries: int = 10, delay: float = 3.0) -> KafkaProducer:
    """
    Creates the producer (fast - explicit api_version skips the slow
    auto-detection handshake that otherwise blocks ~30s) and then proves
    the connection is real by sending one test message and waiting for
    Kafka to actually acknowledge it. This is what catches "Kafka isn't
    up yet" reliably, since the constructor alone does not.
    """
    for attempt in range(1, retries + 1):
        try:
            producer = KafkaProducer(
                bootstrap_servers=BOOTSTRAP_SERVERS,
                value_serializer=json_serializer,
                request_timeout_ms=5000,
                max_block_ms=6000,
                api_version=(3, 7, 0),
            )
            # Real proof of connectivity: send a throwaway message and
            # block until Kafka confirms receipt (or raises an error).
            future = producer.send(TOPIC, value={"_health_check": True})
            future.get(timeout=8)
            print(f"[producer] Connected to Kafka at {BOOTSTRAP_SERVERS}")
            return producer
        except KafkaError as e:
            print(f"[producer] Kafka not ready yet (attempt {attempt}/{retries}): {type(e).__name__}, retrying in {delay}s...")
            time.sleep(delay)
    print("[producer] ERROR: could not connect to Kafka after retries.")
    print("[producer] Check: is 'docker compose up -d' running? Try 'docker compose logs kafka'.")
    sys.exit(1)


async def run():
    producer = connect_and_verify_producer()
    generator = TransactionGenerator()

    # Expose the trigger via a simple side-channel file check, so main_kafka.py's
    # /trigger-attack endpoint can signal this separate process.
    # (Simple approach for a hackathon - avoids needing a second Kafka topic.)
    import os
    trigger_file = "trigger_attack.flag"

    print("[producer] Streaming transactions to Kafka topic:", TOPIC)
    async for txn in generator.stream():
        producer.send(TOPIC, value=txn)
        print(f"[producer] sent {txn['transaction_id']} ({txn['account_id']})")

        # check for attack trigger signal from the FastAPI side
        if os.path.exists(trigger_file):
            os.remove(trigger_file)
            generator.trigger_attack()
            print("[producer] attack sequence triggered")


if __name__ == "__main__":
    asyncio.run(run())