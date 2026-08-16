"""
Module 1 entrypoint (Kafka version). Consumes transactions from the Kafka
topic (published by producer.py), enriches them, and broadcasts to
connected dashboard clients over WebSocket - same downstream logic as
main.py, different ingestion source.

Prereqs:
  pip install fastapi uvicorn aiokafka pandas networkx websockets
  docker compose up -d        (starts Kafka)
  python producer.py          (run in a SEPARATE terminal, keeps streaming)

Run this app:
  uvicorn main_kafka:app --reload --port 8000

Architecture:
  producer.py  --(Kafka topic 'transactions')-->  main_kafka.py  --(WebSocket)-->  dashboard
"""
import asyncio
import json
import os
from datetime import datetime
from contextlib import asynccontextmanager

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from aiokafka import AIOKafkaConsumer

from feature_engine import FeatureEngine
from graph_builder import GraphBuilder

TOPIC = "transactions"
BOOTSTRAP_SERVERS = "localhost:9092"
TRIGGER_FLAG_FILE = "trigger_attack.flag"

feature_engine = FeatureEngine()
graph_builder = GraphBuilder()
connected_clients: list[WebSocket] = []


def predict_placeholder(enriched_txn: dict) -> dict:
    """Same placeholder as main.py - swap for Member B's real model."""
    f = enriched_txn["features"]
    score = 0.0
    if f.get("is_new_device"):
        score += 0.3
    if f.get("login_attempts_flag"):
        score += 0.2
    if f.get("velocity_count_5min", 1) >= 3:
        score += 0.2
    if (f.get("amount_vs_account_avg_ratio") or 0) > 3:
        score += 0.3
    score = min(score, 0.99)

    label = "fraud" if score >= 0.7 else ("suspicious" if score >= 0.4 else "safe")
    return {
        "risk_score": round(score, 2),
        "label": label,
        "confidence": "placeholder",
        "explanation": "Placeholder scoring - replace with Member B's model output.",
    }


async def broadcast(payload: dict):
    dead = []
    message = json.dumps(payload, default=str)
    for ws in connected_clients:
        try:
            await ws.send_text(message)
        except Exception:
            dead.append(ws)
    for ws in dead:
        connected_clients.remove(ws)


def parse_timestamp(txn: dict):
    """Kafka messages come back as plain JSON - timestamp needs re-parsing to datetime."""
    ts = txn.get("timestamp")
    if isinstance(ts, str):
        txn["timestamp"] = datetime.fromisoformat(ts)
    return txn


async def consume_loop():
    consumer = AIOKafkaConsumer(
        TOPIC,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        auto_offset_reset="latest",  # only new messages from when we connect
    )
    await consumer.start()
    print("[consumer] Connected to Kafka, listening on topic:", TOPIC)
    try:
        async for msg in consumer:
            txn = parse_timestamp(msg.value)
            enriched = feature_engine.compute_features(txn)
            graph_builder.add_transaction(txn)
            enriched["prediction"] = predict_placeholder(enriched)
            await broadcast(enriched)
    finally:
        await consumer.stop()


@asynccontextmanager
async def lifespan(app: FastAPI):
    task = asyncio.create_task(consume_loop())
    yield
    task.cancel()


app = FastAPI(lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/health")
def health():
    return {"status": "ok", "time": datetime.utcnow().isoformat(), "mode": "kafka"}


@app.get("/graph")
def graph(min_cluster_size: int = 2):
    return graph_builder.get_graph_json(min_cluster_size=min_cluster_size)


@app.post("/trigger-attack")
def trigger_attack():
    """
    Signals producer.py (a separate process) to inject the attack sequence.
    Uses a simple flag file since producer and consumer are now separate
    processes - producer.py checks for this file on each loop tick.
    """
    with open(TRIGGER_FLAG_FILE, "w") as f:
        f.write("go")
    return {"status": "attack signal sent to producer"}


@app.websocket("/ws/transactions")
async def ws_transactions(websocket: WebSocket):
    await websocket.accept()
    connected_clients.append(websocket)
    try:
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        connected_clients.remove(websocket)
