"""
Module 1 entrypoint: FastAPI app that
  1. Streams transactions live (generator.py)
  2. Enriches each with rolling features (feature_engine.py)
  3. Updates the account relationship graph (graph_builder.py)
  4. Calls the prediction hook (placeholder until Member B's model is wired in)
  5. Broadcasts the enriched transaction to every connected WebSocket client

Run with:  uvicorn main:app --reload --port 8000
"""
import asyncio
import json
from datetime import datetime
from contextlib import asynccontextmanager

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware

from generator import TransactionGenerator
from feature_engine import FeatureEngine
from graph_builder import GraphBuilder

generator = TransactionGenerator()
feature_engine = FeatureEngine()
graph_builder = GraphBuilder()

connected_clients: list[WebSocket] = []


def predict_placeholder(enriched_txn: dict) -> dict:
    """
    PLACEHOLDER for Member B's model.
    Replace this call with either:
      - an import of B's scoring function, or
      - an HTTP call to B's /predict endpoint
    Must return a dict matching the agreed 'prediction' contract shape.
    """
    f = enriched_txn["features"]
    # crude stand-in risk heuristic just so the pipeline is demoable
    # before B's real model is wired in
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


async def pipeline_loop():
    async for txn in generator.stream():
        enriched = feature_engine.compute_features(txn)
        graph_builder.add_transaction(txn)
        enriched["prediction"] = predict_placeholder(enriched)
        await broadcast(enriched)


@asynccontextmanager
async def lifespan(app: FastAPI):
    task = asyncio.create_task(pipeline_loop())
    yield
    task.cancel()


app = FastAPI(lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],  # tighten for production; fine for a hackathon demo
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/health")
def health():
    return {"status": "ok", "time": datetime.utcnow().isoformat()}


@app.get("/graph")
def graph(min_cluster_size: int = 2):
    return graph_builder.get_graph_json(min_cluster_size=min_cluster_size)


@app.post("/trigger-attack")
def trigger_attack():
    """Call this right before your demo's 'attack' beat."""
    generator.trigger_attack()
    return {"status": "attack sequence queued"}


@app.websocket("/ws/transactions")
async def ws_transactions(websocket: WebSocket):
    await websocket.accept()
    connected_clients.append(websocket)
    try:
        while True:
            await websocket.receive_text()  # keep connection open; ignore incoming
    except WebSocketDisconnect:
        connected_clients.remove(websocket)
