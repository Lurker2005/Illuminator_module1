# Real-Time Payments Fraud Detection — Module 1 (Data Pipeline)

Built and tested end-to-end on real data. This module ingests transactions
via Kafka, computes fraud-relevant features live, builds a fraud-ring
graph, and streams everything to a dashboard over WebSocket.

## Architecture

```
bank_transactions_data_2.csv
        │
        ▼
   producer.py  ──(Kafka topic "transactions")──▶  main_kafka.py
   (reads CSV,                                      (consumes, enriches,
    sends live,                                       runs feature engine
    injects attack                                     + graph builder,
    on trigger)                                         broadcasts result)
                                                              │
                                                              ▼
                                                   ws://localhost:8000/ws/transactions
                                                   GET  http://localhost:8000/graph
                                                   POST http://localhost:8000/trigger-attack
```

Two Python processes (producer + consumer) talk to each other only
through Kafka — never directly. This mirrors how real banks handle
transaction streams and is what our reviewer specifically asked for.

## Prerequisites

- Python 3.10+
- Docker + Docker Compose (`docker --version` to check)
- ~2GB free RAM for the Kafka container

## Setup (run once)

### 1. Install Python dependencies
```bash
pip install -r requirements.txt
```

### 2. Start Kafka
```bash
sudo docker compose up -d
```
Wait ~30-60 seconds, then confirm it's healthy:
```bash
sudo docker compose logs kafka
```
Look for `Kafka Server started` near the end of the logs.

> **Note on `sudo`:** if `docker compose up -d` fails with a "permission
> denied" error on `/var/run/docker.sock`, either keep using `sudo` before
> docker commands, or run `sudo usermod -aG docker $USER` and fully log
> out/in once to fix it permanently.

## Running the pipeline (every time you demo/test)

You need **3 terminals** open at the same time, all in this project folder.

**Terminal 1 — Kafka** (already running from setup, just confirm):
```bash
sudo docker ps
```
Should show `fraud-kafka` with status `Up`.

**Terminal 2 — Producer** (streams the CSV into Kafka):
```bash
python3 producer.py
```
You should see:
```
[producer] Connected to Kafka at localhost:9092
[producer] Streaming transactions to Kafka topic: transactions
[producer] sent TX000983 (AC00281)
...
```

**Terminal 3 — Consumer / API** (processes and broadcasts):
```bash
uvicorn main_kafka:app --reload --port 8000
```
You should see:
```
INFO:     Application startup complete.
[consumer] Connected to Kafka, listening on topic: transactions
```

### Verify it's working
```
http://localhost:8000/health
```
Should return `{"status":"ok","mode":"kafka"}`.

### Trigger the demo attack sequence
In a 4th terminal:
```bash
curl -X POST http://localhost:8000/trigger-attack
```
Watch Terminal 2 — it will print `[producer] attack sequence triggered`
within a couple seconds, and the fraud transactions will flow through
the whole pipeline shortly after.

## Fallback: non-Kafka version

If Kafka breaks under time pressure, `main.py` is a self-contained
version (no Kafka, no separate producer) that does the exact same
feature engineering, graph building, and WebSocket broadcast — just with
transactions generated directly in-process. Run it with:
```bash
uvicorn main:app --reload --port 8000
```
Same endpoints, same data contract — B and C don't need to change
anything to use this instead.

## Known data issues already handled in the code

1. **`PreviousTransactionDate` in the CSV is not usable** — it's a
   data-generation artifact clustered in a random 6-minute window, not
   real history. We compute time-since-last-transaction live from the
   stream instead.
2. **Linking accounts by device_id OR ip_address alone is noise** — in
   this dataset that connects ~495 of 500 accounts into one meaningless
   blob. The graph only links accounts that share the exact same
   `(device_id, ip_address)` combination — a much rarer, real signal.
3. **No fraud label column exists** in this dataset — confirmed this is
   unsupervised-only territory (Isolation Forest / Autoencoder), not a
   supervised classifier.

---

## For Member B (ML Model)

You don't need to touch Kafka, the producer, or the feature engine.
Your integration point is one function in `main_kafka.py`:

```python
def predict_placeholder(enriched_txn: dict) -> dict:
```

Replace this with your real model. It receives the full enriched
transaction (including a `"features"` dict — velocity, new-device flag,
amount ratios, etc. already computed for you) and must return a dict
with exactly these keys:

```python
{
    "risk_score": 0.0,      # float, 0-1
    "label": "safe",         # "safe" / "suspicious" / "fraud"
    "confidence": "...",     # whatever your model reports
    "explanation": "..."     # plain-English string for the dashboard
}
```

Simplest integration: import your scoring function at the top of
`main_kafka.py` and call it in place of `predict_placeholder(enriched)`
inside `consume_loop()`. Avoid making it an HTTP call if you can — direct
function calls avoid adding latency to the live demo.

Since this dataset has no fraud labels, train unsupervised (Isolation
Forest on all transactions, Autoencoder on non-anomalous ones). All the
features you need are already being computed and attached — the `csv`
itself is available for offline training via `data_loader.py`.

## For Member C (Dashboard)

Two things to connect to, both already tested and working:

**1. Live transaction feed:**
```javascript
const ws = new WebSocket("ws://localhost:8000/ws/transactions");
ws.onmessage = (event) => {
  const txn = JSON.parse(event.data);
  // txn.features -> velocity, new device, amount ratios etc.
  // txn.prediction -> risk_score, label, confidence, explanation
};
```

**2. Fraud-ring graph** (poll or fetch on demand):
```
GET http://localhost:8000/graph
```
Returns:
```json
{
  "nodes": [{"id": "AC00147"}, {"id": "AC00322"}],
  "edges": [{"source": "AC00322", "target": "AC00147", "shared": "device_id+ip_address"}]
}
```
Render this as a node/edge graph (e.g. `react-force-graph` or `vis.js`)
— accounts as circles, edges as connecting lines. This is your "fraud
ring explorer" visual.

**3. For the demo:** call `POST http://localhost:8000/trigger-attack`
right before your live attack-detection beat — it injects a scripted
fraud sequence including a guaranteed graph edge, so the visual always
lights up on cue.

Full JSON shape reference for a single transaction message:

```json
{
  "transaction_id": "TX000001",
  "account_id": "AC00128",
  "timestamp": "2026-08-16T16:29:14",
  "amount": 14.09,
  "transaction_type": "Debit",
  "location": "San Diego",
  "device_id": "D000380",
  "ip_address": "162.198.218.92",
  "merchant_id": "M015",
  "channel": "ATM",
  "customer_age": 70,
  "customer_occupation": "Doctor",
  "transaction_duration": 81,
  "login_attempts": 1,
  "account_balance": 5112.21,
  "features": {
    "time_since_prev_txn_minutes": 14.2,
    "velocity_count_5min": 2,
    "sum_last_5min": 468.9,
    "is_new_device": false,
    "amount_to_balance_ratio": 0.00276,
    "amount_vs_account_avg_ratio": 1.4,
    "login_attempts_flag": false,
    "is_first_seen_account": false
  },
  "prediction": {
    "risk_score": 0.3,
    "label": "safe",
    "confidence": "placeholder",
    "explanation": "Placeholder scoring - replace with Member B's model output."
  }
}
```

## File reference

| File | Purpose |
|---|---|
| `data_loader.py` | Loads and cleans the CSV |
| `feature_engine.py` | Computes live per-account features |
| `graph_builder.py` | Builds the fraud-ring graph |
| `generator.py` | Async replay logic + scripted attack (used by both versions) |
| `producer.py` | Sends transactions into Kafka |
| `main_kafka.py` | Consumes from Kafka, runs the pipeline, serves the API (Kafka version) |
| `main.py` | Same pipeline, no Kafka (fallback) |
| `docker-compose.yml` | Single-node Kafka (KRaft mode, no Zookeeper) |
| `requirements.txt` | All Python dependencies |
