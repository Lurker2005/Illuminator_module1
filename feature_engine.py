"""
Maintains in-memory rolling state per account (replaces Redis) and
computes fraud-relevant features for each incoming transaction
(replaces Flink). Pure Python/pandas, no external services.
"""
from collections import defaultdict
from datetime import timedelta


class FeatureEngine:
    def __init__(self, velocity_window_minutes: int = 5):
        self.velocity_window = timedelta(minutes=velocity_window_minutes)
        # account_id -> list of past transaction dicts (kept small, trimmed each time)
        self.account_history = defaultdict(list)
        # account_id -> set of device_ids seen before
        self.known_devices = defaultdict(set)

    def compute_features(self, txn: dict) -> dict:
        """
        txn: a single transaction dict (already snake_case, matches data contract).
        Returns the same dict with a 'features' key added.
        Also updates internal rolling state for this account.
        """
        account_id = txn["account_id"]
        timestamp = txn["timestamp"]
        history = self.account_history[account_id]

        # --- Time since previous transaction for THIS account (computed live) ---
        if history:
            last_txn_time = history[-1]["timestamp"]
            time_since_prev_minutes = (timestamp - last_txn_time).total_seconds() / 60
        else:
            time_since_prev_minutes = None  # first transaction we've seen for this account

        # --- Velocity: transactions in the last N minutes for this account ---
        window_start = timestamp - self.velocity_window
        recent = [t for t in history if t["timestamp"] >= window_start]
        velocity_count = len(recent) + 1  # +1 to include current txn
        sum_recent_amount = sum(t["amount"] for t in recent) + txn["amount"]

        # --- New device flag ---
        is_new_device = txn["device_id"] not in self.known_devices[account_id]

        # --- Amount relative to account balance ---
        balance = txn.get("account_balance") or 0
        amount_to_balance_ratio = txn["amount"] / balance if balance > 0 else None

        # --- Amount relative to this account's own historical average ---
        if history:
            avg_amount = sum(t["amount"] for t in history) / len(history)
            amount_vs_avg_ratio = txn["amount"] / avg_amount if avg_amount > 0 else None
        else:
            avg_amount = None
            amount_vs_avg_ratio = None

        # --- Login attempts flag (direct signal from dataset) ---
        login_attempts_flag = txn.get("login_attempts", 0) > 1

        features = {
            "time_since_prev_txn_minutes": round(time_since_prev_minutes, 2) if time_since_prev_minutes is not None else None,
            "velocity_count_5min": velocity_count,
            "sum_last_5min": round(sum_recent_amount, 2),
            "is_new_device": is_new_device,
            "amount_to_balance_ratio": round(amount_to_balance_ratio, 5) if amount_to_balance_ratio is not None else None,
            "amount_vs_account_avg_ratio": round(amount_vs_avg_ratio, 3) if amount_vs_avg_ratio is not None else None,
            "login_attempts_flag": login_attempts_flag,
            "is_first_seen_account": len(history) == 0,
        }

        # --- Update rolling state AFTER computing features (order matters) ---
        self.known_devices[account_id].add(txn["device_id"])
        history.append({"timestamp": timestamp, "amount": txn["amount"]})
        # trim history so memory doesn't grow unbounded during a long demo run
        self.account_history[account_id] = history[-50:]

        txn_with_features = dict(txn)
        txn_with_features["features"] = features
        return txn_with_features


if __name__ == "__main__":
    from data_loader import load_transactions

    df = load_transactions()
    engine = FeatureEngine()

    # simulate first 5 transactions for a sanity check
    for _, row in df.head(5).iterrows():
        txn = row.to_dict()
        enriched = engine.compute_features(txn)
        print(enriched["transaction_id"], enriched["account_id"], enriched["features"])
