"""
Replays the dataset in chronological order as a live async stream,
simulating real-time transaction arrival. Also supports injecting a
scripted "attack" sequence on demand for the demo.
"""
import asyncio
import random
from datetime import datetime, timedelta, timezone

from data_loader import load_transactions

# Pull a handful of real accounts to reuse in the scripted attack so
# their history/balance context already exists in the feature engine.
def build_attack_sequence(seed_account_row: dict, ring_partner: str) -> list:
    """
    Builds a short burst of transactions representing a fraud attack:
    - failed-login-style transaction (high login_attempts, new device)
    - a couple of rapid small "testing" transactions
    - one large transfer far above the account's normal amount
    All timestamps are seconds apart to simulate real-time velocity.
    """
    base_time = datetime.now(timezone.utc)
    account_id = seed_account_row["account_id"]
    balance = seed_account_row["account_balance"]
    normal_amount = seed_account_row["amount"]

    attack_device = "D999999"  # a device never seen before for this account
    attack_ip = "6.6.6.6"

    sequence = [
        {
            **seed_account_row,
            "transaction_id": "TX_ATTACK_001",
            "timestamp": base_time,
            "amount": round(normal_amount * 0.05, 2),
            "device_id": attack_device,
            "ip_address": attack_ip,
            "login_attempts": 4,
            "channel": "Online",
        },
        {
            **seed_account_row,
            "transaction_id": "TX_ATTACK_002",
            "timestamp": base_time + timedelta(seconds=8),
            "amount": round(normal_amount * 0.08, 2),
            "device_id": attack_device,
            "ip_address": attack_ip,
            "login_attempts": 1,
            "channel": "Online",
        },
        {
            **seed_account_row,
            "transaction_id": "TX_ATTACK_003",
            "timestamp": base_time + timedelta(seconds=15),
            "amount": round(balance * 0.85, 2),  # large transfer, most of the balance
            "device_id": attack_device,
            "ip_address": attack_ip,
            "login_attempts": 1,
            "channel": "Online",
            "account_id": account_id,
        },
    ]

    # ring partner transaction sharing the same device+ip -> lights up the graph
    partner_row = dict(seed_account_row)
    partner_row.update({
        "transaction_id": "TX_ATTACK_004",
        "account_id": ring_partner,
        "timestamp": base_time + timedelta(seconds=20),
        "amount": round(normal_amount * 0.5, 2),
        "device_id": attack_device,
        "ip_address": attack_ip,
        "login_attempts": 1,
    })
    sequence.append(partner_row)

    return sequence


class TransactionGenerator:
    def __init__(self, min_delay=0.4, max_delay=1.2):
        self.df = load_transactions()
        self.min_delay = min_delay
        self.max_delay = max_delay
        self._attack_queue = []  # transactions to inject next, checked each tick

    def trigger_attack(self, account_row: dict = None, ring_partner_account: str = None):
        """Call this to inject a scripted fraud sequence into the live stream."""
        if account_row is None:
            account_row = self.df.sample(1).iloc[0].to_dict()
        if ring_partner_account is None:
            ring_partner_account = self.df.sample(1).iloc[0]["account_id"]
        self._attack_queue.extend(build_attack_sequence(account_row, ring_partner_account))

    async def stream(self):
        """
        Async generator yielding one transaction dict at a time.
        Checks the attack queue first each tick so injected fraud
        transactions interleave into the live feed immediately.
        """
        for _, row in self.df.iterrows():
            # flush any pending scripted attack transactions first
            while self._attack_queue:
                yield self._attack_queue.pop(0)
                await asyncio.sleep(random.uniform(0.2, 0.5))

            txn = row.to_dict()
            txn["timestamp"] = datetime.now(timezone.utc)  # overwrite with "now" for live feel
            yield txn
            await asyncio.sleep(random.uniform(self.min_delay, self.max_delay))


if __name__ == "__main__":
    async def _demo():
        gen = TransactionGenerator(min_delay=0.05, max_delay=0.1)
        count = 0
        async for txn in gen.stream():
            print(txn["transaction_id"], txn["account_id"], txn["amount"])
            count += 1
            if count == 5:
                print(">>> triggering attack")
                gen.trigger_attack()
            if count == 12:
                break

    asyncio.run(_demo())
