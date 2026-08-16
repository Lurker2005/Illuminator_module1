"""
Loads and prepares the transaction dataset for replay.
Sorts by TransactionDate so we can stream it in chronological order,
simulating a live feed.
"""
import pandas as pd

CSV_PATH = "bank_transactions_data_2.csv"


def load_transactions(path: str = CSV_PATH) -> pd.DataFrame:
    df = pd.read_csv(path)

    # Parse dates
    df["TransactionDate"] = pd.to_datetime(df["TransactionDate"])
    df["PreviousTransactionDate"] = pd.to_datetime(df["PreviousTransactionDate"])

    # Sort chronologically so replay looks like a real live feed
    df = df.sort_values("TransactionDate").reset_index(drop=True)

    # Normalize column names to snake_case to match our data contract
    df = df.rename(
        columns={
            "TransactionID": "transaction_id",
            "AccountID": "account_id",
            "TransactionAmount": "amount",
            "TransactionDate": "timestamp",
            "TransactionType": "transaction_type",
            "Location": "location",
            "DeviceID": "device_id",
            "IP Address": "ip_address",
            "MerchantID": "merchant_id",
            "Channel": "channel",
            "CustomerAge": "customer_age",
            "CustomerOccupation": "customer_occupation",
            "TransactionDuration": "transaction_duration",
            "LoginAttempts": "login_attempts",
            "AccountBalance": "account_balance",
            "PreviousTransactionDate": "previous_transaction_date",
        }
    )
    return df


if __name__ == "__main__":
    df = load_transactions()
    print(df.shape)
    print(df.head(3).to_dict(orient="records"))
