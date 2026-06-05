import os
import pandas as pd

# Ensure the target directory exists
os.makedirs("./data_feeds", exist_ok=True)

# =====================================================================
# DATA POINT 1: EXPIRED HISTORICAL TRANSACTION (May 2, 2026)
# =====================================================================
# This transaction is 33 days old relative to June 4th.
# It tests your window's ability to drop old data automatically.
day_may02 = {
    "transaction_id": ["TXN-20260502-001"],
    "timestamp": ["2026-05-02T10:00:00Z"],
    "legal_entity": ["SCOTIA_TORONTO"],
    "direction": ["INBOUND"],
    "source_currency": ["EUR"],
    "source_amount": [10000000.00] # Worth $10.8M USD
}
pd.DataFrame(day_may02).to_parquet("data_feeds/daily_transactions_20260502.parquet", index=False)
print("✅ Generated: ./data_feeds/daily_transactions_20260502.parquet (Expired Context)")

# =====================================================================
# DATA POINT 2: ACTIVE HISTORICAL TRANSACTION (May 10, 2026)
# =====================================================================
# This transaction is 25 days old relative to June 4th.
# It tests your window's ability to remember valid historical capital.
day_may10 = {
    "transaction_id": ["TXN-20260510-004"],
    "timestamp": ["2026-05-10T14:30:00Z"],
    "legal_entity": ["SCOTIA_TORONTO"],
    "direction": ["OUTBOUND"],
    "source_currency": ["CAD"],
    "source_amount": [3000000.00] # Worth -$2.19M USD
}
pd.DataFrame(day_may10).to_parquet("data_feeds/daily_transactions_20260510.parquet", index=False)
print("✅ Generated: ./data_feeds/daily_transactions_20260510.parquet (Active Context)")

# =====================================================================
# DATA POINT 3: TODAY'S LIVE TRANSACTIONS (June 4, 2026)
# =====================================================================
# This is the real-time file generated at the close of business today.
day_june04 = {
    "transaction_id": ["TXN-20260604-001"],
    "timestamp": ["2026-06-04T17:00:00Z"],
    "legal_entity": ["SCOTIA_TORONTO"],
    "direction": ["INBOUND"],
    "source_currency": ["USD"],
    "source_amount": [5000000.00] # Worth +$5.0M USD
}
pd.DataFrame(day_june04).to_parquet("data_feeds/daily_transactions_20260604.parquet", index=False)
print("✅ Generated: ./data_feeds/daily_transactions_20260604.parquet (Today's Live Run)")

print("\n🎉 Setup complete! You now have the perfect historical matrix for June 4th.")