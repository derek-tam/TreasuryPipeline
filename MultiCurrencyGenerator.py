import os
import pandas as pd

# Ensure the target directory exists
os.makedirs("./data_feeds", exist_ok=True)

# =====================================================================
# GENERATE FX CROSS-RATES REFERENCE MATRIX ONLY
# =====================================================================
# This lookup table simulates daily FX closing rates normalized to USD
fx_data = {
    "currency": ["USD", "CAD", "EUR"],
    "to_usd_rate": [1.00, 0.73, 1.08]  # Conversion multipliers to USD
}

fx_df = pd.DataFrame(fx_data)

# Save FX rates as a reference Parquet file
fx_df.to_parquet("./data_feeds/fx_rates_20260604.parquet", index=False)

print("✅ Successfully generated fx_rates_20260604.parquet")