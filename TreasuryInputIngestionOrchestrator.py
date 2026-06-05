import os
import sys
import ctypes

# 1. Direct path setup (Double check that your files are physically in this exact folder!)
HADOOP_BIN = r"C:\hadoop\bin"

os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["PATH"] = HADOOP_BIN + os.pathsep + os.environ.get("PATH", "")

# 2. FORCE WINDOWS TO NATIVELY LOAD THE DLL INTO THE PYTHON/JVM PROCESS
# This bypasses all Windows environment glitches completely
try:
    hadoop_dll_path = os.path.join(HADOOP_BIN, "hadoop.dll")
    if os.path.exists(hadoop_dll_path):
        ctypes.CDLL(hadoop_dll_path)
        print("🔗 Successfully memory-linked hadoop.dll natively.")
    else:
        print(f"⚠️ Warning: could not find hadoop.dll at {hadoop_dll_path}")
except Exception as e:
    print(f"⚠️ Native DLL linking failed: {e}")

# =====================================================================
# NOW START YOUR PYSPARK IMPORTS AND INITIALIZATION
# =====================================================================
from pyspark.sql import SparkSession
# ... rest of your code
from pyspark.sql import SparkSession
import pyspark.sql.functions as F
from pyspark.sql.window import Window

# 1. INITIALIZE LOCAL ORCHESTRATION LAYER
# Spins up a local Spark cluster using all available CPU cores
spark = SparkSession.builder \
    .appName("TreasuryIngestionOrchestrator") \
    .master("local[*]") \
    .config("spark.sql.session.timeZone", "UTC") \
    .getOrCreate()

print("🚀 Local PySpark Orchestration Layer Initialized Successfully.\n")

# Path to our data lake directory
DATA_DIR = "./data_feeds"

# =====================================================================
# 2. INPUT INGESTION LAYER
# =====================================================================

# Ingest all historical + today's transaction files using a wildcard string
transaction_path = os.path.join(DATA_DIR, "daily_transactions_*.parquet")
print(f"📦 Ingesting data stream from: {transaction_path}")
tx_df = spark.read.parquet(transaction_path)

# Ingest today's static FX cross-rates matrix
fx_path = os.path.join(DATA_DIR, "fx_rates_20260604.parquet")
print(f"📦 Ingesting FX reference matrix from: {fx_path}\n")
fx_df = spark.read.parquet(fx_path)


# =====================================================================
# 3. PROCESSING & MULTI-CURRENCY NORMALIZATION
# =====================================================================

# Cast timestamp string to proper TimestampType for chronological sorting
tx_df = tx_df.withColumn("timestamp", F.col("timestamp").cast("timestamp"))

# Relational Inner Join to map native currency to current USD rates
joined_df = tx_df.join(fx_df, tx_df.source_currency == fx_df.currency, "inner")

# Standardize amounts to USD and handle direction (INBOUND = +, OUTBOUND = -)
normalized_df = joined_df.withColumn(
    "usd_amount",
    F.when(
        F.col("direction") == "INBOUND",
        F.col("source_amount") * F.col("to_usd_rate")
    ).otherwise(
        -(F.col("source_amount") * F.col("to_usd_rate"))
    )
)


# =====================================================================
# 4. ORCHESTRATING THE 30-DAY ROLLING WINDOW
# =====================================================================

# Convert timestamp to unix seconds to create a numeric range-based boundary
normalized_df = normalized_df.withColumn("timestamp_seconds", F.col("timestamp").cast("long"))

# Define 30 days in seconds (30 days * 24 hours * 60 mins * 60 secs)
SECONDS_IN_30_DAYS = 30 * 24 * 60 * 60

# Define the sliding lookback window partition (by Legal Entity)
# Looks back 30 days in seconds from the current row's timestamp
liquidity_window = Window.partitionBy("legal_entity") \
                         .orderBy("timestamp_seconds") \
                         .rangeBetween(-SECONDS_IN_30_DAYS, Window.currentRow)

# Calculate the rolling cumulative balance within the 30-day stress horizon
final_metrics_df = normalized_df.withColumn(
    "rolling_30d_liquidity_usd",
    F.sum("usd_amount").over(liquidity_window)
).orderBy("timestamp")


# =====================================================================
# 5. VERIFY PIPELINE OUTPUT
# =====================================================================
print("📊 --- Pipeline Execution Output Matrix ---")
final_metrics_df.select(
    "transaction_id",
    "timestamp",
    "direction",
    "source_currency",
    "source_amount",
    "usd_amount",
    "rolling_30d_liquidity_usd"
).show(truncate=False)

# Terminate Spark Session cleanly
spark.stop()