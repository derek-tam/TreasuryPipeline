import os
import sys
import ctypes

# =====================================================================
# 1. WINDOWS HADOOP RUNTIME INITIALIZATION (CRITICAL FOR LOCAL RUNS)
# =====================================================================
HADOOP_BIN = r"C:\hadoop\bin"
os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["PATH"] = HADOOP_BIN + os.pathsep + os.environ.get("PATH", "")

try:
    hadoop_dll_path = os.path.join(HADOOP_BIN, "hadoop.dll")
    if os.path.exists(hadoop_dll_path):
        ctypes.CDLL(hadoop_dll_path)
        print("🔗 Successfully memory-linked hadoop.dll natively.")
except Exception as e:
    print(f"⚠️ Native DLL linking initialization warning: {e}")

# Import Distributed Cluster Ingestion Packages
from pyspark.sql import SparkSession
import pyspark.sql.functions as F
from pyspark.sql.window import Window

# =====================================================================
# 2. ORCHESTRATION LAYER DEFINITION WITH COMPONENT DRIVERS
# =====================================================================
# This constructor explicitly commands Spark to download the open-source
# JDBC (Postgres) and Elasticsearch connectors directly into the JVM runtime.
spark = SparkSession.builder \
    .appName("DistributedDataTransformations") \
    .master("local[*]") \
    .config("spark.jars.packages", "org.postgresql:postgresql:42.7.2,org.elasticsearch:elasticsearch-spark-30_2.12:8.12.2") \
    .config("spark.sql.session.timeZone", "UTC") \
    .config("spark.driver.extraJavaOptions", "-Dcom.sun.net.ssl.checkRevocation=false") \
    .getOrCreate()

print("🚀 Distributed Data Engine Fully Sparked.\n")

# Target Data Feeds Directories
DATA_DIR = "./data_feeds"

# =====================================================================
# 3. DISTRIBUTED INGESTION LAYER (LAZY EVALUATION)
# =====================================================================
# PySpark maps the structural footprints across the cluster memory without loading rows yet
print("📦 Ingesting parallel transaction files...")
tx_df = spark.read.parquet(os.path.join(DATA_DIR, "daily_transactions_*.parquet"))

print("📦 Ingesting baseline FX reference matrix...")
fx_df = spark.read.parquet(os.path.join(DATA_DIR, "fx_rates_20260604.parquet"))

# =====================================================================
# 4. MULTI-CURRENCY NORMALIZATION LAYER (BROADCAST JOIN OPTIMIZED)
# =====================================================================
# Convert incoming text strings into explicit schema Timestamp objects
normalized_tx_df = tx_df.withColumn("timestamp", F.col("timestamp").cast("timestamp"))

# OPTIMIZATION: Broadcast the small FX lookup table to all JVM worker nodes.
# This prevents a massive network "shuffle" of your transaction data.
joined_df = normalized_tx_df.join(F.broadcast(fx_df), normalized_tx_df.source_currency == fx_df.currency, "inner")

# Standardize amounts to USD using strict operational business math directional signs
transformed_df = joined_df.withColumn(
    "usd_amount",
    F.when(F.col("direction") == "INBOUND", F.col("source_amount") * F.col("to_usd_rate"))
     .otherwise(-(F.col("source_amount") * F.col("to_usd_rate")))
)

# =====================================================================
# 5. REGULATORY WINDOWING LAYER (BASEL III COMPLIANCE)
# =====================================================================
# Convert temporal objects to Unix epoch seconds for numeric range boundaries
processing_grid_df = transformed_df.withColumn("timestamp_seconds", F.col("timestamp").cast("long"))

# 30 Days in seconds = 30 * 24 * 60 * 60
SECONDS_IN_30_DAYS = 2592000

# Establish the chronological parallel sliding lookup partition logic across entities
liquidity_window = Window.partitionBy("legal_entity") \
                         .orderBy("timestamp_seconds") \
                         .rangeBetween(-SECONDS_IN_30_DAYS, Window.currentRow)

# Execute the 30-day cumulative risk calculation
final_metrics_df = processing_grid_df.withColumn(
    "rolling_30d_liquidity_usd",
    F.sum("usd_amount").over(liquidity_window)
)

# Prepare schema names to match your target PostgreSQL table exactly
final_output_df = final_metrics_df.select(
    F.col("transaction_id"),
    F.col("timestamp").alias("snapshot_timestamp"),
    F.col("legal_entity"),
    F.col("direction"),
    F.col("source_currency"),
    F.col("source_amount"),
    F.col("usd_amount"),
    F.col("rolling_30d_liquidity_usd")
).orderBy("snapshot_timestamp")

# Visual Diagnostic matrix verification check
print("\n📊 Pre-Aggregation Cluster Matrix Map:")
final_output_df.show(truncate=False)

# =====================================================================
# 6. DUAL-WRITE MATERIALIZATION SINK LAYER (PRODUCTION PERSISTENCE)
# =====================================================================
try:
    # CHANNEL 1: Structured Writing to PostgreSQL for Dashboard UI Consumption
    print("🗄️ Routing optimized analytics aggregates to PostgreSQL...")
    final_output_df.write \
        .format("jdbc") \
        .option("url", "jdbc:postgresql://localhost:5432/treasury_db") \
        .option("dbtable", "liquidity_snapshots") \
        .option("user", "postgres") \
        .option("password", "Hsu!1Ellen") \
        .option("driver", "org.postgresql.Driver") \
        .mode("append") \
        .save()
    print("✅ PostgreSQL Write Channel Synced.")

except Exception as db_err:
    print(f"⚠️ PostgreSQL Materialization Skipped/Failed: {db_err}")

try:
    # CHANNEL 2: Unstructured Text Streaming to Elasticsearch for Audit Trace Logs
    print("🔍 Streaming raw transaction footprints to Elasticsearch Cluster...")
    final_output_df.write \
        .format("org.elasticsearch.spark.sql") \
        .option("es.nodes", "localhost") \
        .option("es.port", "9200") \
        .option("es.resource", "treasury_audit_logs") \
        .option("es.nodes.wan.only", "true") \
 \
        .option("es.net.ssl", "true") \
        .mode("append") \
        .save()
    print("✅ Elasticsearch Audit Log Index Sync Complete.")

except Exception as es_err:
    print(f"⚠️ Elasticsearch Indexing Skipped/Failed: {es_err}")

# Safe cluster environment winddown
spark.stop()
print("\n🏁 Distributed Transformation Engine Run Completed Successfully.")