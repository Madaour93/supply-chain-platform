"""
Spark Structured Streaming — Traitement temps réel des commandes
Lit depuis Kafka et écrit en PostgreSQL (Silver layer)
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    from_json, col, window, count, avg, when,
    to_timestamp, datediff, current_timestamp, lit
)
from pyspark.sql.types import (
    StructType, StructField, StringType,
    IntegerType, DoubleType, TimestampType
)

KAFKA_BROKERS   = "kafka:29092"
POSTGRES_URL    = "jdbc:postgresql://postgres:5432/supply_chain"
POSTGRES_PROPS  = {"user": "admin", "password": "admin", "driver": "org.postgresql.Driver"}

PACKAGES = ",".join([
    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.0",
    "org.postgresql:postgresql:42.6.0",
])

spark = SparkSession.builder \
    .appName("SupplyChainStreaming") \
    .config("spark.jars.packages", PACKAGES) \
    .config("spark.sql.shuffle.partitions", "4") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# ─── SCHÉMAS ──────────────────────────────────────────────────
order_schema = StructType([
    StructField("order_id",     StringType()),
    StructField("sku",          StringType()),
    StructField("product_name", StringType()),
    StructField("quantity",     IntegerType()),
    StructField("unit_price",   DoubleType()),
    StructField("total_amount", DoubleType()),
    StructField("status",       StringType()),
    StructField("supplier",     StringType()),
    StructField("destination",  StringType()),
    StructField("warehouse",    StringType()),
    StructField("created_at",   StringType()),
    StructField("eta",          StringType()),
])

stock_schema = StructType([
    StructField("event_id",        StringType()),
    StructField("sku",             StringType()),
    StructField("stock_level",     IntegerType()),
    StructField("warehouse",       StringType()),
    StructField("event_type",      StringType()),
    StructField("event_timestamp", StringType()),
])

# ─── LECTURE KAFKA ─────────────────────────────────────────────
def read_kafka_topic(topic: str):
    return spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BROKERS) \
        .option("subscribe", topic) \
        .option("startingOffsets", "latest") \
        .option("failOnDataLoss", "false") \
        .load()

# ─── STREAM: ORDERS ────────────────────────────────────────────
raw_orders = read_kafka_topic("orders")

orders_df = raw_orders.select(
    from_json(col("value").cast("string"), order_schema).alias("d")
).select("d.*") \
 .withColumn("created_at", to_timestamp("created_at")) \
 .withColumn("eta",        to_timestamp("eta")) \
 .withColumn("is_delayed",
    when(col("status") == "delayed", True).otherwise(False)
 ) \
 .withColumn("delay_days",
    when(
        col("status") == "delayed",
        datediff(current_timestamp(), col("eta"))
    ).otherwise(0)
 )

# Agrégation: retards par fournisseur sur fenêtre glissante 5 min
delayed_agg = orders_df \
    .filter(col("status") == "delayed") \
    .groupBy(
        window(col("created_at"), "5 minutes", "1 minute"),
        col("supplier")
    ) \
    .agg(count("*").alias("delayed_count"))

# ─── STREAM: STOCK ─────────────────────────────────────────────
raw_stock = read_kafka_topic("stock_events")

stock_df = raw_stock.select(
    from_json(col("value").cast("string"), stock_schema).alias("d")
).select("d.*") \
 .withColumn("event_timestamp", to_timestamp("event_timestamp")) \
 .withColumn("is_low_stock",
    when(col("stock_level") < 20, True).otherwise(False)
 ) \
 .withColumn("is_out_of_stock",
    when(col("stock_level") == 0, True).otherwise(False)
 )

# ─── WRITERS ───────────────────────────────────────────────────
def write_orders_to_silver(batch_df, batch_id):
    if batch_df.isEmpty():
        return
    batch_df.select(
        "order_id", "sku", "product_name", "quantity", "unit_price",
        "total_amount", "status", "supplier", "destination", "warehouse",
        "is_delayed", "delay_days", "created_at", "eta"
    ).write \
     .format("jdbc") \
     .option("url", POSTGRES_URL) \
     .option("dbtable", "silver.orders") \
     .options(**POSTGRES_PROPS) \
     .mode("append") \
     .save()
    print(f"[orders] Batch {batch_id}: {batch_df.count()} lignes écrites → silver.orders")

def write_delayed_to_silver(batch_df, batch_id):
    if batch_df.isEmpty():
        return
    batch_df.select(
        col("window.start").alias("window_start"),
        col("window.end").alias("window_end"),
        col("supplier"),
        col("delayed_count")
    ).write \
     .format("jdbc") \
     .option("url", POSTGRES_URL) \
     .option("dbtable", "silver.delayed_orders") \
     .options(**POSTGRES_PROPS) \
     .mode("append") \
     .save()

def write_stock_to_silver(batch_df, batch_id):
    if batch_df.isEmpty():
        return
    batch_df.select(
        "sku", "warehouse", "stock_level",
        "is_low_stock", "is_out_of_stock",
        col("event_timestamp").alias("recorded_at")
    ).write \
     .format("jdbc") \
     .option("url", POSTGRES_URL) \
     .option("dbtable", "silver.stock_levels") \
     .options(**POSTGRES_PROPS) \
     .mode("append") \
     .save()

# ─── DÉMARRAGE DES STREAMS ─────────────────────────────────────
q1 = orders_df.writeStream \
    .foreachBatch(write_orders_to_silver) \
    .outputMode("append") \
    .option("checkpointLocation", "/tmp/checkpoints/orders") \
    .trigger(processingTime="10 seconds") \
    .start()

q2 = delayed_agg.writeStream \
    .foreachBatch(write_delayed_to_silver) \
    .outputMode("update") \
    .option("checkpointLocation", "/tmp/checkpoints/delayed") \
    .trigger(processingTime="30 seconds") \
    .start()

q3 = stock_df.writeStream \
    .foreachBatch(write_stock_to_silver) \
    .outputMode("append") \
    .option("checkpointLocation", "/tmp/checkpoints/stock") \
    .trigger(processingTime="10 seconds") \
    .start()

print("✅ 3 streams Spark actifs — en attente d'événements Kafka...")
spark.streams.awaitAnyTermination()
