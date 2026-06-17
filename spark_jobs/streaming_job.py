"""
spark_jobs/streaming_job.py — PySpark Structured Streaming Consumer
====================================================================
Reads order events from Kafka topic → parses JSON → writes to PostgreSQL.
Runs as a continuous streaming job with micro-batch processing.

Run inside the spark-master container:
    docker exec -it spark-master spark-submit \
        --master spark://spark-master:7077 \
        --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.postgresql:postgresql:42.7.1 \
        /opt/spark_jobs/streaming_job.py
"""

import os
import logging
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, to_timestamp, current_timestamp,
    round as spark_round, sum as spark_sum,
    count, avg, max as spark_max,
)
from pyspark.sql.types import (
    StructType, StructField,
    StringType, IntegerType, DoubleType, TimestampType,
)

logging.basicConfig(level=logging.INFO)
log = logging.getLogger(__name__)

# ── Configuration ──────────────────────────────────────────────────────────
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:29092")
KAFKA_TOPIC     = os.getenv("KAFKA_TOPIC",     "orders_topic")
PG_URL          = os.getenv("PG_URL",          "jdbc:postgresql://postgres:5432/orders_db")
PG_USER         = os.getenv("PG_USER",         "streaming")
PG_PASSWORD     = os.getenv("PG_PASSWORD",     "streaming123")
CHECKPOINT_DIR  = os.getenv("CHECKPOINT_DIR",  "/tmp/spark_checkpoints")

# ── Schema definition ──────────────────────────────────────────────────────
ORDER_SCHEMA = StructType([
    StructField("order_id",        StringType(),  True),
    StructField("customer_id",     StringType(),  True),
    StructField("product",         StringType(),  True),
    StructField("category",        StringType(),  True),
    StructField("quantity",        IntegerType(), True),
    StructField("unit_price",      DoubleType(),  True),
    StructField("total_amount",    DoubleType(),  True),
    StructField("payment_method",  StringType(),  True),
    StructField("country",         StringType(),  True),
    StructField("order_status",    StringType(),  True),
    StructField("event_timestamp", StringType(),  True),
])


def create_spark_session() -> SparkSession:
    return (
        SparkSession.builder
        .appName("EcommerceOrderStreaming")
        .master(f"spark://spark-master:7077")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.streaming.stopGracefullyOnShutdown", "true")
        .config("spark.sql.streaming.checkpointLocation", CHECKPOINT_DIR)
        .getOrCreate()
    )


def write_to_postgres(df, table: str, mode: str = "append"):
    """Write a DataFrame to PostgreSQL using JDBC."""
    (
        df.write
        .format("jdbc")
        .option("url",      PG_URL)
        .option("dbtable",  table)
        .option("user",     PG_USER)
        .option("password", PG_PASSWORD)
        .option("driver",   "org.postgresql.Driver")
        .mode(mode)
        .save()
    )


def process_orders_batch(batch_df, batch_id: int):
    """
    Processes each micro-batch:
      1. Write raw orders to the orders table
      2. Update revenue_by_category aggregates
      3. Update revenue_by_country aggregates
    """
    if batch_df.isEmpty():
        log.info(f"Batch {batch_id}: empty — skipping")
        return

    count_val = batch_df.count()
    log.info(f"Batch {batch_id}: processing {count_val} orders")

    # 1. Write raw orders
    orders_df = batch_df.select(
        col("order_id"),
        col("customer_id"),
        col("product"),
        col("category"),
        col("quantity"),
        col("unit_price"),
        col("total_amount"),
        col("payment_method"),
        col("country"),
        col("order_status"),
        to_timestamp(col("event_timestamp")).alias("event_timestamp"),
        current_timestamp().alias("processed_at"),
    )
    write_to_postgres(orders_df, "orders")
    log.info(f"Batch {batch_id}: wrote {count_val} orders")

    # 2. Revenue by category
    cat_df = (
        batch_df
        .groupBy("category")
        .agg(
            spark_round(spark_sum("total_amount"), 2).alias("total_revenue"),
            count("order_id").alias("order_count"),
        )
        .withColumn("updated_at", current_timestamp())
    )
    write_to_postgres(cat_df, "revenue_by_category", mode="overwrite")

    # 3. Revenue by country
    country_df = (
        batch_df
        .groupBy("country")
        .agg(
            spark_round(spark_sum("total_amount"), 2).alias("total_revenue"),
            count("order_id").alias("order_count"),
        )
        .withColumn("updated_at", current_timestamp())
    )
    write_to_postgres(country_df, "revenue_by_country", mode="overwrite")

    log.info(f"Batch {batch_id}: aggregates updated ✓")


def main():
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    log.info(f"🚀 Starting Spark Structured Streaming")
    log.info(f"   Kafka: {KAFKA_BOOTSTRAP} → {KAFKA_TOPIC}")
    log.info(f"   Sink:  PostgreSQL orders_db")

    # Read stream from Kafka
    raw_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe",               KAFKA_TOPIC)
        .option("startingOffsets",         "latest")
        .option("failOnDataLoss",          "false")
        .load()
    )

    # Parse JSON payload
    orders_stream = (
        raw_stream
        .selectExpr("CAST(value AS STRING) as json_str")
        .select(from_json(col("json_str"), ORDER_SCHEMA).alias("data"))
        .select("data.*")
        .filter(col("order_id").isNotNull())
    )

    # Write stream using foreachBatch
    query = (
        orders_stream.writeStream
        .foreachBatch(process_orders_batch)
        .option("checkpointLocation", f"{CHECKPOINT_DIR}/orders")
        .trigger(processingTime="10 seconds")   # micro-batch every 10 seconds
        .start()
    )

    log.info("✅ Streaming query started. Awaiting termination...")
    query.awaitTermination()


if __name__ == "__main__":
    main()
