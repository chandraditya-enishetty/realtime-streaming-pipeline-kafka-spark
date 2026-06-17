#!/usr/bin/env bash
# submit_spark_job.sh
# Submits the streaming job to the Spark master container.
# Run from the project root: bash submit_spark_job.sh

echo "Submitting Spark Structured Streaming job..."

docker exec spark-master spark-submit \
  --master spark://spark-master:7077 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.postgresql:postgresql:42.7.1 \
  --conf spark.sql.shuffle.partitions=4 \
  --conf spark.streaming.stopGracefullyOnShutdown=true \
  /opt/spark_jobs/streaming_job.py
