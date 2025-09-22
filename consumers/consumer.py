from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, to_timestamp, window, expr, count, when
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, BooleanType, TimestampType

spark = SparkSession.builder \
    .appName("kafka-spark-streaming-example") \
    .config("spark.sql.shuffle.partitions", "3") \
    .getOrCreate()

# --- Schemas
tx_schema = StructType([
    StructField("transaction_id", StringType()),
    StructField("user_id", StringType()),
    StructField("amount", DoubleType()),
    StructField("merchant", StringType()),
    StructField("currency", StringType()),
    StructField("timestamp", StringType()),  # parse later
    StructField("is_fraud", BooleanType())
])

ua_schema = StructType([
    StructField("event_id", StringType()),
    StructField("user_id", StringType()),
    StructField("event_type", StringType()),
    StructField("device", StringType()),
    StructField("browser", StringType()),
    StructField("timestamp", StringType())
])

bootstrap_servers = "kafka:9092"
transactions_topic = "transactions"
user_activity_topic = "user_activity"

# --- Read transactions stream
raw_tx = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", bootstrap_servers) \
    .option("subscribe", transactions_topic) \
    .option("startingOffsets", "earliest") \
    .load()

tx_parsed = raw_tx.selectExpr("CAST(value AS STRING) AS json_str") \
    .select(from_json(col("json_str"), tx_schema).alias("data")) \
    .select(
        col("data.transaction_id").alias("transaction_id"),
        col("data.user_id").alias("user_id"),
        col("data.amount").alias("amount"),
        col("data.merchant").alias("merchant"),
        col("data.currency").alias("currency"),
        to_timestamp(col("data.timestamp")).alias("timestamp"),
        col("data.is_fraud").alias("is_fraud")
    )

# add watermark on transactions
tx_with_wm = tx_parsed.withWatermark("timestamp", "10 minutes")

# --- Fraud detection: business rules:
#  amount > 1000 OR merchant == 'Amazon' OR is_fraud == true
fraud_df = tx_with_wm.filter(
    (col("amount") > 1000) | (col("merchant") == "Amazon") | (col("is_fraud") == True)
).select("transaction_id","user_id","amount","merchant","timestamp","is_fraud")

# --- Write fraud to parquet using foreachBatch (append)
def write_fraud_batch(df, epoch_id):
    if df.rdd.isEmpty():
        return
    df.write.mode("append").parquet("output/fraud_parquet")

fraud_query = fraud_df.writeStream \
    .outputMode("append") \
    .foreachBatch(write_fraud_batch) \
    .start()

# Console sink for fraud (debug)
fraud_console = fraud_df.writeStream \
    .format("console") \
    .option("truncate", False) \
    .start()

# --- Read user_activity stream
raw_ua = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", bootstrap_servers) \
    .option("subscribe", user_activity_topic) \
    .option("startingOffsets", "earliest") \
    .load()

ua_parsed = raw_ua.selectExpr("CAST(value AS STRING) AS json_str") \
    .select(from_json(col("json_str"), ua_schema).alias("data")) \
    .select(
        col("data.event_id").alias("event_id"),
        col("data.user_id").alias("user_id"),
        col("data.event_type").alias("event_type"),
        col("data.device").alias("device"),
        col("data.browser").alias("browser"),
        to_timestamp(col("data.timestamp")).alias("timestamp")
    )

# deduplicate by event_id (optional)
ua_dedup = ua_parsed.dropDuplicates(["event_id"])

# watermark on activity
ua_with_wm = ua_dedup.withWatermark("timestamp", "10 minutes")

# --- Sliding window aggregation: count events per user in 10-minute windows (sliding)
# window duration 10 minutes, slide duration 1 minute (adjustable)
events_agg = ua_with_wm.groupBy(
    col("user_id"),
    window(col("timestamp"), "10 minutes", "1 minute"),
    col("event_type")
).agg(count("*").alias("event_count"))

# flatten window cols
events_agg_flat = events_agg.select(
    col("user_id"),
    col("event_type"),
    col("event_count"),
    col("window.start").alias("window_start"),
    col("window.end").alias("window_end")
)

# write aggregates to parquet via foreachBatch
def write_agg_batch(df, epoch_id):
    if df.rdd.isEmpty():
        return
    df.write.mode("append").parquet("output/user_activity_aggregates")

agg_query = events_agg_flat.writeStream \
    .outputMode("append") \
    .foreachBatch(write_agg_batch) \
    .start()

# console sink for aggregates for debug
agg_console = events_agg_flat.writeStream \
    .format("console") \
    .option("truncate", False) \
    .start()

# --- Join transactions and activity streams (time-range join ±5 minutes)
# We'll use streaming join with watermarks. Need to have watermarks and use range condition.
# Approach: rename timestamps for clarity
tx_for_join = tx_with_wm.select(
    col("transaction_id"),
    col("user_id").alias("tx_user_id"),
    col("amount"),
    col("merchant"),
    col("timestamp").alias("tx_ts"),
    col("is_fraud")
)

ua_for_join = ua_with_wm.select(
    col("event_id"),
    col("user_id").alias("ua_user_id"),
    col("event_type"),
    col("timestamp").alias("ua_ts")
)

# join condition: user_id equal AND ua_ts between tx_ts - 5min and tx_ts + 5min
join_condition = [
    tx_for_join.tx_user_id == ua_for_join.ua_user_id,
    ua_for_join.ua_ts.between(expr("tx_ts - interval 5 minutes"), expr("tx_ts + interval 5 minutes"))
]

joined = tx_for_join.join(ua_for_join, on=join_condition, how="inner") \
    .select(
        col("transaction_id"),
        col("tx_user_id").alias("user_id"),
        col("amount"),
        col("merchant"),
        col("tx_ts"),
        col("is_fraud"),
        col("event_id"),
        col("event_type"),
        col("ua_ts").alias("event_ts")
    )

# write joined results to parquet with foreachBatch
def write_join_batch(df, epoch_id):
    if df.rdd.isEmpty():
        return
    df.write.mode("append").parquet("output/joined_tx_activity")

joined_query = joined.writeStream \
    .outputMode("append") \
    .foreachBatch(write_join_batch) \
    .start()

# console sink for joined (debug)
joined_console = joined.writeStream \
    .format("console") \
    .option("truncate", False) \
    .start()

# --- Await termination
spark.streams.awaitAnyTermination()