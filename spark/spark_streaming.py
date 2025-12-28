import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from logger_config import setup_logger

logger = setup_logger(__name__)

# CONFIG
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
MONGO_URI = os.getenv("MONGO_URI", "mongodb://mongo:27017")

logger.info("Starting Weather Streaming Pipeline..")

# Creating a spark session
spark = SparkSession.builder \
    .appName("WeatherPipeline") \
    .config("spark.mongodb.write.connection.uri", f"{MONGO_URI}/weather_db") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

logger.info("Spark Session Created")

# Weather data schema
weather_schema = StructType([
    StructField("city", StringType(), True),
    StructField("temperature", DoubleType(), True),
    StructField("windspeed", DoubleType(), True),
    StructField("weathercode", IntegerType(), True),
    StructField("event_time", StringType(), True)
]) 

"""Layer 1: Read from raw weather logic"""

raw_stream = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
    .option("subscribe", "raw-weather") \
    .option("startingOffset", "latest") \
    .load()

# parse JSON
parsed_stream = raw_stream \
    .select(
        col("value").cast("string").alias("json_data"),
        col("timestamp").alias("kafka_timestamp")
    ) \
    .select(
        from_json(col("json_data"), weather_schema).alias("data"),
        col("kafka_timestamp")
    ) \
    .select("data.*", "kafka_timestamp")

logger.info("JSON Parsing Configured..")


"""Layer 2: Data Quality Validation"""

logger.info("Setting Up Data Validation")

# Add validation flag to all records
validation_condition = (
    (col("city").isNotNull()) &
    (col("temperature").isNotNull()) &
    (col("temperature").between(-50, 60)) &
    (col("windspeed").isNotNull()) &
    (col("windspeed") >= 0) &
    (col("weathercode").isNotNull())
)

# Valid data
valid_stream = parsed_stream.filter(validation_condition)

# Invalid data for DLQ - filter for records that DON'T meet validation
invalid_stream = parsed_stream.filter(~validation_condition) \
    .withColumn("error_reason", lit("Failed validation")) \
    .withColumn("error_time", current_timestamp())

logger.info("Writing Invalid Data to weather-dlq")

dlq_query = invalid_stream \
    .select(to_json(struct("*")).alias("value")) \
    .writeStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
    .option("topic", "weather-dlq") \
    .option("checkpointLocation", "/checkpoints/dlq") \
    .start()

# Write invalid data to MongoDB
def write_dlq_to_mongodb(batch_df, batch_id):
    if batch_df.count() > 0:
        logger.info(f"Writing {batch_df.count()} invalid records to mongoDB")
        batch_df.write \
        .format("mongodb") \
        .mode("append") \
        .option("connection.uri", MONGO_URI) \
        .option("database", "weather_db") \
        .option("collection", "weather_dlq") \
        .save()

dlq_mongodb_query = invalid_stream \
    .writeStream \
    .foreachBatch(write_dlq_to_mongodb) \
    .option("checkpointLocation", "/checkpoints/dlq-mongo") \
    .start()

# write valid data to clean-weather topic
logger.info("Writing valid data to clean-weather")

clean_querry = valid_stream \
    .select(
        col("city").alias("key"),
        to_json(struct("*")).alias("value")
    ) \
    .writeStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
    .option("topic", "clean-weather") \
    .option("checkpointLocation", "/checkpoints/clean-weather") \
    .start()

"""Layer 3: Business Logic Processing"""
logger.info("Reading from clean-weather for processing")

clean_stream = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
    .option("subscribe", "clean-weather") \
    .option("startingOffset", "latest") \
    .load() \
    .select(col("value").cast("string").alias("json_data")) \
    .select(from_json(col("json_data"), weather_schema).alias("data")) \
    .select("data.*")

# convert event_time to timestamp
clean_with_ts = clean_stream \
    .withColumn("event_ts", to_timestamp(col("event_time")))

""" OUTPUT 1: Latest Weather"""
logger.info("Setting up latest weather updates")
latest_weather = clean_with_ts \
    .withColumn("updated_at", current_timestamp())

def write_latest_to_mongo(batch_df, batch_id):
    if batch_df.count() > 0:
        logger.info(f"Writing {batch_df.count()} records to latest_weather")
        batch_df.write \
            .format("mongodb") \
            .mode("append") \
            .option("connection.uri", MONGO_URI) \
            .option("database", "weather_db") \
            .option("collection", "latest_weather") \
            .save()

latest_query = latest_weather \
    .writeStream \
    .foreachBatch(write_latest_to_mongo) \
    .option("checkpointLocation", "/checkpoints/latest-weather") \
    .start()



""" OUTPUT 2: Windowed Aggregations
"""
logger.info("Setting up windowed aggregations")

windowed_agg = clean_with_ts \
    .withWatermark("event_ts", "10 minutes") \
    .groupBy(
        window(col("event_ts"), "5 minutes"),
        col("city")
    ) \
    .agg(
        avg("temperature").alias("avg_temperature"),
        max("temperature").alias("max_temperature"),
        min("temperature").alias("min_temperature"),
        avg("windspeed").alias("avg_windspeed"),
        count("*").alias("record_count")
    ) \
    .select(
        col("city"),
        col("window.start").alias("window_start"),
        col("window.end").alias("window_end"),
        col("avg_temperature"),
        col("max_temperature"),
        col("min_temperature"),
        col("avg_windspeed"),
        col("record_count")
    )

def write_aggregates_to_mongo(batch_df, batch_id):
    if batch_df.count() > 0:
        logger.info(f"Writing {batch_df.count()} aggregates to MongoDB")
        batch_df.write \
            .format("mongodb") \
            .mode("append") \
            .option("connection.uri", MONGO_URI) \
            .option("database", "weather_db") \
            .option("collection", "weather_aggregates") \
            .save()

agg_query = windowed_agg \
    .writeStream \
    .foreachBatch(write_aggregates_to_mongo) \
    .option("checkpointLocation", "/checkpoints/aggregates") \
    .start()

# 
""" OUTPUT 3: Anomaly Detection"""

logger.info("Setting up anomaly detection")

alerts = clean_with_ts.filter(
    (col("temperature") > 40) | (col("temperature") < 5)
).withColumn(
    "alert_type",
    when(col("temperature") > 40, "extreme_heat")
    .otherwise("extreme_cold")
).withColumn(
    "detected_at", current_timestamp()
).withColumn(
    "resolved", lit(False)
).select(
    "city", "temperature", "alert_type", "detected_at", "resolved"
)

# Write alerts to Kafka
alerts_kafka_query = alerts \
    .selectExpr("city as key", "to_json(struct(*)) AS value") \
    .writeStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
    .option("topic", "weather-alerts") \
    .option("checkpointLocation", "/checkpoints/alerts-kafka") \
    .start()

# Write alerts to MongoDB
def write_alerts_to_mongo(batch_df, batch_id):
    if batch_df.count() > 0:
        logger.info(f"ALERT: {batch_df.count()} anomalies detected!")
        batch_df.write \
            .format("mongodb") \
            .mode("append") \
            .option("connection.uri", MONGO_URI) \
            .option("database", "weather_db") \
            .option("collection", "weather_alerts") \
            .save()

alerts_mongo_query = alerts \
    .writeStream \
    .foreachBatch(write_alerts_to_mongo) \
    .option("checkpointLocation", "/checkpoints/alerts-mongo") \
    .start()


# Wait for termination

logger.info("All streaming queries started!")
logger.info("Pipeline running...")

spark.streams.awaitAnyTermination()








