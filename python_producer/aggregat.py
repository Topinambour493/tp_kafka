# weather_alerts_streaming.py

from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, to_timestamp, when, explode, lit, avg, min, max, count, window, struct, to_json, array
from pyspark.sql.types import StructType, StructField, DoubleType, StringType, IntegerType

# ---------------------------
# 1. Création de la session Spark
# ---------------------------
spark = SparkSession.builder \
    .appName("WeatherAlertsStreaming") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1") \
    .getOrCreate()


spark.sparkContext.setLogLevel("WARN")

# ---------------------------
# 2. Schéma minimal pour le JSON
# ---------------------------
schema = StructType([
    StructField("current_weather", StructType([
        StructField("time", StringType(), True),
        StructField("temperature", DoubleType(), True),
        StructField("windspeed", DoubleType(), True)
    ]), True),
    StructField("wind_alert_level", StringType(), True),
    StructField("heat_alert_level", StringType(), True),
    StructField("latitude", DoubleType(), True),
    StructField("longitude", DoubleType(), True),
    StructField("timezone", StringType(), True)
])

# ---------------------------
# 3. Lecture du flux Kafka
# ---------------------------
df_raw = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "weather_transformed") \
    .option("startingOffsets", "earliest") \
    .load()

# ---------------------------
# 4. Parsing JSON
# ---------------------------
df = df_raw.selectExpr("CAST(value AS STRING) as json") \
    .select(from_json(col("json"), schema).alias("data")) \
    .select("data.*")

# Conversion en timestamp
df = df.withColumn("event_time", to_timestamp(col("current_weather.time"), "yyyy-MM-dd'T'HH:mm"))

# ---------------------------
# 5. Transformation des alertes en colonne unique
# ---------------------------
df_alerts = df.select(
    "event_time",
    "current_weather.temperature",
    array(
        when(col("wind_alert_level") != "level_0", lit("wind_alert_level")),
        when(col("heat_alert_level") != "level_0", lit("heat_alert_level"))
    ).alias("alert_array"),
    "timezone"
).withColumn("alert_type", explode("alert_array")) \
 .where(col("alert_type").isNotNull())

# ---------------------------
# 6. Agrégations avec sliding window
# ---------------------------
agg = df_alerts \
    .withWatermark("event_time", "5 minutes") \
    .groupBy(
        window(col("event_time"), "5 minutes", "1 minute"),
        col("alert_type"),
        col("timezone")
    ) \
    .agg(
        count("*").alias("nb_alertes"),
        avg("temperature").alias("temp_moyenne"),
        min("temperature").alias("temp_min"),
        max("temperature").alias("temp_max")
    )

# ---------------------------
# 7. Préparation pour Kafka
# ---------------------------
agg_for_kafka = agg.select(
    col("timezone").alias("key"),
    to_json(struct("window", "alert_type", "nb_alertes", "temp_moyenne", "temp_min", "temp_max")).alias("value")
)

# ---------------------------
# 8. Écriture dans Kafka
# ---------------------------
query = agg_for_kafka.writeStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("topic", "weather_alerts_aggregated") \
    .option("checkpointLocation", "/tmp/spark-checkpoints") \
    .outputMode("update") \
    .start()

query.awaitTermination()
