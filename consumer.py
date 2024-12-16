from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lag, avg, abs, from_json, window, unix_timestamp
from pyspark.sql.window import Window
from pyspark.sql.types import StructType, StructField, StringType, FloatType, LongType

spark = SparkSession.builder \
    .appName("Stock-data-detect-the-anomaly") \
    .config("spark.log.level", "ERROR") \
    .getOrCreate()

spark.conf.set("spark.master", "local[*]")

# Schema for incoming data
schema = StructType([
    StructField("timestamp", StringType(), True),
    StructField("open", FloatType(), True),
    StructField("high", FloatType(), True),
    StructField("low", FloatType(), True),
    StructField("close", FloatType(), True),
    StructField("volume", LongType(), True)
])

df = spark \
    .readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "oppe-topic") \
    .load()


lines = df.selectExpr("timestamp", "CAST(value AS STRING)")


lines = lines.select(
    "timestamp",
    from_json(col("value"), schema).alias("stock")
)

stocks = lines.select(
    "timestamp",
    col("stock.open"),
    col("stock.high"),
    col("stock.low"),
    col("stock.close"),
    col("stock.volume")
)

stocks = stocks.withColumn("timestamp", unix_timestamp(col("timestamp"), "yyyy-MM-dd HH:mm:ss").cast("timestamp"))

# sorts the timestamp
windowSpec = Window.orderBy("timestamp", "10 seconds")


# checking for anomaly
stocks_with_anomalies = stocks.withColumn(
    "prev_close",lag(col("close")).over(Window.orderBy("timestamp"))
)

stocks_with_anomalies = stocks_with_anomalies.withColumn(
    "price_deviation",
    (col("close") - col("prev_close")) / col("prev_close") * 100
)

time_window_spec = window("timestamp", "10 seconds")

stocks_with_anomalies = stocks_with_anomalies.withColumn(
    "avg_volume", avg(col("volume")).over(windowSpec)
)

stocks_with_anomalies = stocks_with_anomalies.withColumn(
    "volume_deviation", col("volume") / col("avg_volume")
)

anomalies = stocks_with_anomalies.filter(
    (col("price_deviation").isNotNull() & (abs(col("price_deviation")) > 0.5)) |
    (col("volume_deviation").isNotNull() & (col("volume_deviation") > 1.02))
)

query = anomalies \
    .writeStream \
    .outputMode("append") \
    .format("console") \
    .option("truncate", "false") \
    .start()

query.awaitTermination()

spark.stop()