from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, expr
from pyspark.sql.types import *

spark = SparkSession.builder.appName("AlertConsumer").getOrCreate()

schema = StructType([
    StructField("timestamp", StringType()),
    StructField("symbol", StringType()),
    StructField("open", StringType()),
    StructField("high", StringType()),
    StructField("low", StringType()),
    StructField("close", StringType()),
    StructField("volume", StringType())
])  # same as above

df = spark.readStream.format("kafka").option("kafka.bootstrap.servers", "localhost:9092").option("subscribe", "stockdata").load()
parsed = df.selectExpr("CAST(value AS STRING)").select(from_json(col("value"), schema).alias("data")).select("data.*")

alerts = parsed.withColumn("close", col("close").cast("float")).filter(col("close") > 180)
formatted = alerts.selectExpr("to_json(named_struct('timestamp', timestamp, 'symbol', symbol, 'alert', concat('Price spike: ', close))) as value")

#formatted.writeStream.format("kafka").option("kafka.bootstrap.servers", "localhost:9092").option("topic", "alerts").start().awaitTermination()
formatted.writeStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("topic", "alerts") \
    .option("checkpointLocation", "/tmp/spark-alerts-checkpoint") \
    .start() \
    .awaitTermination()


