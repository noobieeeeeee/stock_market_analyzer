from pyspark.sql import SparkSession
from pyspark.sql.functions import window, col, from_json
from pyspark.sql.functions import min, max, avg
from pyspark.sql.types import *
import mysql.connector

spark = SparkSession.builder.appName("AggregateConsumer").getOrCreate()

schema = StructType([
    StructField("timestamp", StringType()),
    StructField("symbol", StringType()),
    StructField("open", StringType()),
    StructField("high", StringType()),
    StructField("low", StringType()),
    StructField("close", StringType()),
    StructField("volume", StringType())
])

df = spark.readStream.format("kafka").option("kafka.bootstrap.servers", "localhost:9092").option("subscribe", "stockdata").load()
parsed = df.selectExpr("CAST(value AS STRING)").select(from_json(col("value"), schema).alias("data")).select("data.*")

parsed = parsed.withColumn("timestamp", col("timestamp").cast("timestamp"))
parsed = parsed.withColumn("close", col("close").cast("float"))

#agg = parsed.groupBy(window("timestamp", "15 minutes"), "symbol") \
#    .agg({"close": "avg", "close": "max", "close": "min"}) \
#    .selectExpr("window.start as window_start", "window.end as window_end", "symbol", "avg(close) as avg_price", "max(close) as max_price", "min(close) as min_price")
agg = parsed.withWatermark("timestamp", "30 minutes").groupBy(
    window("timestamp", "15 minutes"), col("symbol")
    ).agg(
        avg("close").alias("avg_price"),
        max("close").alias("max_price"),
        min("close").alias("min_price")
    ).selectExpr(
        "window.start as window_start",
        "window.end as window_end",
        "symbol",
        "avg_price",
        "max_price",
        "min_price"
)

def save_agg(batch_df, _):
    db = mysql.connector.connect(host="localhost", user="root", password="root", database="stockdata")
    cur = db.cursor()
    for row in batch_df.collect():
        cur.execute("INSERT INTO aggregates VALUES (%s,%s,%s,%s,%s,%s)",
                    (row.window_start, row.window_end, row.symbol, row.avg_price, row.max_price, row.min_price))
    db.commit()
    db.close()

agg.writeStream.foreachBatch(save_agg).start().awaitTermination()

