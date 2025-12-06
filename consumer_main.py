from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import *
import mysql.connector

spark = SparkSession.builder.appName("MainConsumer").getOrCreate()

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

def save(batch_df, _):
    db = mysql.connector.connect(host="localhost", user="root", password="root", database="stockdata")
    cur = db.cursor()
    for row in batch_df.collect():
        cur.execute("INSERT INTO stock_prices VALUES (%s,%s,%s,%s,%s,%s,%s)",
                    (row.timestamp, row.symbol, row.open, row.high, row.low, row.close, row.volume))
    db.commit()
    db.close()

parsed.writeStream.foreachBatch(save).start().awaitTermination()

