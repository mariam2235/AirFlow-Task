from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, concat_ws
from pyspark.sql.types import StructType, StructField, StringType, ArrayType, DoubleType, LongType

schema = StructType([
    StructField("flight_id", StringType()),
    StructField("origin", ArrayType(DoubleType())),
    StructField("destination", ArrayType(DoubleType())),
    StructField("status", StringType()),
    StructField("departure_time", LongType()),
    StructField("arrival_time", LongType())
])

spark = SparkSession.builder \
    .appName("flights_stream") \
    .getOrCreate()

df = spark.readStream.format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("subscribe", "flights") \
    .option("startingOffsets", "earliest") \
    .load()

json_df = df.selectExpr("CAST(value AS STRING) as json_str") \
    .select(from_json(col("json_str"), schema).alias("data")) \
    .select("data.*")

out = json_df.selectExpr(
    "flight_id",
    "concat_ws(',', origin) as origin_str",
    "concat_ws(',', destination) as destination_str",
    "status",
    "departure_time",
    "arrival_time"
)

def write_to_postgres(batch_df, batch_id):
    batch_df.write \
        .format("jdbc") \
        .option("url", "jdbc:postgresql://postgres:5432/flights_project") \
        .option("dbtable", "flights") \
        .option("user", "admin") \
        .option("password", "admin") \
        .option("driver", "org.postgresql.Driver") \
        .mode("append") \
        .save()

query = out.writeStream \
    .foreachBatch(write_to_postgres) \
    .outputMode("append") \
    .start()

query.awaitTermination(30)
query.stop()
spark.stop()
