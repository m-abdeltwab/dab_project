import sys
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.getOrCreate()

catalog = sys.argv[1]

df = spark.read.table(f"{catalog}.02_silver.jc_citibike")

df = df.groupBy("trip_start_date").agg(
    F.round(F.max("trip_duration_mins"), 2).alias("max_trip_duration_mins"),
    F.round(F.min("trip_duration_mins"), 2).alias("min_trip_duration_mins"),
    F.round(F.avg("trip_duration_mins"), 2).alias("avg_trip_duration_mins"),
    F.count("ride_id").alias("total_trips"),
)

(
    df.write
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{catalog}.03_gold.daily_ride_summary")
)
