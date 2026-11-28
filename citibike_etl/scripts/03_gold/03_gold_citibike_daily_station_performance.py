import sys
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.getOrCreate()

catalog = sys.argv[1]

df = spark.read.table(f"{catalog}.02_silver.jc_citibike")

df = df.groupBy("trip_start_date", "start_station_name").agg(
    F.round(F.avg("trip_duration_mins"), 2).alias("avg_trip_duration_mins"),
    F.count("ride_id").alias("total_trips"),
)

(
    df.write
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{catalog}.03_gold.daily_station_performance")
)
