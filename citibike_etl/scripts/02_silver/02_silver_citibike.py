from pyspark.sql import SparkSession, functions as F
from citibike.citibike_utils import get_trip_duration_mins
from utils.datetime_utils import timestamp_to_date_col

spark = SparkSession.builder.getOrCreate()

pipeline_id = sys.argv[1]
run_id = sys.argv[2]
task_id = sys.argv[3]
processed_timestamp = sys.argv[4]
catalog = sys.argv[5]

df = spark.read.table(f"{catalog}.01_bronze.jc_citibike")

df = get_trip_duration_mins(spark, df, "started_at", "ended_at", "trip_duration_mins")
df = timestamp_to_date_col(spark, df, "started_at", "trip_start_date")

df = df.withColumn(
    "meta_data",
    F.create_map(
        F.lit("pipeline_id"), F.lit(pipeline_id),
        F.lit("run_id"), F.lit(run_id),
        F.lit("task_id"), F.lit(task_id),
        F.lit("processed_timestamp"), F.lit(processed_timestamp),
    ),
)

df = df.select(
    "ride_id",
    "trip_start_date",
    "started_at",
    "ended_at",
    "start_station_name",
    "end_station_name",
    "trip_duration_mins",
    "meta_data",
)

(
    df.write
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{catalog}.02_silver.jc_citibike")
)
