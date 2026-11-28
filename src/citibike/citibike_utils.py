from pyspark.sql import functions as F


def get_trip_duration_mins(spark, df, start_col, end_col, output_col):
    """
    Calculate the trip duration in minutes based on the start and end time columns.

    Parameters:
    spark (SparkSession): The Spark session object.
    df (DataFrame): The input DataFrame containing the trip data.
    start_col (str): The name of the column containing the trip start time.
    end_col (str): The name of the column containing the trip end time.
    output_col (str): The name of the output column to store the trip duration in minutes.

    Returns:
    DataFrame: A new DataFrame with an additional column for trip duration in minutes.
    """
    return df.withColumn(output_col, (F.unix_timestamp(F.col(end_col)) - F.unix_timestamp(F.col(start_col))) / 60)