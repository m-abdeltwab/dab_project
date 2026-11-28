import datetime
from src.utils.datetime_utils import timestamp_to_date_col


def test_timestamp_to_date_col(spark):
    # Create a DataFrame with a timestamp column
    data = [(datetime.datetime(2025, 4, 10, 10, 30, 0),)]
    schema = "ride_timestamp timestamp"
    df = spark.createDataFrame(data, schema=schema)

    # Test the function
    result_df = timestamp_to_date_col(spark, df, "ride_timestamp", "ride_date")

    # Collect the results for assertions
    row = result_df.select("ride_date").first()
    expected_date = datetime.date(2025, 4, 10)

    # Assert that the differences are as expected
    assert row["ride_date"] == expected_date
    
