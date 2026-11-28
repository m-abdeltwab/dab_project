from databricks.connect import DatabricksSession

spark = DatabricksSession.builder.getOrCreate()

spark.sql("Select 1").show()