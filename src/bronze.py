
from databricks.connect import DatabricksSession

spark = (
    DatabricksSession.builder
    .serverless()
    .profile("dbc-59f03b6d-8e4a")
    .getOrCreate()
)

bronze_df = spark.table("workspace.default.bigmart_bronze")

print("Bronze record count:", bronze_df.count())

bronze_df.describe().show()

print("Bronze verification completed!")
