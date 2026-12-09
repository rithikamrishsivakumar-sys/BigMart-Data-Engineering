
from databricks.connect import DatabricksSession
from pyspark.sql import functions as F
from math import isclose


# ==========================================================
# 1. CONNECT TO DATABRICKS
# ==========================================================

spark = (
    DatabricksSession.builder
    .serverless()
    .profile("dbc-59f03b6d-8e4a")
    .getOrCreate()
)

print("Connected to Databricks!")


# ==========================================================
# 2. LOAD ALL PIPELINE TABLES
# ==========================================================

bronze = spark.table("workspace.default.bigmart_bronze")
silver = spark.table("workspace.default.bigmart_silver")
invalid = spark.table("workspace.default.bigmart_invalid_records")

gold_item = spark.table(
    "workspace.default.gold_sales_by_item_type"
)

gold_outlet = spark.table(
    "workspace.default.gold_sales_by_outlet"
)

gold_performance = spark.table(
    "workspace.default.gold_outlet_performance"
)


# ==========================================================
# 3. RECORD COUNT VALIDATION
# ==========================================================

print("\n========== RECORD COUNT VALIDATION ==========")

bronze_count = bronze.count()
silver_count = silver.count()
invalid_count = invalid.count()

print("Bronze records:", bronze_count)
print("Silver records:", silver_count)
print("Invalid records:", invalid_count)

assert bronze_count == silver_count + invalid_count, (
    "Record reconciliation failed!"
)

print("PASS: Bronze records are accounted for.")


# ==========================================================
# 4. SILVER DATA QUALITY CHECKS
# ==========================================================

print("\n========== SILVER DATA QUALITY ==========")

negative_sales = silver.filter(
    F.col("Item_Outlet_Sales") < 0
).count()

negative_weights = silver.filter(
    F.col("Item_Weight") < 0
).count()

missing_weights = silver.filter(
    F.col("Item_Weight").isNull()
).count()

invalid_fat_content = silver.filter(
    ~F.col("Item_Fat_Content").isin("Low Fat", "Regular")
).count()

print("Negative sales:", negative_sales)
print("Negative weights:", negative_weights)
print("Missing weights:", missing_weights)
print("Invalid fat content:", invalid_fat_content)

assert negative_sales == 0
assert negative_weights == 0
assert missing_weights == 0
assert invalid_fat_content == 0

print("PASS: Silver quality checks passed.")


# ==========================================================
# 5. GOLD TABLE VALIDATION
# ==========================================================

print("\n========== GOLD TABLE VALIDATION ==========")

gold_item_count = gold_item.count()
gold_outlet_count = gold_outlet.count()
gold_performance_count = gold_performance.count()

print("Gold item type records:", gold_item_count)
print("Gold outlet records:", gold_outlet_count)
print("Gold performance records:", gold_performance_count)

assert gold_item_count > 0
assert gold_outlet_count > 0
assert gold_performance_count > 0

print("PASS: All Gold tables contain records.")


# ==========================================================
# 6. REVENUE RECONCILIATION
# ==========================================================

print("\n========== REVENUE RECONCILIATION ==========")

silver_revenue = (
    silver
    .agg(F.sum("Item_Outlet_Sales").alias("total"))
    .first()["total"]
)

gold_item_revenue = (
    gold_item
    .agg(F.sum("total_sales").alias("total"))
    .first()["total"]
)

gold_outlet_revenue = (
    gold_outlet
    .agg(F.sum("total_revenue").alias("total"))
    .first()["total"]
)

print("Silver revenue:", silver_revenue)
print("Gold item revenue:", gold_item_revenue)
print("Gold outlet revenue:", gold_outlet_revenue)

# Gold values are rounded to 2 decimal places.
# A small difference from Silver is therefore acceptable.

assert isclose(
    silver_revenue,
    gold_item_revenue,
    rel_tol=0,
    abs_tol=0.20
), "Item category revenue does not match Silver!"

assert isclose(
    silver_revenue,
    gold_outlet_revenue,
    rel_tol=0,
    abs_tol=0.20
), "Outlet revenue does not match Silver!"

print("PASS: Revenue reconciliation successful.")


# ==========================================================
# 7. OUTLET SIZE NULL CHECK
# ==========================================================

print("\n========== MISSING VALUE AUDIT ==========")

missing_outlet_size = silver.filter(
    F.col("Outlet_Size").isNull()
).count()

print("Missing Outlet_Size records:", missing_outlet_size)

print(
    "INFO: Missing Outlet_Size values are preserved "
    "rather than filled with guessed values."
)


# ==========================================================
# 8. FINAL PIPELINE REPORT
# ==========================================================

print("\n========== FINAL PIPELINE REPORT ==========")

print("Bronze records:", bronze_count)
print("Silver records:", silver_count)
print("Invalid records:", invalid_count)

print("Gold item type groups:", gold_item_count)
print("Gold outlet groups:", gold_outlet_count)
print("Gold performance groups:", gold_performance_count)

print("\nALL PIPELINE VERIFICATION CHECKS PASSED!")

spark.stop()
