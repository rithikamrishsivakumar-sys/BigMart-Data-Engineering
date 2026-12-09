
from databricks.connect import DatabricksSession
from pyspark.sql import functions as F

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
# 2. READ SILVER TABLE
# ==========================================================

silver_df = spark.table("workspace.default.bigmart_silver")

print("\nSilver records:", silver_df.count())


# ==========================================================
# 3. GOLD TABLE 1: SALES BY ITEM TYPE
# ==========================================================

sales_by_item = (
    silver_df
    .groupBy("Item_Type")
    .agg(
        F.count("*").alias("total_transactions"),
        F.round(F.sum("Item_Outlet_Sales"), 2).alias("total_sales"),
        F.round(F.avg("Item_Outlet_Sales"), 2).alias("average_sales"),
        F.round(F.avg("Item_MRP"), 2).alias("average_mrp")
    )
    .orderBy(F.desc("total_sales"))
)

sales_by_item.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.default.gold_sales_by_item_type")

print("\nGold table 1 created: Sales by Item Type")
sales_by_item.show(20, truncate=False)


# ==========================================================
# 4. GOLD TABLE 2: SALES BY OUTLET
# ==========================================================

sales_by_outlet = (
    silver_df
    .groupBy("Outlet_Identifier")
    .agg(
        F.count("*").alias("total_items_sold"),
        F.round(F.sum("Item_Outlet_Sales"), 2).alias("total_revenue"),
        F.round(F.avg("Item_Outlet_Sales"), 2).alias("average_sales"),
        F.first("Outlet_Type").alias("outlet_type"),
        F.first("Outlet_Size").alias("outlet_size"),
        F.first("Outlet_Location_Type").alias("location_tier")
    )
    .orderBy(F.desc("total_revenue"))
)

sales_by_outlet.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.default.gold_sales_by_outlet")

print("\nGold table 2 created: Sales by Outlet")
sales_by_outlet.show(20, truncate=False)


# ==========================================================
# 5. GOLD TABLE 3: OUTLET PERFORMANCE
# ==========================================================

outlet_performance = (
    silver_df
    .groupBy("Outlet_Type", "Outlet_Location_Type")
    .agg(
        F.count("*").alias("total_records"),
        F.round(F.sum("Item_Outlet_Sales"), 2).alias("total_revenue"),
        F.round(F.avg("Item_Outlet_Sales"), 2).alias("average_sales"),
        F.round(F.avg("Item_MRP"), 2).alias("average_mrp")
    )
    .orderBy(F.desc("total_revenue"))
)

outlet_performance.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.default.gold_outlet_performance")

print("\nGold table 3 created: Outlet Performance")
outlet_performance.show(20, truncate=False)


# ==========================================================
# 6. FINAL VERIFICATION
# ==========================================================

print("\n========== GOLD PIPELINE VERIFICATION ==========")

tables = [
    "workspace.default.gold_sales_by_item_type",
    "workspace.default.gold_sales_by_outlet",
    "workspace.default.gold_outlet_performance"
]

for table_name in tables:
    result = spark.table(table_name)

    print(
        table_name,
        "->",
        result.count(),
        "records"
    )

print("\nGOLD PIPELINE COMPLETED SUCCESSFULLY!")
