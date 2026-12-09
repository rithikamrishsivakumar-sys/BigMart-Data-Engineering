
from databricks.connect import DatabricksSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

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
# 2. READ BRONZE TABLE
# ==========================================================

bronze_df = spark.table("workspace.default.bigmart_bronze")

bronze_count = bronze_df.count()

print("\n========== BRONZE DATA ==========")
print("Total Bronze records:", bronze_count)


# ==========================================================
# 3. STANDARDISE DATA
# ==========================================================

df = bronze_df.withColumn(
    "Item_Fat_Content",
    F.when(
        F.lower(F.trim(F.col("Item_Fat_Content"))).isin(
            "lf", "low fat"
        ),
        "Low Fat"
    )
    .when(
        F.lower(F.trim(F.col("Item_Fat_Content"))).isin(
            "reg", "regular"
        ),
        "Regular"
    )
    .otherwise(F.trim(F.col("Item_Fat_Content")))
)

print("\nFat content standardised!")


# ==========================================================
# 4. DEFINE VALIDATION RULES
# ==========================================================

rules = [

    # Product identifier must exist
    (
        F.col("Item_Identifier").isNull()
        | (F.trim(F.col("Item_Identifier")) == ""),
        "Missing Item Identifier"
    ),

    # Missing weight is allowed for imputation.
    # Negative weight is invalid.
    (
        F.col("Item_Weight").isNotNull()
        & (F.col("Item_Weight") < 0),
        "Negative Item Weight"
    ),

    # Fat content must be one of the standard categories
    (
        F.col("Item_Fat_Content").isNull()
        | (~F.col("Item_Fat_Content").isin("Low Fat", "Regular")),
        "Invalid Fat Content"
    ),

    # Visibility cannot be null or negative
    (
        F.col("Item_Visibility").isNull()
        | (F.col("Item_Visibility") < 0),
        "Invalid Item Visibility"
    ),

    # Item type must exist
    (
        F.col("Item_Type").isNull()
        | (F.trim(F.col("Item_Type")) == ""),
        "Missing Item Type"
    ),

    # MRP must be valid
    (
        F.col("Item_MRP").isNull()
        | (F.col("Item_MRP") < 0),
        "Invalid Item MRP"
    ),

    # Outlet identifier must exist
    (
        F.col("Outlet_Identifier").isNull()
        | (F.trim(F.col("Outlet_Identifier")) == ""),
        "Missing Outlet Identifier"
    ),

    # Establishment year must exist
    (
        F.col("Outlet_Establishment_Year").isNull(),
        "Missing Establishment Year"
    ),

    # Location type must exist
    (
        F.col("Outlet_Location_Type").isNull()
        | (F.trim(F.col("Outlet_Location_Type")) == ""),
        "Missing Outlet Location"
    ),

    # Outlet type must exist
    (
        F.col("Outlet_Type").isNull()
        | (F.trim(F.col("Outlet_Type")) == ""),
        "Missing Outlet Type"
    ),

    # Sales cannot be null or negative
    (
        F.col("Item_Outlet_Sales").isNull()
        | (F.col("Item_Outlet_Sales") < 0),
        "Invalid Outlet Sales"
    )
]


# ==========================================================
# 5. COMBINE VALIDATION RULES SAFELY
# ==========================================================

# Start with False
invalid_condition = F.lit(False)

reason_columns = []

for condition, reason in rules:

    # Prevent NULL conditions from removing records
    safe_condition = F.coalesce(
        condition,
        F.lit(False)
    )

    invalid_condition = (
        invalid_condition | safe_condition
    )

    reason_columns.append(
        F.when(
            safe_condition,
            F.lit(reason)
        )
    )


# Add validation results to DataFrame
df = df.withColumn(
    "validation_errors",
    F.concat_ws(" | ", *reason_columns)
)

df = df.withColumn(
    "_is_invalid",
    invalid_condition
)


# ==========================================================
# 6. SEPARATE VALID AND INVALID RECORDS
# ==========================================================

valid_df = df.filter(
    F.col("_is_invalid") == False
)

invalid_df = df.filter(
    F.col("_is_invalid") == True
)

valid_count = valid_df.count()
invalid_count = invalid_df.count()

print("\n========== VALIDATION RESULTS ==========")

print("Bronze records:", bronze_count)
print("Valid records:", valid_count)
print("Invalid records:", invalid_count)

print(
    "Missing weights before cleaning:",
    valid_df.filter(
        F.col("Item_Weight").isNull()
    ).count()
)


# ==========================================================
# 7. HANDLE MISSING ITEM WEIGHT
# ==========================================================

# Record which weights were missing
valid_df = valid_df.withColumn(
    "Item_Weight_Was_Missing",
    F.col("Item_Weight").isNull()
)

# Calculate average weight for each item
item_window = Window.partitionBy(
    "Item_Identifier"
)

valid_df = valid_df.withColumn(
    "item_average_weight",
    F.avg("Item_Weight").over(item_window)
)

# Calculate overall median as fallback
median_values = valid_df.approxQuantile(
    "Item_Weight",
    [0.5],
    0.01
)

if not median_values:
    raise ValueError("Unable to calculate Item_Weight median")

overall_median = median_values[0]

print("\nOverall median Item Weight:", overall_median)

# Fill missing weights
valid_df = valid_df.withColumn(
    "Item_Weight",
    F.coalesce(
        F.col("Item_Weight"),
        F.col("item_average_weight"),
        F.lit(overall_median)
    )
)

# Remove temporary calculation column
valid_df = valid_df.drop(
    "item_average_weight",
    "_is_invalid",
    "validation_errors"
)


# ==========================================================
# 8. VERIFY CLEANING RESULTS
# ==========================================================

silver_count = valid_df.count()

remaining_missing_weights = valid_df.filter(
    F.col("Item_Weight").isNull()
).count()

imputed_count = valid_df.filter(
    F.col("Item_Weight_Was_Missing")
).count()

print("\n========== CLEANING RESULTS ==========")

print("Valid records:", silver_count)
print("Imputed weight records:", imputed_count)
print("Remaining missing weights:", remaining_missing_weights)


# ==========================================================
# 9. SAVE SILVER DELTA TABLE
# ==========================================================

valid_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.default.bigmart_silver")


# ==========================================================
# 10. SAVE INVALID RECORDS
# ==========================================================

invalid_df.drop("_is_invalid") \
    .write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.default.bigmart_invalid_records")


# ==========================================================
# 11. FINAL VERIFICATION
# ==========================================================

silver_table = spark.table(
    "workspace.default.bigmart_silver"
)

invalid_table = spark.table(
    "workspace.default.bigmart_invalid_records"
)

final_silver_count = silver_table.count()
final_invalid_count = invalid_table.count()

print("\n========== FINAL PIPELINE REPORT ==========")

print("Bronze:", bronze_count)
print("Silver:", final_silver_count)
print("Invalid:", final_invalid_count)

print(
    "Total accounted records:",
    final_silver_count + final_invalid_count
)

print("\nFat content after standardisation:")

silver_table.groupBy(
    "Item_Fat_Content"
).count().show()

print("\nFirst five Silver records:")
silver_table.show(5)

# Reconciliation check
if final_silver_count + final_invalid_count != bronze_count:
    raise ValueError("Record reconciliation failed!")

if remaining_missing_weights != 0:
    raise ValueError("Some Item_Weight values remain missing!")

print("\nSILVER PIPELINE COMPLETED SUCCESSFULLY!")
