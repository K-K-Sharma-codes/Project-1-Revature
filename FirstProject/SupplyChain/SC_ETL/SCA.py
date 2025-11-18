import shutil
import sys
import os


# ENVIRONMENT SETUP

os.environ["JAVA_HOME"] = "C:/Program Files/Java/jdk-20"
os.environ["SPARK_HOME"] = "D:/Revature Training/FirstProject/SupplyChain/.venv/Lib/site-packages/pyspark"
os.environ['PYSPARK_PYTHON'] = sys.executable
os.environ['PYSPARK_DRIVER_PYTHON'] = sys.executable


# IMPORTS

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, avg, sum , count, round as rnd,
    regexp_replace
)


# START SPARK SESSION

spark = SparkSession.builder.appName("Grocery_Analytics").getOrCreate()


# LOAD CLEANED CSV FILES

Grocery_clean = spark.read.csv("../data_resource/Grocery_Inventory.csv", header=True, inferSchema=True)
Products_clean = spark.read.csv("../data_resource/products.csv", header=True, inferSchema=True)


# JOIN

merged_df = Grocery_clean.join(
    Products_clean,
    Grocery_clean.Product_Name == Products_clean["Product Name"],
    "left"
)


#  TOTAL STOCK PER CATEGORY

stock_per_category = merged_df.groupBy("Catagory").agg(
    sum("Stock_Quantity").alias("Total_Stock"),
    count("Product_Name").alias("Product_Count")
).orderBy(col("Total_Stock").desc())

stock_per_category.show(20, truncate=False)


#  TOTAL STOCK PER WAREHOUSE

stock_per_warehouse = merged_df.groupBy("Warehouse_Location").agg(
    sum("Stock_Quantity").alias("Total_Stock"),
    count("Product_Name").alias("Product_Count")
).orderBy(col("Total_Stock").asc())

stock_per_warehouse.show(20, truncate=False)


# Bottom 10 PRODUCTS BY STOCK

bottom_products = merged_df.select(
    "Product_Name", "Stock_Quantity", "Catagory", "Warehouse_Location"
).orderBy(col("Stock_Quantity").asc()).limit(10)

bottom_products.show(truncate=False)


# FIX PERCENTAGE COLUMN (IF EXISTS)

if "percentage" in merged_df.columns:
    merged_df = merged_df.withColumn(
        "percentage_clean",
        regexp_replace(col("percentage"), "%", "").cast("double")
    )

    avg_percentage = merged_df.groupBy("Catagory").agg(
        rnd(avg("percentage_clean"), 2).alias("Avg_Stock_Percentage")
    )

    avg_percentage.show(truncate=False)
else:
    avg_percentage = None


# OUTPUT DIRECTORY SETUP

output_dir = "../output-data"
os.makedirs(output_dir, exist_ok=True)

for subdir in ["stock_per_category", "stock_per_warehouse", "bottom_products", "avg_percentage"]:
    path = os.path.join(output_dir, subdir)
    if os.path.exists(path):
        shutil.rmtree(path)


# SAVE DATAFRAMES

try:
    stock_per_category.write.mode("overwrite").csv(
        os.path.join(output_dir, "stock_per_category"), header=True
    )

    stock_per_warehouse.write.mode("overwrite").csv(
        os.path.join(output_dir, "stock_per_warehouse"), header=True
    )

    bottom_products.write.mode("overwrite").csv(
        os.path.join(output_dir, "top_products"), header=True
    )

    if avg_percentage is not None:
        avg_percentage.write.mode("overwrite").csv(
            os.path.join(output_dir, "avg_percentage"), header=True
        )

    print("\n Spark CSV outputs written successfully!")

except Exception as e:
    print("\n Spark CSV write failed — fallback to Pandas.")
    stock_per_category.toPandas().to_csv(os.path.join(output_dir, "stock_per_category.csv"), index=False)
    stock_per_warehouse.toPandas().to_csv(os.path.join(output_dir, "stock_per_warehouse.csv"), index=False)
    bottom_products.toPandas().to_csv(os.path.join(output_dir, "bottom_products.csv"), index=False)

    if avg_percentage is not None:
        avg_percentage.toPandas().to_csv(os.path.join(output_dir, "avg_percentage.csv"), index=False)
