import shutil
import sys
import os

os.environ["JAVA_HOME"] = "C:/Program Files/Java/jdk-20"
os.environ["SPARK_HOME"] = "D:\Revature Training\FirstProject\SupplyChain\.venv\Lib\site-packages\pyspark"
os.environ['PYSPARK_PYTHON'] = sys.executable
os.environ['PYSPARK_DRIVER_PYTHON'] = sys.executable

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, initcap, trim, coalesce, expr

#  Create SparkSession
spark = SparkSession.builder \
    .appName("Grocery Data Cleaning") \
    .getOrCreate()

# Read CSV files
Grocery = spark.read.option("header", True).csv("../data_resource/Grocery_Inventory.csv")
products = spark.read.option("header", True).csv("../data_resource/products.csv")

print("Original Grocery schema:")
Grocery.printSchema()

print("Original Products schema:")
products.printSchema()


# CLEAN GROCERY BUT DO NOT DROP ANYTHING YET


Grocery_cleaned = Grocery \
    .withColumn("product_name", initcap(trim(col("Product_Name")))) \
    .withColumn("category", initcap(trim(col("Catagory")))) \
    .withColumn("warehouse_location", initcap(trim(col("Warehouse_Location")))) \
    .withColumn("status", initcap(trim(col("Status")))) \
    .withColumn(
        "Last_Order_Date",
        coalesce(
            expr("try_to_timestamp(trim(Last_Order_Date), 'yyyy-MM-dd')"),
            expr("try_to_timestamp(trim(Last_Order_Date), 'MM/dd/yyyy')"),
            expr("try_to_timestamp(trim(Last_Order_Date), 'dd-MM-yyyy')")
        )
    )

# Show full cleaned Grocery BEFORE dropping columns
print("Grocery before cleaning :")
Grocery_cleaned.show(5, truncate=False)

# Columns to drop (fixed)
columns_to_drop = ["Reorder_Level","Reorder_Quantity", "Unit_Price", "Sales_Volume","Inventory_Turnover_Rate"]

# NOW drop columns from the cleaned DataFrame
Grocery_final = Grocery_cleaned.drop(*columns_to_drop)

print("Grocery after dropping columns:")
Grocery_final.show(5, truncate=False)


# CLEAN PRODUCTS BUT DO NOT DROP ANYTHING YET

products_cleaned = products \
    .withColumn("product_name", initcap(col("Product Name"))) \
    .withColumn("product_category", initcap(col("Product Category"))) \
    .withColumn("product_id", trim(col("Product ID")))

print("Products before cleaning :")
products_cleaned.show(5, truncate=False)

# Columns to drop
columns_to_drop_products = ["SKU", "Product Tags", "Product Dimensions","Color/Size Variations"]

# Drop columns
products_final = products_cleaned.drop(*columns_to_drop_products)

print("Products after dropping columns:")
products_final.show(5, truncate=False)
