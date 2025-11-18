# convert to pandas for visualization
import pandas as pd
import matplotlib.pyplot as plt


# Read CSVs
stock_category_pd = pd.read_csv("../output-data/stock_per_category.csv")
stock_warehouse_pd = pd.read_csv("../output-data/stock_per_warehouse.csv")
top_products_pd = pd.read_csv("../output-data/top_products.csv")
avg_percentage_pd = pd.read_csv("../output-data/avg_percentage.csv")

# Visualize Stock per Category
plt.figure(figsize=(10, 6))
plt.bar(stock_category_pd["Catagory"].astype(str), stock_category_pd["Total_Stock"], color='skyblue')
plt.xticks(rotation=45, ha="right")
plt.title("Total Stock per Category")
plt.xlabel("Category")
plt.ylabel("Total Stock")
plt.tight_layout()
plt.show()

# Visualize Stock per Warehouse
top_warehouses = stock_warehouse_pd.sort_values(by="Total_Stock", ascending=True).head(10)
plt.figure(figsize=(10, 6))
plt.bar(top_warehouses["Warehouse_Location"].astype(str), top_warehouses["Total_Stock"], color='orange')
plt.xticks(rotation=45, ha="right")
plt.title("Top 10 Warehouses by Stock")
plt.xlabel("Warehouse")
plt.ylabel("Total Stock")
plt.tight_layout()
plt.show()

#  Visualize Top Products
plt.figure(figsize=(10, 6))
plt.bar(top_products_pd["Product_Name"].astype(str), top_products_pd["Stock_Quantity"], color='green')
plt.xticks(rotation=45, ha="right")
plt.title("Bottom Products by Stock Quantity")
plt.xlabel("Product Name")
plt.ylabel("Stock Quantity")
plt.tight_layout()
plt.show()

#  Visualize Average Stock Percentage
plt.figure(figsize=(10, 6))
plt.bar(avg_percentage_pd["Catagory"].astype(str), avg_percentage_pd["Avg_Stock_Percentage"], color='purple')
plt.xticks(rotation=45, ha="right")
plt.title("Average Stock Percentage per Category")
plt.xlabel("Category")
plt.ylabel("Average Stock Percentage (%)")
plt.tight_layout()
plt.show()