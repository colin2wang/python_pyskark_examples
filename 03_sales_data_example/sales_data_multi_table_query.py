import webbrowser

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum as spark_sum, round as spark_round
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructType, StructField

# Create SparkSession
spark = (SparkSession.builder
         .appName("PySpark Sales Data Analysis")
         .getOrCreate())

# Set log level to reduce console output
spark.sparkContext.setLogLevel("WARN")

# Define schemas with proper data types
products_schema = StructType([
    StructField("product_id", StringType(), True),
    StructField("product_name", StringType(), True),
    StructField("category", StringType(), True),
    StructField("price", DoubleType(), True)
])

order_items_schema = StructType([
    StructField("order_item_id", StringType(), True),
    StructField("order_id", StringType(), True),
    StructField("product_id", StringType(), True),
    StructField("quantity", IntegerType(), True)
])

# Read CSV files with schema or cast numeric columns
customers_df = spark.read.option("header", "true").csv("sales_data_customers.csv")
products_df = spark.read.option("header", "true").schema(products_schema).csv("sales_data_products.csv")
orders_df = spark.read.option("header", "true").csv("sales_data_orders.csv")
order_items_df = spark.read.option("header", "true").schema(order_items_schema).csv("sales_data_order_items.csv")
categories_df = spark.read.option("header", "true").csv("sales_data_categories.csv")

# Alternative approach: If schema doesn't work, we can cast explicitly
# Uncomment if needed:
# products_df = products_df.withColumn("price", col("price").cast(DoubleType()))
# order_items_df = order_items_df.withColumn("quantity", col("quantity").cast(IntegerType()))

# Display basic information of each table
print("\n=== Table Data Preview ===")
print("\n1. Customers Table:")
customers_df.show(truncate=False)

print("\n2. Products Table:")
products_df.show(truncate=False)

print("\n3. Orders Table:")
orders_df.show(truncate=False)

print("\n4. Order Items Table:")
order_items_df.show(truncate=False)

print("\n5. Categories Table:")
categories_df.show(truncate=False)

# Create temporary views for SQL queries
customers_df.createOrReplaceTempView("customers")
products_df.createOrReplaceTempView("products")
orders_df.createOrReplaceTempView("orders")
order_items_df.createOrReplaceTempView("order_items")
categories_df.createOrReplaceTempView("categories")

# Multi-table Query Example 1: Customer Purchase Analysis (joining 4 tables)
print("\n\n=== Query 1: Customer Purchase Analysis ===")
customer_purchase_query = """
SELECT 
    c.customer_id,
    c.name AS customer_name,
    c.city,
    COUNT(DISTINCT o.order_id) AS order_count,
    SUM(p.price * oi.quantity) AS total_spent
FROM customers c
JOIN orders o ON c.customer_id = o.customer_id
JOIN order_items oi ON o.order_id = oi.order_id
JOIN products p ON oi.product_id = p.product_id
GROUP BY c.customer_id, c.name, c.city
ORDER BY total_spent DESC
"""
customer_purchase_df = spark.sql(customer_purchase_query)
customer_purchase_df.show(truncate=False)

# Multi-table Query Example 2: Category Sales Statistics (joining 5 tables)
print("\n\n=== Query 2: Category Sales Statistics ===")
category_sales_query = """
SELECT 
    cat.category_id,
    cat.category_name,
    cat.description,
    COUNT(DISTINCT oi.order_item_id) AS item_count,
    SUM(oi.quantity) AS total_quantity,
    SUM(p.price * oi.quantity) AS total_revenue
FROM categories cat
JOIN products p ON cat.category_name = p.category
JOIN order_items oi ON p.product_id = oi.product_id
JOIN orders o ON oi.order_id = o.order_id
JOIN customers c ON o.customer_id = c.customer_id
GROUP BY cat.category_id, cat.category_name, cat.description
ORDER BY total_revenue DESC
"""
category_sales_df = spark.sql(category_sales_query)
category_sales_df.show(truncate=False)

# Multi-table Query Example 3: Product Sales Ranking (joining 5 tables)
print("\n\n=== Query 3: Product Sales Ranking ===")
product_rank_query = """
SELECT 
    p.product_id,
    p.product_name,
    p.category,
    p.price,
    COUNT(oi.order_item_id) AS sales_count,
    SUM(oi.quantity) AS total_quantity_sold,
    SUM(p.price * oi.quantity) AS total_sales_amount,
    COUNT(DISTINCT o.order_id) AS unique_orders,
    COUNT(DISTINCT c.customer_id) AS unique_customers
FROM products p
JOIN order_items oi ON p.product_id = oi.product_id
JOIN orders o ON oi.order_id = o.order_id
JOIN customers c ON o.customer_id = c.customer_id
GROUP BY p.product_id, p.product_name, p.category, p.price
ORDER BY total_sales_amount DESC
"""
product_rank_df = spark.sql(product_rank_query)
product_rank_df.show(truncate=False)

# Multi-table Query Example 4: City-Category Sales Matrix (joining 5 tables)
print("\n\n=== Query 4: City-Category Sales Matrix ===")
city_category_query = """
SELECT 
    c.city,
    cat.category_name,
    COUNT(DISTINCT o.order_id) AS order_count,
    SUM(p.price * oi.quantity) AS total_sales,
    AVG(p.price * oi.quantity) AS avg_order_value
FROM customers c
JOIN orders o ON c.customer_id = o.customer_id
JOIN order_items oi ON o.order_id = oi.order_id
JOIN products p ON oi.product_id = p.product_id
JOIN categories cat ON p.category = cat.category_name
GROUP BY c.city, cat.category_name
ORDER BY c.city, total_sales DESC
"""
city_category_df = spark.sql(city_category_query)
city_category_df.show(truncate=False)

# Close SparkSession - commented out to keep Spark UI accessible
# spark.stop()

# Keep the Spark session running so you can check the Spark UI
# Adding an input prompt to prevent the Python process from terminating
print("\nSpark session is running. You can access the Spark UI at http://localhost:4040")
webbrowser.open("http://localhost:4040")

print("Press Enter to close the Spark session and exit...")
input()  # This will wait for user input before exiting


# Optional: Uncomment if you want to explicitly stop the session after input
# spark.stop()
# To close the session manually when done, you can use spark.stop() in another script or interactive session