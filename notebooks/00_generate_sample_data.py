# Databricks notebook source
# MAGIC %md
# MAGIC # Sample Data Generator
# MAGIC 
# MAGIC This notebook generates sample data for testing the ETL framework.
# MAGIC 
# MAGIC **Tables Generated:**
# MAGIC - customers
# MAGIC - orders
# MAGIC - products

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup

# COMMAND ----------

from pyspark.sql import Row
from datetime import datetime, timedelta
import random

# Configuration
NUM_CUSTOMERS = 1000
NUM_PRODUCTS = 100
NUM_ORDERS = 5000

# Storage paths
RAW_DATA_PATH = "/mnt/raw"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Generate Customers Data

# COMMAND ----------

# Sample data lists
first_names = ["John", "Jane", "Michael", "Emily", "David", "Sarah", "Robert", "Lisa", "James", "Mary"]
last_names = ["Smith", "Johnson", "Williams", "Brown", "Jones", "Garcia", "Miller", "Davis", "Rodriguez", "Martinez"]
cities = ["New York", "Los Angeles", "Chicago", "Houston", "Phoenix", "Philadelphia", "San Antonio", "San Diego", "Dallas", "San Jose"]
states = ["NY", "CA", "IL", "TX", "AZ", "PA", "TX", "CA", "TX", "CA"]
countries = ["USA"] * 10

# Generate customers
customers_data = []
for i in range(1, NUM_CUSTOMERS + 1):
    customer = Row(
        customer_id=f"C{i:05d}",
        first_name=random.choice(first_names),
        last_name=random.choice(last_names),
        email=f"customer{i}@example.com",
        phone=f"{random.randint(100,999)}-{random.randint(100,999)}-{random.randint(1000,9999)}",
        address=f"{random.randint(100,9999)} Main St",
        city=random.choice(cities),
        state=random.choice(states),
        zip_code=f"{random.randint(10000,99999)}",
        country="USA",
        created_date=datetime.now() - timedelta(days=random.randint(1, 365)),
        updated_date=datetime.now()
    )
    customers_data.append(customer)

customers_df = spark.createDataFrame(customers_data)

# Add some null values for DQ testing
from pyspark.sql.functions import when, rand

customers_df = customers_df.withColumn(
    "email",
    when(rand() < 0.05, None).otherwise(customers_df.email)
)

# Write to storage
customers_df.write.format("delta").mode("overwrite").save(f"{RAW_DATA_PATH}/customers")

print(f"Generated {customers_df.count()} customers")
display(customers_df.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Generate Products Data

# COMMAND ----------

# Sample product data
categories = ["Electronics", "Clothing", "Books", "Home & Garden", "Sports", "Toys"]
subcategories = {
    "Electronics": ["Phones", "Laptops", "Tablets", "Accessories"],
    "Clothing": ["Men", "Women", "Kids", "Shoes"],
    "Books": ["Fiction", "Non-Fiction", "Educational", "Children"],
    "Home & Garden": ["Furniture", "Decor", "Kitchen", "Garden"],
    "Sports": ["Fitness", "Outdoor", "Team Sports", "Water Sports"],
    "Toys": ["Action Figures", "Dolls", "Games", "Educational"]
}

# Generate products
products_data = []
for i in range(1, NUM_PRODUCTS + 1):
    category = random.choice(categories)
    subcategory = random.choice(subcategories[category])
    cost = round(random.uniform(5, 500), 2)
    price = round(cost * random.uniform(1.2, 2.5), 2)
    
    product = Row(
        product_id=f"P{i:05d}",
        product_name=f"{subcategory} Product {i}",
        category=category,
        subcategory=subcategory,
        price=price,
        cost=cost,
        supplier_id=f"S{random.randint(1, 20):03d}",
        created_date=datetime.now() - timedelta(days=random.randint(30, 365)),
        updated_date=datetime.now()
    )
    products_data.append(product)

products_df = spark.createDataFrame(products_data)

# Add some invalid prices for DQ testing
products_df = products_df.withColumn(
    "price",
    when(rand() < 0.02, -10.0).otherwise(products_df.price)
)

# Write to storage
products_df.write.format("delta").mode("overwrite").save(f"{RAW_DATA_PATH}/products")

print(f"Generated {products_df.count()} products")
display(products_df.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Generate Orders Data

# COMMAND ----------

# Order statuses
statuses = ["pending", "processing", "shipped", "delivered", "cancelled", "returned"]
payment_methods = ["credit_card", "debit_card", "paypal", "bank_transfer"]

# Generate orders
orders_data = []
for i in range(1, NUM_ORDERS + 1):
    customer_id = f"C{random.randint(1, NUM_CUSTOMERS):05d}"
    order_date = datetime.now() - timedelta(days=random.randint(0, 90))
    num_items = random.randint(1, 5)
    total_amount = round(random.uniform(10, 1000), 2)
    
    order = Row(
        order_id=f"O{i:06d}",
        customer_id=customer_id,
        order_date=order_date,
        order_status=random.choice(statuses),
        total_amount=total_amount,
        payment_method=random.choice(payment_methods),
        shipping_address=f"{random.randint(100,9999)} Oak St, City, ST {random.randint(10000,99999)}",
        created_date=order_date,
        updated_date=datetime.now()
    )
    orders_data.append(order)

orders_df = spark.createDataFrame(orders_data)

# Add some null customer_ids and negative amounts for DQ testing
orders_df = orders_df.withColumn(
    "customer_id",
    when(rand() < 0.01, None).otherwise(orders_df.customer_id)
).withColumn(
    "total_amount",
    when(rand() < 0.01, -50.0).otherwise(orders_df.total_amount)
)

# Write to storage
orders_df.write.format("delta").mode("overwrite").save(f"{RAW_DATA_PATH}/orders")

print(f"Generated {orders_df.count()} orders")
display(orders_df.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary

# COMMAND ----------

print("=" * 80)
print("SAMPLE DATA GENERATION COMPLETE")
print("=" * 80)
print(f"Customers: {customers_df.count()} records")
print(f"Products:  {products_df.count()} records")
print(f"Orders:    {orders_df.count()} records")
print("=" * 80)
print(f"\nData Location: {RAW_DATA_PATH}")
print("\nNext Steps:")
print("1. Update config/metadata/table_config.json with correct source paths")
print("2. Run 01_main_pipeline notebook to process data through all layers")
print("3. Check audit.dq_metrics for data quality results")
print("=" * 80)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verify Data

# COMMAND ----------

# Verify customers
print("Customers with null emails (for DQ testing):")
null_email_count = customers_df.filter(customers_df.email.isNull()).count()
print(f"Count: {null_email_count}")

# Verify products
print("\nProducts with invalid prices (for DQ testing):")
invalid_price_count = products_df.filter(products_df.price < 0).count()
print(f"Count: {invalid_price_count}")

# Verify orders
print("\nOrders with null customer_id (for DQ testing):")
null_customer_count = orders_df.filter(orders_df.customer_id.isNull()).count()
print(f"Count: {null_customer_count}")

print("\nOrders with negative amounts (for DQ testing):")
negative_amount_count = orders_df.filter(orders_df.total_amount < 0).count()
print(f"Count: {negative_amount_count}")
