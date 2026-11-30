# PySpark Tutorial - Complete Guide with Examples
# =================================================

"""
This tutorial covers PySpark fundamentals to advanced concepts with practical examples.
You can run these examples in Databricks or a local PySpark environment.
"""

# =================================================
# 1. GETTING STARTED - SparkSession
# =================================================

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql.window import Window

# Create SparkSession (entry point for PySpark)
spark = SparkSession.builder \
    .appName("PySpark Tutorial") \
    .getOrCreate()

print("Spark Version:", spark.version)


# =================================================
# 2. CREATING DATAFRAMES
# =================================================

# Method 1: From Python lists
data = [
    (1, "Alice", 25, "Engineering", 75000),
    (2, "Bob", 30, "Sales", 65000),
    (3, "Charlie", 35, "Engineering", 85000),
    (4, "Diana", 28, "HR", 60000),
    (5, "Eve", 32, "Sales", 70000)
]

columns = ["id", "name", "age", "department", "salary"]
df = spark.createDataFrame(data, columns)

print("\n=== Basic DataFrame ===")
df.show()

# Method 2: From dictionary
dict_data = [
    {"id": 6, "name": "Frank", "age": 29, "department": "Engineering", "salary": 78000},
    {"id": 7, "name": "Grace", "age": 31, "department": "Marketing", "salary": 68000}
]
df2 = spark.createDataFrame(dict_data)


# Method 3: With explicit schema
schema = StructType([
    StructField("id", IntegerType(), False),
    StructField("name", StringType(), True),
    StructField("age", IntegerType(), True),
    StructField("department", StringType(), True),
    StructField("salary", IntegerType(), True)
])

df_with_schema = spark.createDataFrame(data, schema)


# =================================================
# 3. BASIC DATAFRAME OPERATIONS
# =================================================

print("\n=== DataFrame Info ===")
# Show schema
df.printSchema()

# Show first few rows
df.show(3)

# Get column names
print("Columns:", df.columns)

# Count rows
print("Row count:", df.count())

# Describe statistics
df.describe().show()

# Get specific columns
df.select("name", "salary").show()


# =================================================
# 4. FILTERING DATA
# =================================================

print("\n=== Filtering Examples ===")

# Filter with condition
df.filter(df.age > 30).show()

# Multiple conditions
df.filter((df.age > 25) & (df.salary > 70000)).show()

# Using SQL-like where clause
df.where("department = 'Engineering'").show()

# Filter with string operations
df.filter(df.name.startswith("A")).show()


# =================================================
# 5. SELECTING AND RENAMING COLUMNS
# =================================================

print("\n=== Column Operations ===")

# Select specific columns
df.select("name", "department").show()

# Rename columns
df.select(
    col("name").alias("employee_name"),
    col("salary").alias("annual_salary")
).show()

# Add new columns
df.withColumn("salary_in_k", col("salary") / 1000).show()

# Multiple column operations
df.select(
    "name",
    "age",
    (col("salary") * 1.1).alias("salary_after_raise")
).show()


# =================================================
# 6. AGGREGATIONS
# =================================================

print("\n=== Aggregation Examples ===")

# Simple aggregations
df.agg(
    avg("salary").alias("avg_salary"),
    max("salary").alias("max_salary"),
    min("salary").alias("min_salary"),
    sum("salary").alias("total_salary")
).show()

# Group by aggregations
df.groupBy("department").agg(
    count("*").alias("employee_count"),
    avg("salary").alias("avg_salary"),
    max("age").alias("max_age")
).show()

# Multiple group by
df.groupBy("department", "age").count().show()


# =================================================
# 7. SORTING
# =================================================

print("\n=== Sorting Examples ===")

# Sort ascending
df.orderBy("salary").show()

# Sort descending
df.orderBy(col("salary").desc()).show()

# Multiple column sort
df.orderBy(col("department").asc(), col("salary").desc()).show()


# =================================================
# 8. JOINS
# =================================================

print("\n=== Join Examples ===")

# Create second dataframe for joining
projects_data = [
    (1, "Project A", 100),
    (2, "Project B", 200),
    (3, "Project C", 150),
    (8, "Project D", 180)  # No matching employee
]
projects_df = spark.createDataFrame(projects_data, ["id", "project_name", "project_budget"])

# Inner join
df.join(projects_df, "id", "inner").show()

# Left join
df.join(projects_df, "id", "left").show()

# Right join
df.join(projects_df, "id", "right").show()

# Join on different column names
# Rename id in projects_df to employee_id
projects_df2 = projects_df.withColumnRenamed("id", "employee_id")
df.join(projects_df2, df.id == projects_df2.employee_id, "inner").show()


# =================================================
# 9. WINDOW FUNCTIONS
# =================================================

print("\n=== Window Functions ===")

# Rank employees by salary within department
window_spec = Window.partitionBy("department").orderBy(col("salary").desc())

df.withColumn("rank", rank().over(window_spec)).show()

# Running total
window_spec2 = Window.partitionBy("department").orderBy("age").rowsBetween(Window.unboundedPreceding, Window.currentRow)

df.withColumn("cumulative_salary", sum("salary").over(window_spec2)).show()

# Lead and Lag
window_spec3 = Window.orderBy("age")
df.withColumn("next_salary", lead("salary", 1).over(window_spec3)) \
  .withColumn("prev_salary", lag("salary", 1).over(window_spec3)) \
  .show()


# =================================================
# 10. STRING OPERATIONS
# =================================================

print("\n=== String Operations ===")

df.select(
    "name",
    upper(col("name")).alias("upper_name"),
    lower(col("name")).alias("lower_name"),
    length(col("name")).alias("name_length"),
    concat(col("name"), lit(" - "), col("department")).alias("concatenated")
).show()

# Substring
df.select(
    "name",
    substring(col("name"), 1, 3).alias("first_3_chars")
).show()


# =================================================
# 11. DATE AND TIME OPERATIONS
# =================================================

print("\n=== Date/Time Operations ===")

# Create dataframe with dates
date_data = [
    (1, "2024-01-15", "2024-01-15 10:30:00"),
    (2, "2024-02-20", "2024-02-20 14:45:00"),
    (3, "2024-03-25", "2024-03-25 09:15:00")
]
date_df = spark.createDataFrame(date_data, ["id", "date_str", "timestamp_str"])

date_df = date_df.withColumn("date", to_date(col("date_str"))) \
    .withColumn("timestamp", to_timestamp(col("timestamp_str")))

date_df.show()

# Extract date parts
date_df.select(
    "date",
    year("date").alias("year"),
    month("date").alias("month"),
    dayofmonth("date").alias("day"),
    dayofweek("date").alias("day_of_week")
).show()

# Date arithmetic
date_df.select(
    "date",
    date_add("date", 7).alias("next_week"),
    date_sub("date", 30).alias("last_month"),
    datediff(current_date(), col("date")).alias("days_ago")
).show()


# =================================================
# 12. NULL HANDLING
# =================================================

print("\n=== NULL Handling ===")

# Create dataframe with nulls
null_data = [
    (1, "Alice", 25, 75000),
    (2, "Bob", None, 65000),
    (3, None, 35, 85000),
    (4, "Diana", 28, None)
]
null_df = spark.createDataFrame(null_data, ["id", "name", "age", "salary"])

null_df.show()

# Drop rows with any null
null_df.dropna().show()

# Drop rows where all values are null
null_df.dropna(how="all").show()

# Drop rows with null in specific columns
null_df.dropna(subset=["name"]).show()

# Fill nulls with values
null_df.fillna({"age": 0, "salary": 50000, "name": "Unknown"}).show()

# Replace null with column mean
mean_salary = null_df.select(avg("salary")).first()[0]
null_df.fillna({"salary": mean_salary}).show()


# =================================================
# 13. UNION AND DISTINCT
# =================================================

print("\n=== Union and Distinct ===")

# Union two dataframes
df_union = df.union(df2)
df_union.show()

# Remove duplicates
df_union.distinct().show()

# Drop duplicates based on specific columns
df_union.dropDuplicates(["name"]).show()


# =================================================
# 14. PIVOT AND UNPIVOT
# =================================================

print("\n=== Pivot Operations ===")

# Pivot example
df.groupBy("department").pivot("age").agg(avg("salary")).show()

# Simpler pivot
df.groupBy("department").pivot("age").count().show()


# =================================================
# 15. UDFs (User Defined Functions)
# =================================================

print("\n=== UDF Examples ===")

from pyspark.sql.functions import udf

# Define a Python function
def salary_category(salary):
    if salary < 65000:
        return "Low"
    elif salary < 75000:
        return "Medium"
    else:
        return "High"

# Register UDF
salary_category_udf = udf(salary_category, StringType())

# Apply UDF
df.withColumn("salary_category", salary_category_udf(col("salary"))).show()

# Alternative: using decorator
@udf(returnType=StringType())
def name_length_category(name):
    if len(name) <= 4:
        return "Short"
    elif len(name) <= 6:
        return "Medium"
    else:
        return "Long"

df.withColumn("name_category", name_length_category(col("name"))).show()


# =================================================
# 16. READING AND WRITING DATA
# =================================================

print("\n=== Reading/Writing Data ===")

# Write to CSV
df.write.mode("overwrite").csv("/tmp/employees.csv", header=True)

# Write to Parquet
df.write.mode("overwrite").parquet("/tmp/employees.parquet")

# Write to JSON
df.write.mode("overwrite").json("/tmp/employees.json")

# Read from CSV
df_csv = spark.read.csv("/tmp/employees.csv", header=True, inferSchema=True)

# Read from Parquet
df_parquet = spark.read.parquet("/tmp/employees.parquet")

# Read from JSON
df_json = spark.read.json("/tmp/employees.json")

# Write with partitioning
df.write.mode("overwrite").partitionBy("department").parquet("/tmp/employees_partitioned")


# =================================================
# 17. SQL QUERIES
# =================================================

print("\n=== SQL Queries ===")

# Register dataframe as temp view
df.createOrReplaceTempView("employees")

# Run SQL query
result = spark.sql("""
    SELECT department, 
           COUNT(*) as employee_count,
           AVG(salary) as avg_salary,
           MAX(age) as max_age
    FROM employees
    GROUP BY department
    ORDER BY avg_salary DESC
""")
result.show()

# Complex SQL query
spark.sql("""
    SELECT name, 
           age, 
           salary,
           CASE 
               WHEN salary > 75000 THEN 'High Earner'
               WHEN salary > 65000 THEN 'Medium Earner'
               ELSE 'Entry Level'
           END as salary_band
    FROM employees
    WHERE age > 25
""").show()


# =================================================
# 18. PRACTICAL EXAMPLE: DATA PIPELINE
# =================================================

print("\n=== Practical Example: Complete Data Pipeline ===")

# Simulate raw data
raw_sales_data = [
    (1, "2024-01-15", "Product A", 100, 5, "New York"),
    (2, "2024-01-16", "Product B", 150, 3, "Los Angeles"),
    (3, "2024-01-16", "Product A", 100, 2, "New York"),
    (4, "2024-01-17", "Product C", 200, 4, "Chicago"),
    (5, "2024-01-17", "Product B", 150, 1, "Los Angeles"),
    (6, "2024-01-18", "Product A", 100, 8, "Chicago"),
]

sales_df = spark.createDataFrame(
    raw_sales_data, 
    ["order_id", "order_date", "product_name", "unit_price", "quantity", "city"]
)

print("Raw Sales Data:")
sales_df.show()

# Step 1: Data Cleansing
sales_clean = sales_df \
    .withColumn("order_date", to_date(col("order_date"))) \
    .withColumn("product_name", upper(col("product_name"))) \
    .withColumn("city", upper(col("city")))

# Step 2: Add calculated columns
sales_enriched = sales_clean \
    .withColumn("total_amount", col("unit_price") * col("quantity")) \
    .withColumn("year", year(col("order_date"))) \
    .withColumn("month", month(col("order_date"))) \
    .withColumn("day_of_week", dayofweek(col("order_date")))

print("Enriched Sales Data:")
sales_enriched.show()

# Step 3: Aggregated metrics by product
product_summary = sales_enriched \
    .groupBy("product_name") \
    .agg(
        count("order_id").alias("total_orders"),
        sum("quantity").alias("total_quantity"),
        sum("total_amount").alias("total_revenue"),
        avg("total_amount").alias("avg_order_value")
    ) \
    .orderBy(col("total_revenue").desc())

print("Product Summary:")
product_summary.show()

# Step 4: City-wise analysis
city_summary = sales_enriched \
    .groupBy("city") \
    .agg(
        count("order_id").alias("total_orders"),
        sum("total_amount").alias("total_revenue")
    ) \
    .withColumn("revenue_pct", 
                col("total_revenue") / sum("total_revenue").over(Window.partitionBy()) * 100)

print("City Summary:")
city_summary.show()


# =================================================
# 19. PERFORMANCE OPTIMIZATION TIPS
# =================================================

print("\n=== Performance Optimization Examples ===")

# Cache frequently used dataframe
df.cache()
df.count()  # Triggers caching

# Repartition for better parallelism
df_repartitioned = df.repartition(4)
print("Partitions:", df_repartitioned.rdd.getNumPartitions())

# Coalesce to reduce partitions (no shuffle)
df_coalesced = df_repartitioned.coalesce(2)
print("Partitions after coalesce:", df_coalesced.rdd.getNumPartitions())

# Use explain to see execution plan
df.filter(col("salary") > 70000).select("name", "salary").explain()


# =================================================
# 20. PRACTICE EXERCISES
# =================================================

print("\n=== PRACTICE EXERCISES ===")
print("""
Try these exercises to practice:

1. Create a dataframe with 100 random employee records
2. Find the top 3 highest paid employees in each department
3. Calculate year-over-year growth for sales data
4. Implement a data quality check to find duplicate records
5. Create a cumulative sum of sales by date
6. Join multiple dataframes and create a star schema
7. Parse JSON data and flatten nested structures
8. Implement window functions to calculate moving averages
9. Create custom UDFs for complex business logic
10. Build a complete ETL pipeline with error handling

Solutions should include:
- Proper error handling
- Data validation
- Performance optimization
- Code comments and documentation
""")


# =================================================
# ADDITIONAL RESOURCES
# =================================================

print("""
=== Additional Learning Resources ===

1. Official Documentation:
   - PySpark SQL: https://spark.apache.org/docs/latest/api/python/
   - Databricks Documentation: https://docs.databricks.com/

2. Key Concepts to Master:
   - DataFrames and RDD differences
   - Transformations (lazy) vs Actions (eager)
   - Catalyst Optimizer
   - Tungsten Execution Engine
   - Partitioning strategies
   - Broadcast joins
   - Checkpointing

3. Best Practices:
   - Use built-in functions instead of UDFs when possible
   - Cache/persist dataframes used multiple times
   - Avoid collect() on large datasets
   - Use appropriate file formats (Parquet, Delta)
   - Partition data appropriately
   - Monitor Spark UI for optimization

4. Common Functions to Remember:
   - select, filter, where, groupBy, agg
   - join, union, distinct
   - withColumn, drop, rename
   - cast, when, otherwise
   - Window functions: rank, dense_rank, row_number, lead, lag
""")

# Cleanup
spark.stop()
print("\n=== Tutorial Complete! ===")
