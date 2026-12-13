# Databricks notebook source
from pyspark.sql import SparkSession

# COMMAND ----------

spark = (SparkSession.builder\
    .appName("PySparkLearning")\
    .getOrCreate())

# COMMAND ----------

data = [
    (101, "Ravi", "IT", 50000),
    (102, "Priya", "HR", 40000),
    (103, "Arun", "IT", 60000),
    (104, "Sneha", "Finance", 55000),
    (105, "Kiran", "IT", 70000)
]

columns = ["emp_id", "name", "department", "salary"]

# COMMAND ----------

df = spark.createDataFrame(data, columns)
df.show()

# COMMAND ----------

df.filter(df.salary>50000).show()

# COMMAND ----------

df.filter(df.department=='IT').show()

# COMMAND ----------

df.groupBy("department").sum("salary").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ### ASSIGNMENT

# COMMAND ----------

df.select("name",'salary').show()

# COMMAND ----------

df.show(100)           # Display up to 100 rows
df.show(truncate=False) # Disable value truncation
df.show(vertical=True) # Display records vertically