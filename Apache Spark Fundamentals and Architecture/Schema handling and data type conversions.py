# Databricks notebook source
# MAGIC %md
# MAGIC ## 1. Practice dataset

# COMMAND ----------

data = [
    ("1001", "Rahul", "25", "45000.50", "2025-01-15", "true"),
    ("1002", "Priya", "28", "65000.75", "2025-02-20", "true"),
    ("1003", "Arun", "abc", "35000.00", "2025-03-10", "false"),
    ("1004", "Sneha", "30", "invalid", "2025-04-12", "true"),
    ("1005", "Kiran", "24", "40000.25", "2025-05-18", "false"),
    ("1006", "Ravi", None, "30000.00", "2025-06-20", "true")
]

columns = [
    "customer_id", "customer_name", "age",
    "salary", "joining_date", "is_active"
]

df = spark.createDataFrame(data, columns)

df.show()
df.printSchema()

# COMMAND ----------

from pyspark.sql.functions import col

df1 = df.withColumns(
    {
       'customer_id': col('customer_id').cast('int'),
       'joining_date': col('joining_date').cast('Date'),
       'is_active': col('is_active').cast('boolean')
    }
)

df1.show()
df1.printSchema()

# COMMAND ----------

df2 = df1.withColumns(
    {
       'age': col('age').try_cast('int'),
       'salary': col('salary').try_cast('decimal(10,2)')
    }
)

df2.show()
df2.printSchema()

# COMMAND ----------

df3 = df1.withColumn(
       'conversion', col('salary').try_cast('decimal(10,2)')
)

invalid=df3.filter(
    col('conversion').isNull() &
    col('salary').isNotNull()
)

invalid.select('customer_id','salary').show()

# COMMAND ----------

