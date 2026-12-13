# Databricks notebook source
# MAGIC %md
# MAGIC ## Creating DataFrames

# COMMAND ----------

# MAGIC %md
# MAGIC ### Primary Method

# COMMAND ----------

data = [
    (101, "Ravi", "IT", 50000),
    (102, "Priya", "HR", 40000),
    (103, "Arun", "IT", 60000),
    (104, "Sneha", "Finance", 55000),
    (105, "Kiran", "IT", 70000)
]

df = spark.createDataFrame(data,schema=None)

# COMMAND ----------

df.show()
df.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Using a list of tuples

# COMMAND ----------

data = [
    (101, "Laptop", "Electronics", 50000.0, 2, "2026-12-01", True),
    (102, "Mobile", "Electronics", 20000.0, 3, "2026-12-01", True),
    (103, "Chair", "Furniture", 5000.0, 4, "2026-12-02", False),
    (104, "Table", "Furniture", 10000.0, 2, "2026-12-02", True),
    (105, "Mouse", "Electronics", 1000.0, 5, "2026-12-03", True),
    (106, "Monitor", "Electronics", None, 2, "2026-12-03", False)
]

columns = [
    "order_id", "product", "category", "price",
    "quantity", "order_date", "is_paid"
]

df=spark.createDataFrame(data,columns)

df.show()
df.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Using dictionaries

# COMMAND ----------

data_dict = [
    {"order_id": 101, "product": "Laptop"},
    {"order_id": 102, "product": "Mobile"}
]

df_dict = spark.createDataFrame(data_dict)
df_dict.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Using Row objects

# COMMAND ----------

from pyspark.sql import Row

data_row = [
    Row(order_id=101, product="Laptop"),
    Row(order_id=102, product="Mobile")
]

df_row = spark.createDataFrame(data_row)
df_row.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Using a Pandas DataFrame

# COMMAND ----------

import pandas as pd

pdf = pd.DataFrame({
    "order_id": [101, 102],
    "product": ["Laptop", "Mobile"]
})

df_pandas = spark.createDataFrame(pdf)
df_pandas.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## EXPLICIT SCHEMA DEFINING

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1. StructType() and StructField() 

# COMMAND ----------

from pyspark.sql.types import *
from decimal import Decimal
from datetime import date

customers = [
    (1001, "Rahul", 25, 45000.50, "2025-01-15", True),
    (1002, "Priya", 28, 65000.75, "2025-02-20", True),
    (1003, "Arun", None, 35000.00, "2025-03-10", False),
    (1004, "Sneha", 30, None, "2025-04-12", True),
    (1005, "Kiran", 24, 40000.25, "2025-05-18", False)
]

data = [
    (
        customer_id,
        customer_name,
        age,
        Decimal(str(salary)) if salary is not None else None,
        date.fromisoformat(joining_date),
        is_active
    )
    for customer_id, customer_name, age, salary, joining_date, is_active in customers
]

mySchema = StructType([
    StructField('customer_id',IntegerType(),False),
    StructField('customer_name',StringType(),False),
    StructField('age',IntegerType(),True),
    StructField('salary',DecimalType(10,2),True),
    StructField('joining_date',DateType(),False),
    StructField('is_active',BooleanType(),True)
])

df=spark.createDataFrame(data,schema=mySchema)

df.show()
df.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2. DDL Schema

# COMMAND ----------

from pyspark.sql.types import *
from decimal import Decimal
from datetime import date

customers = [
    (1001, "Rahul", 25, 45000.50, "2025-01-15", True),
    (1002, "Priya", 28, 65000.75, "2025-02-20", True),
    (1003, "Arun", None, 35000.00, "2025-03-10", False),
    (1004, "Sneha", 30, None, "2025-04-12", True),
    (1005, "Kiran", 24, 40000.25, "2025-05-18", False)
]

data = [
    (
        customer_id,
        customer_name,
        age,
        Decimal(str(salary)) if salary is not None else None,
        date.fromisoformat(joining_date),
        is_active
    )
    for customer_id, customer_name, age, salary, joining_date, is_active in customers
]

ddl_schema = """
      customer_id integer not null,
      customer_name string not null,
      age integer,
      salary decimal(10,2),
      joining_date date not null,
      is_active boolean
"""

df = spark.createDataFrame(data,ddl_schema)
df.show()
df.printSchema()

# COMMAND ----------

