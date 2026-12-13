# Databricks notebook source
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

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. show()

# COMMAND ----------

df.show(truncate=False)
df.show(truncate=2)
df.show(1)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. printSchema()

# COMMAND ----------

df.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. schema, dtypes and columns
# MAGIC These are properties, not methods.

# COMMAND ----------

print(df.schema)  
print(df.schema['salary'].dataType)
print(df.schema['age'].nullable)

# COMMAND ----------

print(df.dtypes)

# COMMAND ----------

print(df.columns)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. count()
# MAGIC Returns the total number of rows, including rows containing null values.

# COMMAND ----------

df.count()

# COMMAND ----------

#to find the no. of columns 
print(len(df.columns))
print('-'*10)

shape = (df.count(), len(df.columns))
print(shape)



# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. describe()
# MAGIC Returns basic descriptive statistics for numeric and string columns.

# COMMAND ----------

df.describe().show()
print('-'*50)

df.describe('age').show()
print('-'*50)

df.describe('age','salary').show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. summary()
# MAGIC Similar to describe(), but supports additional statistics, including approximate percentiles.

# COMMAND ----------

df.summary().show()

df.select("age", "salary").summary(
    "count", "mean", "min", "max"
).show()

df.summary('25%','50%').show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Other useful inspection methods

# COMMAND ----------

df.first()

# COMMAND ----------

df.head()

# COMMAND ----------

df.head(3)

# COMMAND ----------

df.take(3)

# COMMAND ----------

df.limit(3).show()

# COMMAND ----------

df.tail(2)

# COMMAND ----------

df.isEmpty()

# COMMAND ----------

df.collect()   #Collects everything to driver

# COMMAND ----------

print(df.schema['joining_date'].dataType)
print(df.schema['joining_date'].nullable)

# COMMAND ----------

shape = (df.count(), len(df.columns))
print(shape)

# COMMAND ----------

df.select('salary').summary('count','mean','min','max').show()

# COMMAND ----------

