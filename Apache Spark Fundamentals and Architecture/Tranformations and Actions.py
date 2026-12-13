# Databricks notebook source
data = [
    (101, "Laptop", "Electronics", 50000, 2),
    (102, "Mobile", "Electronics", 20000, 3),
    (103, "Chair", "Furniture", 5000, 4),
    (104, "Table", "Furniture", 10000, 2),
    (105, "Mouse", "Electronics", 1000, 5)
]

columns = ["order_id", "product", "category", "price", "quantity"]

df = spark.createDataFrame(data,columns)

# COMMAND ----------

# MAGIC %md
# MAGIC ## TRANSFORMATIONS

# COMMAND ----------

df1 = df.filter(df.price>5000)

df2 = df1.withColumn('revenue', df1.price * df1.quantity)

df3 = df2.select('product', 'revenue')

# COMMAND ----------

# MAGIC %md
# MAGIC ## ACTIONS

# COMMAND ----------

df3.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Inspection of execution plan

# COMMAND ----------

df.explain()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Assignment

# COMMAND ----------

df.show()

# COMMAND ----------

#Filter only Electronics products.
df.filter(df.category=='Electronics').show()

# COMMAND ----------

#Create a column named total_amount by multiplying price and quantity.
df4=df.withColumn('total_amount', df.price*df.quantity)
df4.show()

# COMMAND ----------

#Select product and total_amount.
df4.select('product','total_amount').show()

# COMMAND ----------

df4.count()

# COMMAND ----------

from pyspark.sql.functions import col
df.select(col('product').alias('pro')).show()

# COMMAND ----------

