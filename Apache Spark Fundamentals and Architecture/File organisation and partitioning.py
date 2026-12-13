# Databricks notebook source
# MAGIC %md
# MAGIC In production data engineering, how data is organised in storage directly affects query performance, storage efficiency and processing costs.

# COMMAND ----------

# MAGIC %md
# MAGIC **1. Practice dataset**

# COMMAND ----------

data = [
    (1001, "Rahul", "Bangalore", 45000, 2025),
    (1002, "Priya", "Mumbai", 65000, 2025),
    (1003, "Arun", "Bangalore", 35000, 2026),
    (1004, "Sneha", "Delhi", 55000, 2026),
    (1005, "Kiran", "Mumbai", 40000, 2025),
    (1006, "Ravi", "Delhi", 60000, 2026)
]

schema = """
    customer_id INT,
    customer_name STRING,
    city STRING,
    salary INT,
    year INT
"""

df = spark.createDataFrame(data, schema)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. partitionBy()
# MAGIC Organises output files into separate directories based on column values.
# MAGIC
# MAGIC Syntax:
# MAGIC df.write.partitionBy(*cols)

# COMMAND ----------

# MAGIC %md
# MAGIC **Partitioning by a single column**

# COMMAND ----------

df.write\
    .mode('overwrite')\
        .partitionBy('city')\
            .parquet('/Volumes/workspace/default/pyspark/File organisation and partitioning/partition_by_single_column/')

# COMMAND ----------

df1 = spark.read\
        .parquet('/Volumes/workspace/default/pyspark/File organisation and partitioning/partion _by_multiple_column/year=2025/city=Bangalore/')

df1.show()

df2 = spark.read\
       .option('basePath','/Volumes/workspace/default/pyspark/File organisation and partitioning/partion _by_multiple_column/')\
        .parquet('/Volumes/workspace/default/pyspark/File organisation and partitioning/partion _by_multiple_column/year=2025/city=Bangalore/')

df2.show()



# COMMAND ----------

# MAGIC %md
# MAGIC **Partitioning by multiple columns**

# COMMAND ----------

df.write\
    .format('parquet')\
     .mode('overwrite')\
        .partitionBy('year','city')\
            .save('/Volumes/workspace/default/pyspark/File organisation and partitioning/partion _by_multiple_column/')

# COMMAND ----------

from pyspark.sql.functions import col

df4 = spark.read.parquet('/Volumes/workspace/default/pyspark/File organisation and partitioning/partion _by_multiple_column')\
   .filter(col('year')==2025)
   
df4.show()
df4.explain()

# COMMAND ----------

# MAGIC %md
# MAGIC **Combining repartiton and partitionBy()**

# COMMAND ----------

df.repartition(4, "city") \
    .write \
    .mode("overwrite") \
    .partitionBy("city") \
    .parquet("/Volumes/workspace/default/pyspark/File organisation and partitioning/repartition(4) and partitionBy/")

# COMMAND ----------

