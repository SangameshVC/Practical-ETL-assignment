# Databricks notebook source
df = spark.range(0, 20, numPartitions=4)

df.show()

# COMMAND ----------

from pyspark.sql.functions import spark_partition_id

df.withColumn("partition_id",spark_partition_id()).show(20)

# COMMAND ----------

df.withColumn(
    "partition_id",
    spark_partition_id()
).groupBy("partition_id").count().orderBy(
    "partition_id"
).show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## PARTITIONING
# MAGIC

# COMMAND ----------

df = spark.range(0,100,numPartitions=4)

# COMMAND ----------

#print(df.rdd.getNumPartitions())
df1=df.repartition(8)

# COMMAND ----------

df2=df.coalesce(2)

# COMMAND ----------

