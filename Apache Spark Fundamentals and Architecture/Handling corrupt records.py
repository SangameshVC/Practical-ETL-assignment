# Databricks notebook source
# MAGIC %md
# MAGIC ## A. PERMISSIVE
# MAGIC This is the default parsing mode.

# COMMAND ----------

schema1 = """
    customer_id INT,
    customer_name STRING,
    age INT,
    salary DECIMAL(10,2)
"""

# COMMAND ----------

df1 = spark.read\
         .schema(schema1)\
             .options(header=True, mode='PERMISSIVE')\
                 .csv('/Workspace/Users/sangameshchikkanagi@gmail.com/PySpark/customers_invalid.csv')

df1.show()
        

# COMMAND ----------

# MAGIC %md
# MAGIC Problem: You cannot distinguish between Arun's invalid age and Ravi's genuinely missing age using the age column alone.
# MAGIC
# MAGIC We can solve this using a corrupt-record column.

# COMMAND ----------

# MAGIC %md
# MAGIC ## B. DROPMALFORMED
# MAGIC Drops records that cannot be parsed according to the schema.

# COMMAND ----------

df2 = spark.read\
         .schema(schema1)\
             .options(header=True, mode="DROPMALFORMED")\
                 .csv('/Workspace/Users/sangameshchikkanagi@gmail.com/PySpark/customers_invalid.csv')

df2.show()

# COMMAND ----------

# MAGIC %md
# MAGIC Notice that Ravi's record is retained because a missing value is not necessarily a malformed value.
# MAGIC
# MAGIC Production disadvantage: Malformed records may be silently lost, making auditing and recovery difficult.

# COMMAND ----------

# MAGIC %md
# MAGIC ## C. FAILFAST
# MAGIC Raises an exception when Spark encounters a malformed record during parsing.

# COMMAND ----------

# MAGIC %md
# MAGIC Expected result: An exception because abc cannot be parsed as an integer.
# MAGIC
# MAGIC This mode is useful when incorrect source data must stop the pipeline.
# MAGIC
# MAGIC Remember lazy evaluation: the parsing error may occur when an action such as show() executes.

# COMMAND ----------

df3 = spark.read\
        .schema(schema1)\
            .options(header=True,mode='FAILFAST')\
                .csv('/Workspace/Users/sangameshchikkanagi@gmail.com/PySpark/customers_invalid.csv')

df3.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. columnNameOfCorruptRecord
# MAGIC This option captures the original malformed record in a separate string column.
# MAGIC
# MAGIC Include that column explicitly in your schema.

# COMMAND ----------

schema2 = """
    customer_id INT,
    customer_name STRING,
    age INT,
    salary DECIMAL(10,2),
    corrupt_record STRING
"""

# COMMAND ----------

df4 = spark.read\
        .schema(schema2)\
            .options(
                header=True,
                mode='PERMISSIVE',
                columnNameOfCorruptRecord='corrupt_record'
            )\
                .csv('/Workspace/Users/sangameshchikkanagi@gmail.com/PySpark/customers_invalid.csv')

df4.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Separating valid and corrupt records
# MAGIC This is a common production data engineering requirement.

# COMMAND ----------

from pyspark.sql.functions import col

df4 = df4.cache()
print("Total_records: ", df4.count())

valid_df = df4.filter(
                col('corrupt_record').isNull()
            )

invalid_df = df4.filter(
                col("corrupt_record").isNotNull()  
)

valid_df.show()
invalid_df.show()

print("Valid records:", valid_df.count())
print("Invalid records: ",invalid_df.count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Quarantining corrupt records
# MAGIC Instead of deleting malformed records, store them separately for investigation and reprocessing.

# COMMAND ----------

valid_df.drop('corrupt_record')\
    .write.mode('overwrite')\
        .parquet('/Volumes/workspace/default/pyspark/customers/silver/')

invalid_df.write\
    .mode('append')\
        .parquet('/Volumes/workspace/default/pyspark/customers/quarantine/')

df4.unpersist()

# COMMAND ----------

# MAGIC %md
# MAGIC **Reading from created files**

# COMMAND ----------

df5 = spark.read.parquet('/Volumes/workspace/default/pyspark/customers/silver/part-00000-tid-821922980983615797-7b2b5607-cd5c-4723-aae4-4ae628f726d9-191-1.c000.snappy.parquet')

df5.show()

df6 = spark.read.parquet('/Volumes/workspace/default/pyspark/customers/quarantine/part-00000-tid-3419453004772126795-352832c9-45d5-4514-9d73-dd3a43e903ed-192-1.c000.snappy.parquet')

df6.show()

# COMMAND ----------

