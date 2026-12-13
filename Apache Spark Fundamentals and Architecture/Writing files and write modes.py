# Databricks notebook source
# MAGIC %md
# MAGIC In data engineering, after extracting and transforming data, we need to persist it in files or database tables.
# MAGIC
# MAGIC PySpark provides DataFrameWriter for batch writing operations.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. DataFrameWriter
# MAGIC General syntax:
# MAGIC
# MAGIC df.write \
# MAGIC     .format("file_format") \
# MAGIC     .mode("write_mode") \
# MAGIC     .option("key", "value") \
# MAGIC     .save("destination_path")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Practice dataset

# COMMAND ----------

data = [
    (1001, "Rahul", 25, 45000),
    (1002, "Priya", 28, 65000),
    (1003, "Arun", 26, 35000),
    (1004, "Sneha", 30, 55000),
    (1005, "Kiran", 24, 40000)
]

schema = """
    customer_id INT,
    customer_name STRING,
    age INT,
    salary INT
"""

df = spark.createDataFrame(data, schema)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Writing CSV files
# MAGIC Method 1: Using csv()

# COMMAND ----------

#without header
df.write\
    .option('header',False)\
        .mode('overwrite')\
            .csv('/Volumes/workspace/default/pyspark/CSV/')


# COMMAND ----------

#with header
df.write\
    .option('header',True)\
        .mode('overwrite')\
            .csv('/Volumes/workspace/default/pyspark/csv_with_header/')

# COMMAND ----------

# MAGIC %md
# MAGIC Method 2: Using format() and save()

# COMMAND ----------

# MAGIC %md
# MAGIC df.write \
# MAGIC     .format("csv") \
# MAGIC     .mode("overwrite") \
# MAGIC     .option("header", True) \
# MAGIC     .save("output/customers_csv")

# COMMAND ----------

# MAGIC %md
# MAGIC Important CSV writing options
# MAGIC | Option | Purpose | Example |
# MAGIC |---|---|---|
# MAGIC | header | Includes column names | True |
# MAGIC | delimiter / sep | Specifies field separator | "|" |
# MAGIC | nullValue | Representation of null values | "NA" |
# MAGIC | emptyValue | Representation of empty strings | "" |
# MAGIC | dateFormat | Output date format | "dd-MM-yyyy" |
# MAGIC | timestampFormat | Output timestamp format | "yyyy-MM-dd HH:mm:ss" |
# MAGIC | quote | Quotation character | '"' |
# MAGIC | quoteAll | Quotes all values | True |
# MAGIC | escape | Escape character | "\\" |
# MAGIC | compression | Compression codec | "gzip" |
# MAGIC | encoding | Character encoding | "UTF-8" |
# MAGIC | lineSep | Record separator | "\n" |
# MAGIC
# MAGIC Example:
# MAGIC
# MAGIC df.write \
# MAGIC     .mode("overwrite") \
# MAGIC     .options(
# MAGIC         header=True,
# MAGIC         delimiter="|",
# MAGIC         nullValue="NA"
# MAGIC     ) \
# MAGIC     .csv("output/customers_pipe")

# COMMAND ----------

# MAGIC %md
# MAGIC ### To produce a single data part file for a small dataset:

# COMMAND ----------

df.coalesce(1)\
    .write\
        .format('csv')\
        .option('header',True)\
            .mode('overwrite')\
                .save('/Volumes/workspace/default/pyspark/csv_single_file/')

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Writing JSON files

# COMMAND ----------

df.write\
    .mode('overwrite')\
        .option('ignoreNullFields', True)\
            .json('/Volumes/workspace/default/pyspark/Json/')

# COMMAND ----------

# MAGIC %md
# MAGIC Spark writes newline-delimited JSON by default.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Writing Parquet files

# COMMAND ----------

df.write\
    .mode('overwrite')\
        .parquet('/Volumes/workspace/default/pyspark/Parquet/without_compression/')

# COMMAND ----------

# MAGIC %md
# MAGIC **With compression**

# COMMAND ----------

df.write\
    .mode('overwrite')\
        .option('compression','gzip')\
        .parquet('/Volumes/workspace/default/pyspark/Parquet/with_compression/')

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Writing ORC files

# COMMAND ----------

df.write\
    .mode('overwrite')\
    .option('compression','zlib')\
        .orc('/Volumes/workspace/default/pyspark/ORC/')

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Writing Delta Lake data
# MAGIC Writing to a path

# COMMAND ----------

df.write\
    .format('delta')\
        .mode('overwrite')\
            .save('/Volumes/workspace/default/pyspark/DeltaLake/')

# COMMAND ----------

# MAGIC %md
# MAGIC Writing as a registered table

# COMMAND ----------

df.write\
    .format("delta")\
        .mode('overwrite')\
            .saveAsTable('workspace.default.delta_table')

# COMMAND ----------

# MAGIC %md
# MAGIC Read the table:

# COMMAND ----------

spark.table('workspace.default.delta_table').show()

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from workspace.default.delta_table;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Writing text files
# MAGIC The text writer requires a single string column.

# COMMAND ----------

df.select('customer_name')\
    .write\
    .format('text')\
     .mode('overwrite')\
         .save('/Volumes/workspace/default/pyspark/Text/')

# COMMAND ----------

# MAGIC %md
# MAGIC Writing the original four-column DataFrame directly using text() will fail.

# COMMAND ----------

