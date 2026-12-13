# Databricks notebook source
# MAGIC %md
# MAGIC ## 1. DataFrameReader
# MAGIC PySpark uses spark.read to read batch data from external sources.\
# MAGIC
# MAGIC **General Syntax**\
# MAGIC df = spark.read \
# MAGIC     .format("file_format") \
# MAGIC     .schema(schema) \
# MAGIC     .option("key", "value") \
# MAGIC     .load("file_path")

# COMMAND ----------

'''
df= spark.read\
    .format('csv')\
    .option('header',True)\
    .option('inferSchema',True)\
    .load('/Workspace/Users/sangameshchikkanagi@gmail.com/PySpark/BigMart Sales.csv')
'''

df= spark.read\
    .format('csv')\
    .options(header=True,inferSchema=False)\
    .load('/Workspace/Users/sangameshchikkanagi@gmail.com/PySpark/BigMart Sales.csv')


# COMMAND ----------

df.show()

# COMMAND ----------

df.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Reading CSV files

# COMMAND ----------

# MAGIC %md
# MAGIC Method 1: Default reading
# MAGIC
# MAGIC By default:
# MAGIC - All columns are treated as strings.
# MAGIC - Column names are _c0, _c1, _c2, etc.
# MAGIC - The header is treated as a data record.

# COMMAND ----------

df = spark.read.csv('/Workspace/Users/sangameshchikkanagi@gmail.com/PySpark/customers.csv')
    

df.show()
df.printSchema()

# COMMAND ----------

df = spark.read.options(
    header=True,
    inferSchema=False,
    delimiter=","
).csv("/Workspace/Users/sangameshchikkanagi@gmail.com/PySpark/customers.csv")

df.show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC Method 2: Using header and schema inference

# COMMAND ----------

df = spark.read.csv(
    "/Workspace/Users/sangameshchikkanagi@gmail.com/PySpark/customers.csv",
    header=True,
    inferSchema=False)

df.show()
df.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC Method 3: Using an explicit schema
# MAGIC
# MAGIC This is generally preferred in production.

# COMMAND ----------

from pyspark.sql.types import *

#StructType and StructField methods
schema1 = StructType((
          StructField('customer_id',IntegerType(),True),
          StructField('customer_name',StringType(),True),
          StructField('age',IntegerType(),True),
          StructField('salary',DoubleType(),True),
          StructField('joining_date',DateType(),True),
          StructField('is_active',BooleanType(),True)
))

#DDL Schema
schema2 = '''
          customer_id Integer,
          customer_name String,
          age Int,
          salary Double,
          joining_date Date,
          is_active boolean
          '''

df2 = spark.read\
    .options(header=True)\
    .schema(schema2)\
    .csv("/Workspace/Users/sangameshchikkanagi@gmail.com/PySpark/customers.csv")

df2.show()
df2.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC Method 4: Using format and load

# COMMAND ----------

df = spark.read.format('csv')\
         .schema(schema2)\
         .option('header',True)\
         .load("/Workspace/Users/sangameshchikkanagi@gmail.com/PySpark/customers.csv")
        
df.show()
df.printSchema()

# COMMAND ----------

df = spark.read \
    .format("csv") \
    .schema(schema2) \
    .options(
        header=True
    ) \
    .load("/Workspace/Users/sangameshchikkanagi@gmail.com/PySpark/customers.csv")

df.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Reading JSON files
# MAGIC JSON is commonly used for API responses, application logs and event data.

# COMMAND ----------

# MAGIC %md
# MAGIC **->Reading JSON**

# COMMAND ----------

df = spark.read.json('/Workspace/Users/sangameshchikkanagi@gmail.com/PySpark/customers.json')

df.show()
df.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC **->Reading with an explicit schema**

# COMMAND ----------

schema = '''
        customer_id Int not null,
        customer_name string,
        is_active boolean not null,
        age int,
        joining_date date,
        salary double
        '''

df = spark.read\
      .schema(schema)\
      .json('/Workspace/Users/sangameshchikkanagi@gmail.com/PySpark/customers.json')

df.show()
df.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC **->Reading multiline JSON**\
# MAGIC Suppose your JSON file contains a formatted array:

# COMMAND ----------

df = spark.read\
     .option("multiline", True)\
     .json('/Workspace/Users/sangameshchikkanagi@gmail.com/PySpark/customers_multiline.json')

df.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Reading Parquet files
# MAGIC Parquet is a compressed, column-oriented file format widely used in data engineering.
# MAGIC
# MAGIC Unlike CSV and JSON, Parquet stores schema information along with the data.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Writing or creating parquet file

# COMMAND ----------

spark.sql("SHOW CATALOGS").show()
spark.sql("SHOW SCHEMAS IN workspace").show()


# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE VOLUME IF NOT EXISTS workspace.default.pyspark;

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW VOLUMES IN workspace.default;

# COMMAND ----------

df.write.mode("overwrite").parquet(
    "/Volumes/workspace/default/pyspark/customers.parquet"
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Reading Parquet

# COMMAND ----------

df = spark.read.parquet('/Volumes/workspace/default/pyspark/customers.parquet')

df.show()

# COMMAND ----------

df = spark.read.parquet('/Volumes/workspace/default/pyspark/customers.parquet')

df.show()
df.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Reading ORC files
# MAGIC ORC stands for Optimized Row Columnar. Like Parquet, it is a compressed columnar file format.

# COMMAND ----------

# MAGIC %md
# MAGIC **Writing Creating ORC file**

# COMMAND ----------

df = spark.read\
       .option("header", True)\
       .csv('/Workspace/Users/sangameshchikkanagi@gmail.com/PySpark/BigMart Sales.csv')

# COMMAND ----------

df.write.mode('overwrite').orc('/Volumes/workspace/default/pyspark/customers.orc')

# COMMAND ----------

df_orc = spark.read\
         .option('mergeSchema',True)\
         .orc('/Volumes/workspace/default/pyspark/customers.orc/')

df.show()
df.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Reading Delta Lake tables
# MAGIC Delta Lake is a table format that extends Parquet with a transaction log and additional capabilities.

# COMMAND ----------

# MAGIC %md
# MAGIC **Writing or creating practice data**

# COMMAND ----------

df.write\
    .format('delta')\
        .mode('overwrite')\
            .save('/Volumes/workspace/default/pyspark/customers.delta')


# COMMAND ----------

df.write \
    .format("delta") \
    .mode("overwrite") \
    .option('mergeSchema',True)\
    .saveAsTable("workspace.default.customers_delta")

# COMMAND ----------

# MAGIC %md
# MAGIC **Reading data**
# MAGIC 1) Reading data by path

# COMMAND ----------

df_delta = spark.read\
    .format('delta')\
        .load('/Volumes/workspace/default/pyspark/customers.delta/')

df_delta.show()


# COMMAND ----------

# MAGIC %md
# MAGIC 2) Reading data by registered table

# COMMAND ----------

df = spark.read.table('workspace.default.customers_delta')

df.show()

# COMMAND ----------

df = spark.table('workspace.default.customers_delta')

df.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Reading text files
# MAGIC Text files are commonly used for application logs and unstructured data.

# COMMAND ----------

# MAGIC %md
# MAGIC **Reading File**

# COMMAND ----------

df_text = spark.read.text('/Workspace/Users/sangameshchikkanagi@gmail.com/PySpark/application.log')

df_text.show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC **->Reading an entire file as one row**

# COMMAND ----------

df_text3 = spark.read\
             .option('wholetext',True)\
                 .text('/Workspace/Users/sangameshchikkanagi@gmail.com/PySpark/application.log')
            
df_text3.show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC **->Specifying a custom line separator**

# COMMAND ----------

df_text2 = spark.read\
             .option('lineSep','|')\
                 .text('/Workspace/Users/sangameshchikkanagi@gmail.com/PySpark/application.log')
            
df_text2.show(truncate=False)

# COMMAND ----------

