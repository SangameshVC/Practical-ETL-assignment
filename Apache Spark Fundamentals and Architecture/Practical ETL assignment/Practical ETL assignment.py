# Databricks notebook source
# MAGIC %md
# MAGIC ## Business scenario
# MAGIC A company receives customer data from an external source system in CSV format. The incoming data contains malformed records, incorrect data types and missing values.
# MAGIC
# MAGIC Your responsibility is to ingest the data, validate conversions, separate rejected records and store the processed data in Parquet format.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Define an explicit DDL schema with all source columns as STRING.

# COMMAND ----------

ddl_schema = '''
               customer_id string,
               customer_name string,
               age string,
               salary string,
               joining_date string,
               is_active string,
               city string
            '''

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Read the CSV using the explicit schema and header option.

# COMMAND ----------

df = spark.read\
         .schema(ddl_schema)\
             .option('header',True)\
                 .csv('/Workspace/Users/sangameshchikkanagi@gmail.com/PySpark/Apache Spark Fundamentals and Architecture/Practical ETL assignment/customers_raw.csv')

df.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Inspect the records, schema and total row count.

# COMMAND ----------

df.printSchema()
df.count()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Convert customer_id, age, salary, joining_date and is_active to their required types. Preserve original values until validation is complete.

# COMMAND ----------

from pyspark.sql.functions import col

df2 = df.withColumns({
    'customer_id': col('customer_id').try_cast('int'),
    'age' : col('age').try_cast('int'),
    'salary': col('salary').try_cast('decimal(10,2)'),
    'joining_date': col('joining_date').try_cast('date'),
    'is_active': col('is_active').try_cast('boolean')
})

df2.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Identify failed conversions using null checks. Do not reject genuinely missing age values.

# COMMAND ----------

from pyspark.sql.functions import col, expr

cleaned = df.withColumns({
    "converted_customer_id": expr("try_cast(customer_id AS INT)"),
    "converted_age": expr("try_cast(age AS INT)"),
    "converted_salary": expr("try_cast(salary AS DECIMAL(10,2))"),
    "converted_joining_date": expr("try_cast(joining_date AS DATE)"),
    "converted_is_active": expr("try_cast(is_active AS BOOLEAN)")
})

invalid_condition = (
    (col("customer_id").isNotNull() &
     col("converted_customer_id").isNull()) |

    (col("age").isNotNull() &
     col("converted_age").isNull()) |

    (col("salary").isNotNull() &
     col("converted_salary").isNull()) |

    (col("joining_date").isNotNull() &
     col("converted_joining_date").isNull()) |

    (col("is_active").isNotNull() &
     col("converted_is_active").isNull())
)

invalid_df = cleaned.filter(invalid_condition)

invalid_df.select(*df.columns).show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Separate valid and rejected records into two DataFrames.

# COMMAND ----------

#Invalid records
invalid_df = cleaned.filter(invalid_condition)

invalid_df.show()

#Valid records
valid_df = cleaned.filter(~invalid_condition) #The ~ operator reverses a Boolean column expression in PySpark.

valid_df.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Prepare the valid DataFrame with the required target schema and remove temporary columns.

# COMMAND ----------

from pyspark.sql.functions import col

valid = valid_df.drop('converted_customer_id','converted_age','converted_salary','converted_joining_date','converted_is_active')\
          .withColumns({
              'customer_id': col('customer_id').cast('int'),
              'customer_name': col('customer_name').cast('string'),
              'age':col('age').cast('int'),
              'salary': col('salary').cast('decimal(10,2)'),
              'joining_date': col('joining_date').cast('date'),
              'is_active': col('is_active').cast('boolean'),
              'city': col('city').cast('string')
          })

valid.show()
valid.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Write valid records as Parquet, partitioned by city, using Snappy compression and overwrite mode.

# COMMAND ----------

valid.write\
    .partitionBy('city')\
    .option('compression','snappy')\
        .mode('overwrite')\
        .parquet('/Volumes/workspace/default/pyspark/Practical ETL assignment/parquet_files/')

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. Write rejected records as JSON, preserving original values.

# COMMAND ----------

invalid = invalid_df.drop('converted_customer_id','converted_age','converted_salary','converted_joining_date','converted_is_active')

invalid.write\
    .mode('overwrite')\
        .json('/Volumes/workspace/default/pyspark/Practical ETL assignment/json_files/')

# COMMAND ----------

# MAGIC %md
# MAGIC ## 10. Read the processed Parquet dataset and verify schema and record count.

# COMMAND ----------

read_parquet = spark.read\
                 .parquet('/Volumes/workspace/default/pyspark/Practical ETL assignment/parquet_files/')

read_parquet.show()
read_parquet.printSchema()
read_parquet.count()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 11. Filter for Bangalore and verify partition pruning using explain().

# COMMAND ----------

result = read_parquet.filter(
    col('city') == 'Bangalore'
)

result.show()
result.explain()

# COMMAND ----------

