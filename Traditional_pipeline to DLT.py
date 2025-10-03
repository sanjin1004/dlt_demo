# Databricks notebook source
# MAGIC %md
# MAGIC #BRONZE
# MAGIC

# COMMAND ----------

import dlt
from pyspark.sql.functions import col,count

@dlt.table
def df_bronze():
    bronze_df = spark.read.format("csv").option("header", True).load("/FileStore/tables/employees.csv")
    return bronze_df

# COMMAND ----------

# MAGIC %md
# MAGIC #SILVER

# COMMAND ----------

@dlt.table
def df_silver():
    silver_df = dlt.read("df_bronze")
    silver_transformed = silver_df\
        .withColumnRenamed("name", "emp_name")\
    .withColumnRenamed("salary", "emp_salary")\
    .withColumn("emp_salary", col("emp_salary").cast("Integer"))\
    .withColumnRenamed("address", "emp_address")\
    .withColumnRenamed("loc", "emp_loc")\
    .withColumnRenamed("email", "emp_email")

    return silver_transformed


# COMMAND ----------

# MAGIC %md
# MAGIC #GOLD

# COMMAND ----------

@dlt.table
def df_gold():
    gold_df = dlt.read("df_silver")
    gold_df = gold_df.groupBy(col("emp_loc"))\
        .agg(count("emp_id").alias("No_of_employee"))
        
    return gold_df



# COMMAND ----------

# MAGIC %md
# MAGIC #SCHEMA_EVOLUTION

# COMMAND ----------

from pyspark.sql.functions import *
@dlt.table

def schema_evolution():
  schema_df = dlt.read("df_silver")

  schema_evolved_df = schema_df\
    .withColumn("emp_street", split(col("emp_address"), ",").getItem(0))\
    .withColumn("emp_city", split(col("emp_address"), ",").getItem(1))\
        .dropna()

  return schema_evolved_df

# COMMAND ----------

@dlt.table
def df_gold_updated():
    schema_evolved_df = dlt.read("schema_evolution")
    
    updated_gold_df = schema_evolved_df.groupBy(["emp_loc", "emp_city"])\
        .agg(count("emp_id").alias("No_of_employee"))
        
    return updated_gold_df