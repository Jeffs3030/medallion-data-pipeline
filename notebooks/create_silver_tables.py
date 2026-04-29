# Databricks notebook source
# MAGIC %md
# MAGIC Load tables from Bronze to Silver layer in Databricks

# COMMAND ----------

#Load Silver Layer using Bronze layer tables as a basis, showing how we can parameterize transformations and pass in uniform approach as well as tables
app_id = 'edt_app' 
version = 1  


url = 'jdbc:sqlserver://source-edt.database.windows.net:1433;database=Source-EDT'
ingestion_job_table = 'ingestion_jobs'
user = 'EDT-Admin'
password = dbutils.secrets.get(scope = 'kv-edt-scope', key = 'sql-pass')
driver = 'com.microsoft.sqlserver.jdbc.SQLServerDriver'



ingestion_jobs = spark.read \
        .format('jdbc') \
        .option('url', url) \
        .option('dbtable', ingestion_job_table) \
        .option('user', user) \
        .option('password', password) \
        .option('driver', driver) \
        .load()
#Ingestion table used as a way to paramaterize metadata about the jobs 

ingestion_jobs_pandas = ingestion_jobs.toPandas()



for index, job in ingestion_jobs_pandas.iterrows():
    source_table_name_value=f'{job["source_table_name"]}'
    zone_name='bronze'
    standard_transformations_timestamp=', current_timestamp() as creation_date'
    standard_transformations_source=', "standard_source" as source_name'
    df3=spark.sql(f"select b.* {standard_transformations_timestamp} {standard_transformations_source}, uuid() as uuid from edt.{source_table_name_value}_{zone_name} b ")
    zone_name='silver'
    df3.write.format("delta").mode("overwrite").option("txnAppId", app_id).option("txnVersion", version).saveAsTable(f"edt.{source_table_name_value}_{zone_name}")
    print(f"edt.{source_table_name_value}_{zone_name}")


# COMMAND ----------

#Example for Countries shows how a Delta approach can be used that merges in the data based on a key value or set of key values, this is the approach we would use 
#when building a more complete and robust bronze to silver approach, would need to understand the keys per each table and the merge conditions.  

from delta.tables import *

newCountries = DeltaTable.forPath(spark, 'dbfs:/user/hive/warehouse/edt.db/countries_silver')
deltaTable = DeltaTable.forPath(spark, 'dbfs:/user/hive/warehouse/edt.db/countries_bronze')

newCountries = newCountries.toDF()

#setup delta table idempotent example based on contry id key as primary key
deltaTable.alias("Existingcountries").merge(
    newCountries.alias("newCountries"),
    "Existingcountries.country_id = newCountries.country_id") \
  .whenNotMatchedInsertAll() \
  .execute()
