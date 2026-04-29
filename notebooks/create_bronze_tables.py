# Databricks notebook source
# DBTITLE 1,Load tables from Azure SQL to Databricks Bronze layer
#parameters for pulling source data and metadata table out of Azure SQL Server
url = 'jdbc:sqlserver://source-edt.database.windows.net:1433;database=Source-EDT'
ingestion_job_table = 'ingestion_jobs'
user = 'EDT-Admin'
password = dbutils.secrets.get(scope = 'kv-edt-scope', key = 'sql-pass')
driver = 'com.microsoft.sqlserver.jdbc.SQLServerDriver'

def savetable(job):
    source_df = spark.read \
        .format("jdbc") \
        .option("url", url) \
        .option("dbtable", job['source_table_name']) \
        .option("user", user) \
        .option("password", password) \
        .option("driver", driver) \
        .load()
    source_df.write.mode("overwrite").format("delta").saveAsTable(f'{job["dest_schema_name"]}.{job["dest_table_name"]}')
    print(f'Saved table {job["source_schema_name"]}.{job["source_table_name"]} to {job["dest_schema_name"]}.{job["dest_table_name"]}')


def create_schema(schema):
    spark.sql(f'CREATE SCHEMA IF NOT EXISTS {schema};')

def main():
    ingestion_jobs = spark.read \
        .format('jdbc') \
        .option('url', url) \
        .option('dbtable', ingestion_job_table) \
        .option('user', user) \
        .option('password', password) \
        .option('driver', driver) \
        .load()

#Ingestion table used as a way to paramaterize metadata about the jobs that is then used to supply workflow metadata for the bronze write.   

    ingestion_jobs_pandas = ingestion_jobs.toPandas()
    create_schema(ingestion_jobs_pandas.iloc[0]['dest_schema_name'])


    for index, job in ingestion_jobs_pandas.iterrows():
        savetable(job)

main()

