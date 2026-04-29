# Databricks notebook source
# MAGIC %md
# MAGIC Execute Ingestion Pipeline

# COMMAND ----------

#This process runs 3 different medallion layer ingestion processes:
#1--Bronze layer is the raw layer of data ingestion from Azure SQL Server into Delta Azure Databricks Hive Tables
#2--Silver layer takes the Bronze layer Hive Tables, adds in several key fields including creation date and saves into Delta Azure Databricks Hive Tables.  A separate example showing Delta Merge process is shown that demonstrates the idempotent process and methodology.  
#3--Gold Layer creates 5 separate sets of analytical views based on the Silver Layer. 
##  1. Salary and Employee Analysis--Create edt.salary_region_gold table with average/max salary, count employees per region
##  2. Merged Analysis Table of Employee Details--Create edt.employee_merged_gold with everything merged together.  This is a common way to serve the data to other tools such as NoSQL reporting databases or # ##  elastic search for further analysis.  
##  3. Salary Analysis--Check if any employees are outside of salary ranges, and list them in this table
##  4. Hire Analysis--Plot of hire date grouped by year.
##  5. Dependents Analysis--Count the number of depdenents.

print("medallion layer ingestion process starting")
# Run Bronze Layer: raw layer to ingest data

dbutils.notebook.run("Create Bronze Tables", 200)
print("bronze layer completed")

# Run Silver Layer: transformational layer
dbutils.notebook.run("Create Silver Tables", 200)
print("silver layer completed")

# Run Gold Layer: curated/analytical layer 
dbutils.notebook.run("Create Gold Tables", 200)
print("gold layer completed")

# Run Test Layer=
#dbutils.notebook.run("Test and Validate Tables", 200)
#Test layer would include sample unit tests, mock data tests and other kinds of testing elements
#Example testing file is included as part of code delivered

print("medallion layer ingestion process completed")
