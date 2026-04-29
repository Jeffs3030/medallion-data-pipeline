# Databricks notebook source
# MAGIC %sql
# MAGIC -- These queries are for testing/research
# MAGIC -- select * from edt.countries_silver;
# MAGIC -- select * from edt.regions_silver;
# MAGIC -- select * from edt.locations_silver;
# MAGIC --select * from edt.jobs_silver;
# MAGIC -- select * from edt.departments_silver;
# MAGIC --select * from edt.employees_silver;
# MAGIC -- select * from edt.dependents_silver;
# MAGIC

# COMMAND ----------

#We created a series of gold layer transformations that demonstrate joining data from different tables and conditions
# 5 different examples showing a variety of ways to create gold layer tables and examples:

## 1. Salary and Employee Analysis--Create edt.salary_region_gold table with average/max salary, count employees per region

# 2. Merged Analysis Table of Employee Details--Create edt.employee_merged_gold with everything merged together.  This is a common way to serve the data to other tools such as NoSQL reporting databases or elastic search for further analysis.  

# 3. Salary Analysis--Check if any employees are outside of salary ranges, and list them in this table

# 4. Hire Analysis--Plot of hire date grouped by year.

# 5. Dependents Analysis--Count the number of depdenents.

# """ The gold layer consists of aggregations so we must use 'overwrite' which is idempotent."""

layer = 'gold'

## 1. Salary and Employee Analysis--Create edt.salary_region_gold table with average/max salary, count employees per region
table_name = f'edt.salary_region_{layer}'
df = spark.sql(f"""SELECT r.region_id, r.region_name, avg(salary) as average_salary, max(salary) as max_salary, count(*) as num_employees 
                FROM edt.employees_silver e
                LEFT JOIN edt.departments_silver d on d.department_id = e.department_id
                LEFT JOIN edt.locations_silver l on l.location_id = d.location_id
                LEFT JOIN edt.countries_silver c on c.country_id = l.country_id
                LEFT JOIN edt.regions_silver r on r.region_id = c.region_id
                GROUP BY r.region_id, r.region_name """)

df.write.format("delta").mode("overwrite").saveAsTable(table_name)
df.show()



# COMMAND ----------

# 2. Merged Analysis Table of Employee Details--Create edt.employee_merged_gold with everything merged together.  This is a common way to serve the data to other tools such as NoSQL reporting databases or elastic search for further analysis.  
table_name = f'edt.employee_merged_{layer}'
df = spark.sql(f"""SELECT 
                e.employee_id,
                e.first_name,
                e.last_name,
                e.email,
                e.phone_number,
                e.hire_date,
                e.job_id,
                j.min_salary as job_min_salary,
                j.max_salary as job_max_salary,
                e.salary,
                e.department_id,
                d.department_name,
                d.location_id,
                l.street_address,
                l.postal_code,
                l.city,
                l.state_province,
                l.country_id,
                c.country_name,
                c.region_id,
                r.region_name,
                e.manager_id,
                m.first_name as manager_first_name,
                m.last_name as manager_last_name,
                m.email as manager_email,
                m.phone_number as manager_phone_number,
                m.hire_date as manager_hire_date,
                m.job_id as manager_job_id,
                mj.min_salary as manager_job_min_salary,
                mj.max_salary as manager_job_max_salary,
                m.salary as manager_salary,
                m.department_id as manager_department_id,
                md.department_name as manager_department_name,
                md.location_id as manager_department_location_id,
                ml.street_address as manager_department_location_street_address,
                ml.postal_code as manager_department_location_postal_code,
                ml.city as manager_department_location_city,
                ml.state_province as manager_department_location_state_province,
                ml.country_id as manager_department_location_country_id,
                mc.country_name as manager_department_location_country_name,
                mc.region_id as manager_department_location_region_id,
                mr.region_name as manager_department_location_region_name
                FROM edt.employees_silver e
                LEFT JOIN edt.employees_silver m on m.manager_id = e.employee_id
                LEFT JOIN edt.jobs_silver j on e.job_id = j.job_id
                LEFT JOIN edt.jobs_silver mj on m.job_id = mj.job_id
                LEFT JOIN edt.departments_silver d on d.department_id = e.department_id
                LEFT JOIN edt.departments_silver md on m.department_id = md.department_id
                LEFT JOIN edt.locations_silver l on l.location_id = d.location_id
                LEFT JOIN edt.locations_silver ml on ml.location_id = md.location_id
                LEFT JOIN edt.countries_silver c on c.country_id = l.country_id
                LEFT JOIN edt.countries_silver mc on mc.country_id = ml.country_id
                LEFT JOIN edt.regions_silver r on r.region_id = c.region_id 
                LEFT JOIN edt.regions_silver mr on mr.region_id = mc.region_id""")
df.write.format("delta").mode("overwrite").saveAsTable(table_name)
df.show()





# COMMAND ----------

""" The gold layer consists of aggregations so we must use 'overwrite' which is idempotent."""

layer = 'gold'

# 3. Salary Analysis--Check if any employees are outside of salary ranges, and list them in this table
table_name = f'edt.employee_salary_exception_{layer}'
df = spark.sql(f"""SELECT e.salary, j.min_salary, j.max_salary
                FROM edt.employees_silver e
                LEFT JOIN edt.jobs_silver j on e.job_id = j.job_id
                WHERE e.salary < j.min_salary or e.salary > j.max_salary """)

df.write.format("delta").mode("overwrite").saveAsTable(table_name)
df.show()



# COMMAND ----------


# 4. Hire Analysis--Plot of hire date grouped by year.

table_name = f'edt.employee_hire_date_years_{layer}'
df = spark.sql(f"""SELECT extract(YEAR from e.hire_date) as hire_year, count(*) as num_employees
                FROM edt.employees_silver e
                GROUP BY extract(YEAR from e.hire_date) 
                ORDER BY hire_year """)

df.write.format("delta").mode("overwrite").saveAsTable(table_name)
df.show()

scatterplot=df.toPandas()
scatterplot.plot.scatter(x='hire_year', y='num_employees')
#df = ps.DataFrame([[5.1, 3.5, 0], [4.9, 3.0, 0], [7.0, 3.2, 1],
 #                  [6.4, 3.2, 1], [5.9, 3.0, 2]],
  #                columns=['length', 'width', 'species'])
#df.plot.scatter(x='length', y='width') 


# COMMAND ----------

# 5. Dependents Analysis--Count the number of depdenents.

table_name = f'edt.employee_dependents_{layer}'
df = spark.sql(f"""SELECT e.employee_id, e.first_name, e.last_name, count(*) as num_dependents
                FROM edt.employees_silver e
                LEFT JOIN edt.dependents_silver d on e.employee_id = d.employee_id
                GROUP BY 1, 2, 3
                ORDER BY e.last_name, e.first_name """)

df.write.format("delta").mode("overwrite").saveAsTable(table_name)

spark.sql('select * from edt.employee_dependents_gold').display()

# COMMAND ----------




