# Databricks notebook source
spark.conf.set('fs.azure.account.key.optumadls2.blob.core.windows.net',dbutils.secrets.get(scope = "OptumScope",key = "adlsacesskey4"))

# COMMAND ----------

# MAGIC %run "/Workspace/Optum/Connectors"

# COMMAND ----------

# MAGIC %run "/Workspace/Optum/Generic"

# COMMAND ----------

list_bronze_file()

# COMMAND ----------

pat_df = read_bronze_csv("Patient_records")

# COMMAND ----------

df_row_columns(pat_df)

# COMMAND ----------

check_missing_values(pat_df,pat_df.columns)

# COMMAND ----------

check_string_as_nan(pat_df)

# COMMAND ----------

check_duplicate(pat_df,pat_df.columns)

# COMMAND ----------

display(pat_df)

# COMMAND ----------

# Actual Tansformation
pat_df = pat_df.fillna({"Patient_name":"Visitor/NA"})
pat_df = pat_df.withColumn("Patient_Age", (months_between(current_date(),pat_df.patient_birth_date)/12).cast("integer"))
pat_df = pat_df.drop("patient_birth_date")

# COMMAND ----------

display(pat_df)

# COMMAND ----------

