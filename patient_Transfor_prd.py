# Databricks notebook source
spark.conf.set('fs.azure.account.key.optumadls2.blob.core.windows.net',dbutils.secrets.get(scope = "OptumScope",key = "adlsacesskey4"))

# COMMAND ----------

# MAGIC %run "/Workspace/Optum/Connectors"

# COMMAND ----------

# MAGIC %run "/Workspace/Optum/Generic"

# COMMAND ----------

pat_df = read_bronze_csv("Patient_records")

# COMMAND ----------

# Actual Tansformation
pat_df = pat_df.fillna({"Patient_name":"Visitor/NA"})
pat_df = pat_df.withColumn("Patient_Age", (months_between(current_date(),pat_df.patient_birth_date)/12).cast("integer"))
pat_df = pat_df.drop("patient_birth_date")

# COMMAND ----------

write2sliver(pat_df,"Patient_S.csv")