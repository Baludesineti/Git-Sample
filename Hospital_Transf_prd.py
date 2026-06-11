# Databricks notebook source
spark.conf.set('fs.azure.account.key.optumadls2.blob.core.windows.net',dbutils.secrets.get(scope = "OptumScope",key = "adlsacesskey4"))

# COMMAND ----------

# MAGIC %run "/Workspace/Optum/Connectors"

# COMMAND ----------

# MAGIC %run "/Workspace/Optum/Generic"

# COMMAND ----------

hos_df = read_bronze_csv("Hospital")

# COMMAND ----------

# Actual Tansformation
hos_df = hos_df.replace("NaN",None)
hos_df = hos_df.fillna({"state":"UT"})
hos_df = hos_df.replace("New Delhi","Delhi")

# COMMAND ----------

write2sliver(hos_df,"Hospital_S.csv")