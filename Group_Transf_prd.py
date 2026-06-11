# Databricks notebook source
spark.conf.set('fs.azure.account.key.optumadls2.blob.core.windows.net',dbutils.secrets.get(scope = "OptumScope",key = "adlsacesskey4"))

# COMMAND ----------

# MAGIC %run "/Workspace/Optum/Connectors"

# COMMAND ----------

# MAGIC %run "/Workspace/Optum/Generic"

# COMMAND ----------

grp_df = read_bronze_csv("group")

# COMMAND ----------

grp_df.select("zip_code").filter(col("zip_code").rlike("[A-Za-z]")).show()

# COMMAND ----------

write2sliver(grp_df,"group_S.csv")

# COMMAND ----------

