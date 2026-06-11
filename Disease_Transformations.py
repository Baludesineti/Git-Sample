# Databricks notebook source
spark.conf.set('fs.azure.account.key.optumadls2.blob.core.windows.net',dbutils.secrets.get(scope = "OptumScope",key = "adlsacesskey4"))

# COMMAND ----------

# MAGIC %run "/Workspace/Optum/Connectors"

# COMMAND ----------

# MAGIC %run "/Workspace/Optum/Generic"

# COMMAND ----------

list_bronze_file()

# COMMAND ----------

dis_df = read_bronze_csv("disease")

# COMMAND ----------

df_row_columns(dis_df)

# COMMAND ----------

check_missing_values(dis_df,dis_df.columns)

# COMMAND ----------

display_data(dis_df)

# COMMAND ----------

