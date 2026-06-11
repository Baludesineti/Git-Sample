# Databricks notebook source
spark.conf.set('fs.azure.account.key.optumadls2.blob.core.windows.net',dbutils.secrets.get(scope = "OptumScope",key = "adlsacesskey4"))

# COMMAND ----------

# MAGIC %run "/Workspace/Optum/Connectors"

# COMMAND ----------

# MAGIC %run "/Workspace/Optum/Generic"

# COMMAND ----------

list_bronze_file()

# COMMAND ----------

hos_df = read_bronze_csv("Hospital")

# COMMAND ----------

df_row_columns(hos_df)

# COMMAND ----------

check_missing_values(hos_df,hos_df.columns)

# COMMAND ----------

check_string_as_nan(hos_df)

# COMMAND ----------

display_data(hos_df)

# COMMAND ----------

check_duplicate(hos_df,hos_df.columns)

# COMMAND ----------

hos_df = hos_df.replace("NaN",None)

# COMMAND ----------

display(hos_df)

# COMMAND ----------

# Actual Tansformation
hos_df = hos_df.fillna({"state":"UT"})
hos_df = hos_df.replace("New Delhi","Delhi")

# COMMAND ----------

display(hos_df)

# COMMAND ----------

