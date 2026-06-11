# Databricks notebook source
spark.conf.set('fs.azure.account.key.optumadls2.blob.core.windows.net',dbutils.secrets.get(scope = "OptumScope",key = "adlsacesskey4"))

# COMMAND ----------

# MAGIC %run "/Workspace/Optum/Connectors"

# COMMAND ----------

# MAGIC %run "/Workspace/Optum/Generic"

# COMMAND ----------

list_bronze_file()

# COMMAND ----------

grp_df = read_bronze_csv("group")

# COMMAND ----------

df_row_columns(grp_df)

# COMMAND ----------

check_missing_values(grp_df,grp_df.columns)

# COMMAND ----------

check_string_as_nan(grp_df)

# COMMAND ----------

grp_df.select("zip_code").filter(col("zip_code").rlike("[A-Za-z]")).show()

# COMMAND ----------

display_data(grp_df)

# COMMAND ----------

check_duplicate(grp_df,grp_df.columns)

# COMMAND ----------



# COMMAND ----------

