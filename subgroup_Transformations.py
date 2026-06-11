# Databricks notebook source
spark.conf.set('fs.azure.account.key.optumadls2.blob.core.windows.net',dbutils.secrets.get(scope = "OptumScope",key = "adlsacesskey4"))

# COMMAND ----------

# MAGIC %run "/Workspace/Optum/Connectors"

# COMMAND ----------

# MAGIC %run "/Workspace/Optum/Generic"

# COMMAND ----------

list_bronze_file()

# COMMAND ----------

sgrp_df = read_bronze_csv("subgroup")

# COMMAND ----------

df_row_columns(sgrp_df)

# COMMAND ----------

check_missing_values(sgrp_df,sgrp_df.columns)

# COMMAND ----------

check_string_as_nan(sgrp_df)

# COMMAND ----------

display_data(sgrp_df)

# COMMAND ----------

sgrp_df = sgrp_df.withColumn("subgrp_id",split(col("subgrp_id"),","))

# COMMAND ----------

display(sgrp_df)

# COMMAND ----------

sgrp_df = sgrp_df.withColumn("subgrp_id",explode(col("subgrp_id")))

# COMMAND ----------

display(sgrp_df)

# COMMAND ----------

