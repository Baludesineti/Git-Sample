# Databricks notebook source
spark.conf.set('fs.azure.account.key.optumadls2.blob.core.windows.net',dbutils.secrets.get(scope = "OptumScope",key = "adlsacesskey4"))

# COMMAND ----------

# MAGIC %run "/Workspace/Optum/Connectors"

# COMMAND ----------

# MAGIC %run "/Workspace/Optum/Generic"

# COMMAND ----------

sgrp_df = read_bronze_csv("subgroup")

# COMMAND ----------

# transformations
sgrp_df = sgrp_df.withColumn("subgrp_id",split(col("subgrp_id"),","))
sgrp_df = sgrp_df.withColumn("subgrp_id",explode(col("subgrp_id")))

# COMMAND ----------

write2sliver(sgrp_df,"subgroup_S.csv")