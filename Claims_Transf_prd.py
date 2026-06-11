# Databricks notebook source
spark.conf.set('fs.azure.account.key.optumadls2.blob.core.windows.net',dbutils.secrets.get(scope = "OptumScope",key = "adlsacesskey4"))

# COMMAND ----------

# MAGIC %run "/Workspace/Optum/Connectors"

# COMMAND ----------

# MAGIC %run "/Workspace/Optum/Generic"

# COMMAND ----------

clm_df = read_bronze_json("Claims")

# COMMAND ----------

clm_df = drop_columns(clm_df,["_id"])
clm_df = clm_df.replace("NaN",None)
clm_df = clm_df.fillna({"Claim_Or_Rejected":"N"})
clm_df = clm_df.withColumn("Claim_amount",clm_df['Claim_amount'].cast("integer"))
clm_df = clm_df.withColumn("claim_date",clm_df['claim_date'].cast("date"))

# COMMAND ----------

write2sliver(clm_df,"Claims_S.csv")

# COMMAND ----------

