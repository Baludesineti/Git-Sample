# Databricks notebook source
spark.conf.set('fs.azure.account.key.optumadls2.blob.core.windows.net',dbutils.secrets.get(scope = "OptumScope",key = "adlsacesskey4"))

# COMMAND ----------

# MAGIC %run "/Workspace/Optum/Connectors"

# COMMAND ----------

# MAGIC %run "/Workspace/Optum/Generic"

# COMMAND ----------

sub_df = read_bronze_csv("subscriber")

# COMMAND ----------

sub_df = sub_df.fillna({"first_name":"Visitor/NA", "Elig_ind":"N"})
sub_df = sub_df.withColumn("Subscribe_age",(months_between(current_date(),col("Birth_date"))/12).cast("integer"))
sub_df = sub_df.drop("Birth_date")


# COMMAND ----------

sub_df = sub_df.withColumn("Subgrp_id",when((col("Subgrp_id").isNull()) & (col("sub_id") == "SUBID10022"),"S110") \
                                    .when((col("Subgrp_id").isNull()) & (col("sub_id") == "SUBID10049"),"S107") \
                                    .otherwise(col("Subgrp_id")))


# COMMAND ----------

write2sliver(sub_df,"Subscribers_S.csv")