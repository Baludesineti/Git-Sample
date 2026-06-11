# Databricks notebook source
spark.conf.set('fs.azure.account.key.optumadls2.blob.core.windows.net',dbutils.secrets.get(scope = "OptumScope",key = "adlsacesskey4"))

# COMMAND ----------

# MAGIC %run "/Workspace/Optum/Connectors"

# COMMAND ----------

# MAGIC %run "/Workspace/Optum/Generic"

# COMMAND ----------

list_sliver_file()

# COMMAND ----------

hos = read_sliver_csv("Hospital_S")
grp = read_sliver_csv("group_S")
sgrp = read_sliver_csv("subgroup_S")
dis = read_sliver_csv("Disease_S")
clm = read_sliver_csv("Claims_S")
pat = read_sliver_csv("Patient_S")
sub = read_sliver_csv("Subscribers_S")

# COMMAND ----------

display(grp.limit(3))

# COMMAND ----------

display(sgrp.limit(3))

# COMMAND ----------

# 1st join
grp_sgrp = grp.join(sgrp, grp.grp_id == sgrp.subgrp_id, "inner")

# COMMAND ----------

display(grp_sgrp.limit(3))

# COMMAND ----------

display(hos.limit(3))

# COMMAND ----------

display(pat.limit(3))

# COMMAND ----------

#2nd join 
hos_pat = hos.join(pat, hos.Hospital_id == pat.hospital_id, "inner")

# COMMAND ----------

display(hos_pat.limit(3))

# COMMAND ----------

# 3rd join
hos_pat_clm = hos_pat.join(clm, hos_pat.Patient_id == clm.patient_id, "inner")

# COMMAND ----------

display(hos_pat_clm.limit(3))

# COMMAND ----------

display(sub.limit(3))

# COMMAND ----------

#4th join 
sub_hos_pat_clm= sub.join(hos_pat_clm, sub.sub_id == hos_pat_clm.SUB_ID, "inner")

# COMMAND ----------

display(sub_hos_pat_clm.limit(3))

# COMMAND ----------

display(grp_sgrp.limit(3))

# COMMAND ----------

# 5th join final join
optum_df = sub_hos_pat_clm.join(grp_sgrp, sub_hos_pat_clm.Subgrp_id == grp_sgrp.subgrp_sk, "inner")

# COMMAND ----------

display(optum_df)

# COMMAND ----------

write2gold(optum_df,"Final_optum_G.csv")