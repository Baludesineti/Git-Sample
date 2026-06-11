# Databricks notebook source
spark.conf.set('fs.azure.account.key.optumadls2.dfs.core.windows.net',dbutils.secrets.get(scope = "OptumScope",key = "adlsacesskey4"))

# COMMAND ----------

display(dbutils.secrets.listScopes())

# COMMAND ----------

display(dbutils.secrets.list("OptumScope"))

# COMMAND ----------

display(dbutils.fs.ls("abfss://optumdata@optumadls2.dfs.core.windows.net/Medallion/Bronze/"))

# COMMAND ----------

df = spark.read.csv("abfss://optumdata@optumadls2.dfs.core.windows.net/Medallion/Bronze/disease.csv",header = True, inferSchema = True)
display(df)

# COMMAND ----------

display(dbutils.fs.ls("abfss://optumdata@optumadls2.dfs.core.windows.net/Medallion/Gold/"))

# COMMAND ----------

csv_path = "abfss://optumdata@optumadls2.dfs.core.windows.net/Medallion/Gold/Final_optum_G.csv"
df =spark.read.option("header","true").option("inferScheam","true").csv(csv_path)

# COMMAND ----------

display(df.limit(5))

# COMMAND ----------

# DBTITLE 1,Cell 9
table_name = "dev.gold.optum_g_ext"
normalized_cols = []
seen = {}
for col in df.columns:
    base = col.strip().lower().replace(" ", "_")
    if base in seen:
        seen[base] += 1
        normalized_cols.append(f"{base}_{seen[base]}")
    else:
        seen[base] = 0
        normalized_cols.append(base)

cleaned_df = df.toDF(*normalized_cols)
cleaned_df.write.format("delta").mode("overwrite").saveAsTable(table_name)

# COMMAND ----------

# DBTITLE 1,Cell 10
# MAGIC %sql
# MAGIC create external table if not exists dev.gold.optum_g_ext
# MAGIC using delta
# MAGIC location 'abfss://optumdata@optumadls2.dfs.core.windows.net/Medallion/Gold/optum_delta'

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from dev.gold.optum_g_ext limit 5

# COMMAND ----------

# MAGIC %sql
# MAGIC update dev.gold.optum_g_ext set state = "Union Teritory" where state = "UT";

# COMMAND ----------

# MAGIC %sql
# MAGIC describe history dev.gold.optum_g_ext;

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from dev.gold.optum_g_ext version as of 1;

# COMMAND ----------

# MAGIC %sql
# MAGIC Select * from dev.gold.hospital limit 5;

# COMMAND ----------

# MAGIC %sql
# MAGIC create table dev.gold.hospital_tb_scd_2(
# MAGIC     hospital_id string,
# MAGIC     hospital_name string,
# MAGIC     city string,
# MAGIC     state string,
# MAGIC     country string,
# MAGIC     start_date timestamp,
# MAGIC     end_date timestamp,
# MAGIC     is_active string
# MAGIC );

# COMMAND ----------

# MAGIC %sql
# MAGIC Select * from dev.gold.hospital_tb_scd_2;

# COMMAND ----------

# MAGIC %sql
# MAGIC insert into dev.gold.hospital_tb_scd_2
# MAGIC select hospital_id,
# MAGIC        hospital_name,
# MAGIC        city,
# MAGIC        state,
# MAGIC        country,
# MAGIC        current_timestamp() as start_date,
# MAGIC        null as end_date,
# MAGIC        'Y' as is_active
# MAGIC from dev.gold.hospital;

# COMMAND ----------

# MAGIC %sql
# MAGIC Select * from dev.gold.hospital_tb_scd_2;

# COMMAND ----------

# MAGIC %sql
# MAGIC update dev.gold.hospital set hospital_name = "New Global Apollo Hospitals - Bannerghatta Road"
# MAGIC where hospital_id = "H1019";

# COMMAND ----------

# MAGIC %sql  --logic for scd2
# MAGIC MERGE INTO dev.gold.hospital_tb_scd_2 AS target
# MAGIC USING (
# MAGIC     SELECT hospital_id, hospital_name, city, state, country
# MAGIC     FROM dev.gold.hospital     
# MAGIC ) AS source
# MAGIC ON target.hospital_id = source.hospital_id 
# MAGIC AND target.is_active = 'Y' 
# MAGIC
# MAGIC WHEN MATCHED AND (target.hospital_name <> source.hospital_name) THEN 
# MAGIC     -- Deactivate old record and set end date
# MAGIC     UPDATE SET target.end_date = current_date(), target.is_active = 'N';
# MAGIC
# MAGIC -- Step 2: Insert the new version of changed records
# MAGIC INSERT INTO dev.gold.hospital_tb_scd_2 (hospital_id, hospital_name, city, state, country, start_date, end_date, is_active)
# MAGIC SELECT source.hospital_id, source.hospital_name, source.city, source.state, source.country, 
# MAGIC        current_date(), NULL, 'Y'
# MAGIC FROM dev.gold.hospital AS source
# MAGIC LEFT JOIN dev.gold.hospital_tb_scd_2 AS target
# MAGIC ON source.hospital_id = target.hospital_id 
# MAGIC AND target.is_active = 'Y'  -- Only check active records
# MAGIC WHERE target.hospital_id IS NULL;  -- Ensure new record is inserted

# COMMAND ----------

# MAGIC %sql
# MAGIC Select * from dev.gold.hospital_tb_scd_2 where hospital_id = "H1019";

# COMMAND ----------

# MAGIC %sql
# MAGIC Select * from dev.gold.hospital

# COMMAND ----------

# MAGIC %sql
# MAGIC optimize dev.gold.hospital

# COMMAND ----------

# MAGIC %sql
# MAGIC Select * from dev.gold.hospital

# COMMAND ----------

# MAGIC %sql
# MAGIC optimize dev.gold.hospital zorder by (Hospital_id)

# COMMAND ----------

# MAGIC %sql
# MAGIC Select * from dev.gold.hospital where Hospital_id = "H1019"

# COMMAND ----------

