# Databricks notebook source
spark.conf.set('fs.azure.account.key.optumadls2.blob.core.windows.net',dbutils.secrets.get(scope = "OptumScope",key = "adlsacesskey4"))

# COMMAND ----------

def install_libraries():
    from pyspark.sql.functions import col, lit , sum
    from pyspark.sql import DataFrameWriter
    print("required libraries installed")

# COMMAND ----------

def sample_data(df):
    display(df.limit(5))
    return "Sample data"

# COMMAND ----------

def list_bronze_file():
    display(dbutils.fs.ls("wasbs://optumdata@optumadls2.blob.core.windows.net/Medallion/Bronze"))
    return "bronze file list"

# COMMAND ----------

def list_sliver_file():
    display(dbutils.fs.ls("wasbs://optumdata@optumadls2.blob.core.windows.net/Medallion/Sliver"))
    return "sliver file list"

# COMMAND ----------

def list_glod_file():
    display(dbutils.fs.ls("wasbs://optumdata@optumadls2.blob.core.windows.net/Medallion/Gold"))
    return "gold file list"

# COMMAND ----------

def read_bronze_csv(df):
    data = spark.read.csv("wasbs://optumdata@optumadls2.blob.core.windows.net/Medallion/Bronze/"+df+".csv",header=True,inferSchema=True,escape='"')
    print("Data Read Successfully")
    return data

# COMMAND ----------

def read_bronze_json(df):
    data = spark.read.json("wasbs://optumdata@optumadls2.blob.core.windows.net/Medallion/Bronze/"+df+".json")
    print("Data Read Successfully")
    return data

# COMMAND ----------

def read_sliver_csv(df):
    data = spark.read.csv("wasbs://optumdata@optumadls2.blob.core.windows.net/Medallion/Sliver/"+df+".csv",header=True,inferSchema=True,escape='"')
    print("Data Read Successfully")
    return data

# COMMAND ----------

def read_glod_csv(df):
    data = spark.read.csv("wasbs://optumdata@optumadls2.blob.core.windows.net/Medallion/Gold/"+df+".csv",header=True,inferSchema=True,escape='"')
    print("Data Read Successfully")
    return data

# COMMAND ----------

def write2sqldatabase(df,table_name):
    server = dbutils.secrets.get(scope="optumscope",key="azuresqlserver")
    port = "1433"
    database = "optumdb"
    db_properties = {"user":dbutils.secrets.get(scope="optumscope",key="azuresqlserveruser"),
                     "password":dbutils.secrets.get(scope="optumscope",key="azuresqlserpass")}
    serverurl = "jdbc:sqlserver://{0}:{1};database={2}".format(server, port, database)
    df.write.jdbc(url=serverurl, table=table_name, mode="overwrite", properties=db_properties)
    print("**********Data written to SQL Database**********")
    return "Data written to SQL Database"

# COMMAND ----------

def write2sliver(df,file_name):
    sliver_path = "wasbs://optumdata@optumadls2.blob.core.windows.net/Medallion/Sliver/"
    temp_path = f"{sliver_path}/output_temp"
    final_path = f"{sliver_path}/{file_name}"
    df.write.mode("overwrite").option("header","true").csv(temp_path)
    files = dbutils.fs.ls(temp_path)
    csv_file = [file.path for file in files if file.path.endswith(".csv")][0]
    dbutils.fs.mv(csv_file,final_path)
    dbutils.fs.rm(temp_path,recurse=True)
    print("File written to Sliver")

# COMMAND ----------

def write2gold(df,file_name):
    gold_path = "wasbs://optumdata@optumadls2.blob.core.windows.net/Medallion/Gold/"
    temp_path = f"{gold_path}/output_temp"
    final_path = f"{gold_path}/{file_name}"
    df.write.mode("overwrite").option("header","true").csv(temp_path)
    files = dbutils.fs.ls(temp_path)
    csv_file = [file.path for file in files if file.path.endswith(".csv")][0]
    dbutils.fs.mv(csv_file,final_path)
    dbutils.fs.rm(temp_path,recurse=True)
    print("File written to Gold")