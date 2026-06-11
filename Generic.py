# Databricks notebook source
spark.conf.set('fs.azure.account.key.optumadls2.blob.core.windows.net',dbutils.secrets.get(scope = "OptumScope",key = "adlsacesskey4"))

# COMMAND ----------

def df_row_columns(df):
    c = df.count(), len(df.columns)
    return c


# COMMAND ----------

from pyspark.sql.functions import *

# COMMAND ----------

def display_data(df):
    return display(df.limit(20))

# COMMAND ----------

def remove_emojis(df, col):
    df = df.withColumn(col,regexp_replace(F.col(col), r"[^\x00-\x7F]", ""))
    return df

# COMMAND ----------

def check_missing_values(df,ls_col):
    missing_values = {}
    for i in ls_col:
        a = df.filter(col(i).isNull()).count()
        missing_values[i] = a
    return missing_values

# COMMAND ----------

def check_missing_values_percent(df,ls_cl):
    global missing_values_percentage_less_then_75
    global missing_values_percentage_more_then_75
    missing_values_percentage_less_then_75 = {}
    missing_values_percentage_more_then_75 = {}
    b = df.count()
    for i in ls_cl:
        a = df.filter(col(i).isNull()).count()
        c = (a/b) * 100
        if c >= 75:
            missing_values_percentage_more_then_75[i] = c
        else:
            missing_values_percentage_less_then_75[i] = c
    return ({"missing_values_percentage_more_then_75:": missing_values_percentage_more_then_75,
             "missing_values_percentage_less_then_75:":missing_values_percentage_less_then_75})

# COMMAND ----------

def drop_columns(df,ls_cl):
    for i in ls_cl:
        df = df.drop(i)
        print("columns dropped:", i)
    return df

# COMMAND ----------

def check_duplicate(df,ls_cl):
    a = df.select(ls_cl).distinct().count()
    b = df.count()
    if a == b:
        print("No duplicates")
    else:
        c = b - a
        print("there are", c, "duplicates")

# COMMAND ----------

def check_string_as_nan(df):
    result = {}
    for i in df.columns:
        result[i] = df.filter(col(i).like("%NaN%")).count()
    print(result)

# COMMAND ----------

def check_all_values_str(df,col):
    for i in col:
        strng = df.filter(col(i).rlike("[A-Za-z]")).show()
    return strng

# COMMAND ----------

def check_all_values_num(df,col):
    for i in col:
        nums = df.filter(~col(i).rlike("[A-Za-z]")).show()
    return nums
