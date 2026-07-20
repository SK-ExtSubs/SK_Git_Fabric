# Fabric notebook source


# CELL ********************

import json, traceback
from pyspark.sql import functions as F

table_name = "weather_data"
insert_date = "2026-07-14"
workspace_id = "711eed57-ea19-407a-8e80-246840b7175f"
lakehouse_id = "ec72b23d-42d0-4a1e-9b3d-797d7a3b14d6"
delta_path = f"abfss://{workspace_id}@onelake.dfs.fabric.microsoft.com/{lakehouse_id}/Tables/{table_name}"

result = {"table": table_name, "insertDate": insert_date, "method": None}
try:
    spark.sql(f"ALTER TABLE {table_name} ADD COLUMNS (Insert_Date DATE)")
except Exception as exc:
    # Column may already exist; continue and populate it.
    result["alterNote"] = str(exc)[:500]

try:
    spark.sql(f"UPDATE {table_name} SET Insert_Date = DATE '{insert_date}'")
    result["method"] = "sql_update"
except Exception as sql_exc:
    result["sqlUpdateError"] = str(sql_exc)[:1000]
    df = spark.read.format("delta").load(delta_path)
    df2 = df.withColumn("Insert_Date", F.to_date(F.lit(insert_date)))
    df2.cache()
    row_count = df2.count()
    (df2.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(delta_path))
    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    spark.sql(f"CREATE TABLE {table_name} USING DELTA LOCATION '{delta_path}'")
    result["method"] = "rewrite_delta_path"
    result["rewriteRows"] = row_count

verify = spark.table(table_name)
row_count = verify.count()
null_count = verify.where("Insert_Date IS NULL").count()
wrong_count = verify.where(f"Insert_Date <> DATE '{insert_date}'").count()
columns = verify.columns
result.update({
    "rows": row_count,
    "nullInsertDateRows": null_count,
    "wrongInsertDateRows": wrong_count,
    "columns": columns,
    "schema": verify.schema.simpleString()
})

try:
    notebookutils.notebook.exit(json.dumps(result))
except NameError:
    mssparkutils.notebook.exit(json.dumps(result))

