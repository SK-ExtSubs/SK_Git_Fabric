# Fabric notebook source


# CELL ********************

import json, traceback
from pyspark.sql import functions as F

insert_date = "2026-07-14"
table_name = "weather_data"
temp_table = "weather_data_insert_date_tmp"
workspace_id = "711eed57-ea19-407a-8e80-246840b7175f"
lakehouse_id = "ec72b23d-42d0-4a1e-9b3d-797d7a3b14d6"
paths = [
    "/lakehouse/default/Tables/weather_data",
    f"abfss://{workspace_id}@onelake.dfs.fabric.microsoft.com/{lakehouse_id}/Tables/weather_data",
]
result = {"table": table_name, "insertDate": insert_date, "attempts": []}

try:
    spark.sql(f"DROP TABLE IF EXISTS {temp_table}")
except Exception as exc:
    result["dropTempNote"] = str(exc)[:500]

source_df = None
for source in ["table"] + paths:
    try:
        if source == "table":
            df = spark.table(table_name)
        else:
            df = spark.read.format("delta").load(source)
        cnt = df.count()
        source_df = df
        result["source"] = source
        result["sourceRows"] = cnt
        break
    except Exception as exc:
        result["attempts"].append({"source": source, "error": str(exc)[:1000]})

if source_df is None:
    try:
        notebookutils.notebook.exit(json.dumps({**result, "status": "failed_no_source"}))
    except NameError:
        mssparkutils.notebook.exit(json.dumps({**result, "status": "failed_no_source"}))

try:
    base_df = source_df.drop("Insert_Date") if "Insert_Date" in source_df.columns else source_df
    updated_df = base_df.withColumn("Insert_Date", F.to_date(F.lit(insert_date)))
    (updated_df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(temp_table))

    # Replace the logical lakehouse table with the updated temp table contents.
    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    spark.sql(f"CREATE TABLE {table_name} USING DELTA AS SELECT * FROM {temp_table}")
    spark.sql(f"DROP TABLE IF EXISTS {temp_table}")

    verify = spark.table(table_name)
    result.update({
        "status": "updated",
        "rows": verify.count(),
        "nullInsertDateRows": verify.where("Insert_Date IS NULL").count(),
        "wrongInsertDateRows": verify.where(f"Insert_Date <> DATE '{insert_date}'").count(),
        "columns": verify.columns,
        "schema": verify.schema.simpleString()
    })
except Exception as exc:
    result.update({"status": "failed_update", "error": str(exc)[:3000], "traceback": traceback.format_exc()[-5000:]})

try:
    notebookutils.notebook.exit(json.dumps(result))
except NameError:
    mssparkutils.notebook.exit(json.dumps(result))

