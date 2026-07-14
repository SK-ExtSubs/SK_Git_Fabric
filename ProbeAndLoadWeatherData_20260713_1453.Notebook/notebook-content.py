# Fabric notebook source


# CELL ********************

import json, traceback

workspace_id = "711eed57-ea19-407a-8e80-246840b7175f"
lakehouse_id = "ec72b23d-42d0-4a1e-9b3d-797d7a3b14d6"
table_name = "weather_data"
paths = [
    "/lakehouse/default/Files/weather.parquet",
    "Files/weather.parquet",
    f"abfss://{workspace_id}@onelake.dfs.fabric.microsoft.com/{lakehouse_id}/Files/weather.parquet",
    "abfss://WebIngestFabric_20260713_1419@onelake.dfs.fabric.microsoft.com/WebIngestLakehouse_20260713_1419.lakehouse/Files/weather.parquet",
]
results = []
df = None
chosen_path = None
for path in paths:
    try:
        candidate = spark.read.parquet(path)
        count = candidate.count()
        df = candidate
        chosen_path = path
        results.append({"path": path, "status": "ok", "rows": count})
        break
    except Exception as exc:
        results.append({"path": path, "status": "failed", "error": str(exc)[:1000]})

if df is None:
    message = json.dumps({"status": "no_readable_source", "results": results})
    try:
        notebookutils.notebook.exit(message)
    except NameError:
        mssparkutils.notebook.exit(message)

try:
    (df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(table_name))
    table_rows = spark.table(table_name).count()
    message = json.dumps({"status": "created", "table": table_name, "rows": table_rows, "sourcePath": chosen_path, "probeResults": results})
except Exception as exc:
    message = json.dumps({"status": "write_failed", "table": table_name, "sourcePath": chosen_path, "probeResults": results, "error": str(exc)[:2000], "traceback": traceback.format_exc()[-4000:]})

try:
    notebookutils.notebook.exit(message)
except NameError:
    mssparkutils.notebook.exit(message)

