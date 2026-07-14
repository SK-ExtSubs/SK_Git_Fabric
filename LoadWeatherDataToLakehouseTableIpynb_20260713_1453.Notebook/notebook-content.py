# Fabric notebook source


# CELL ********************

from pyspark.sql import functions as F

workspace_id = "711eed57-ea19-407a-8e80-246840b7175f"
lakehouse_id = "ec72b23d-42d0-4a1e-9b3d-797d7a3b14d6"
table_name = "weather_data"
source_path = f"abfss://{workspace_id}@onelake.dfs.fabric.microsoft.com/{lakehouse_id}/Files/weather.parquet"
target_path = f"abfss://{workspace_id}@onelake.dfs.fabric.microsoft.com/{lakehouse_id}/Tables/{table_name}"

df = spark.read.parquet(source_path)
(df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(target_path))

spark.sql(f"DROP TABLE IF EXISTS {table_name}")
spark.sql(f"CREATE TABLE {table_name} USING DELTA LOCATION '{target_path}'")
row_count = spark.table(table_name).count()

try:
    notebookutils.notebook.exit(f"created {table_name} with {row_count} rows")
except NameError:
    mssparkutils.notebook.exit(f"created {table_name} with {row_count} rows")

