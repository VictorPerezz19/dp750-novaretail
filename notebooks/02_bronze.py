# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Bronze: ingesta con Auto Loader (Bloque C)
# MAGIC
# MAGIC Lee los ficheros nuevos de `landing.entrada` y los guarda **tal cual llegan** (todo como texto) en tablas Delta
# MAGIC `bronze.*_raw`, añadiendo columnas técnicas de trazabilidad.
# MAGIC
# MAGIC - **Auto Loader** (`cloudFiles`) recuerda qué ficheros ya procesó (checkpoint): ejecutarlo dos veces no duplica datos.
# MAGIC - **Schema drift**: `schemaEvolutionMode = rescue`. Una columna nueva (p. ej. `cupon` el día 3) no rompe la carga y
# MAGIC   queda en `_rescued_data`.
# MAGIC - `trigger(availableNow=True)`: procesa lo pendiente y termina (apto para jobs).

# COMMAND ----------

from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "retail_dev", "Catálogo")
catalog = dbutils.widgets.get("catalog")
base = f"/Volumes/{catalog}/landing"


def ingerir(entidad: str, patron: str, formato: str, opciones: dict | None = None) -> None:
    destino = f"{catalog}.bronze.{entidad}_raw"
    checkpoint = f"{base}/control/_checkpoints/{entidad}"
    lector = (spark.readStream.format("cloudFiles")
              .option("cloudFiles.format", formato)
              .option("cloudFiles.schemaLocation", f"{checkpoint}/schema")
              .option("cloudFiles.schemaEvolutionMode", "rescue")
              .option("cloudFiles.inferColumnTypes", "false")
              .option("pathGlobFilter", patron)
              .option("recursiveFileLookup", "true"))
    for clave, valor in (opciones or {}).items():
        lector = lector.option(clave, valor)
    df = (lector.load(f"{base}/entrada")
          .withColumn("_source_file", F.col("_metadata.file_path"))
          .withColumn("_dia", F.regexp_extract("_source_file", r"dia=(\d+)", 1).cast("int"))
          .withColumn("_ingest_ts", F.current_timestamp()))
    (df.writeStream
       .option("checkpointLocation", f"{checkpoint}/ckpt")
       .trigger(availableNow=True)
       .toTable(destino)
       .awaitTermination())


ingerir("clientes", "clientes_*.csv", "csv", {"header": "true"})
ingerir("productos", "productos_*.json", "json")
ingerir("pedidos", "pedidos_*.csv", "csv", {"header": "true"})

# COMMAND ----------

# Evidencia: filas por tabla y por lote (_dia)
for entidad in ["clientes", "productos", "pedidos"]:
    print(f"--- bronze.{entidad}_raw")
    display(spark.table(f"{catalog}.bronze.{entidad}_raw")
            .groupBy("_dia").count().orderBy("_dia"))
