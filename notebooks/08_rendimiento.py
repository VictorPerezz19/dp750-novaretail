# Databricks notebook source
# MAGIC %md
# MAGIC # 08 · Rendimiento y optimización (Bloque G)
# MAGIC
# MAGIC **Objetivo:** demostrar con medidas reales el efecto de las técnicas de optimización sobre una tabla de hechos grande.
# MAGIC
# MAGIC | Escenario | Descripción |
# MAGIC |---|---|
# MAGIC | `base` | Tabla sin clustering ni OPTIMIZE (se intenta generar muchos ficheros pequeños; en serverless el resultado fue de 42 ficheros) |
# MAGIC | `optimizada` | Misma tabla con **liquid clustering** `CLUSTER BY (fecha_pedido, region)` + `OPTIMIZE` + estadísticas |
# MAGIC
# MAGIC Se miden tres consultas (filtro selectivo, agregación y `SELECT *` frente a poda de columnas), **3 ejecuciones cada una**. En serverless no se puede desactivar la caché de resultados por configuración, por eso se informa también de la **primera ejecución (en frío)**, que es la más representativa.
# MAGIC Los tiempos se guardan en `ops.perf_resultados` para que el informe use datos y no impresiones.
# MAGIC
# MAGIC > Los datos son sintéticos y se generan aquí mismo con `spark.range`. Ajusta `filas` si el cupo de cómputo de Free Edition es limitado.

# COMMAND ----------

dbutils.widgets.text("catalog", "retail_dev", "Catálogo")
dbutils.widgets.text("filas", "20000000", "Filas de la tabla grande")
dbutils.widgets.text("ficheros", "1000", "Nº de ficheros pequeños (escenario base)")
catalog = dbutils.widgets.get("catalog")
filas = int(dbutils.widgets.get("filas"))
ficheros = int(dbutils.widgets.get("ficheros"))

spark.sql(f"USE CATALOG {catalog}")
spark.sql("CREATE SCHEMA IF NOT EXISTS perf COMMENT 'Tablas de pruebas de rendimiento (Bloque G)'")

# Sin caché de resultados para que cada medida sea real (puede no aplicar en todos los entornos).
for clave in ["spark.databricks.execution.resultCache.enabled", "use_cached_result"]:
    try:
        spark.conf.set(clave, "false")
    except Exception as e:
        print(f"(aviso) {clave} no configurable aquí: {type(e).__name__}")

spark.sql("""
CREATE TABLE IF NOT EXISTS ops.perf_resultados (
  escenario STRING, consulta STRING, ejecucion INT, segundos DOUBLE, filas_tabla BIGINT, ts TIMESTAMP)
COMMENT 'Tiempos de las pruebas de rendimiento del Bloque G'
""")
# La tabla solo contiene esta prueba: se reinicia para que el resumen no mezcle ejecuciones con otro volumen.
spark.sql("DELETE FROM ops.perf_resultados")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Generación de la tabla base (muchos ficheros pequeños, sin clustering)
# MAGIC Se desactivan `optimizeWrite` y `autoCompact` para reproducir el problema típico de los *small files*.

# COMMAND ----------

spark.sql("DROP TABLE IF EXISTS perf.fact_ventas_base")
spark.sql("""
CREATE TABLE perf.fact_ventas_base (
  venta_id BIGINT, cliente_id STRING, producto_id STRING, region STRING,
  fecha_pedido DATE, cantidad INT, precio_unitario DOUBLE, importe_neto DOUBLE,
  canal STRING, observaciones STRING, huella STRING)
TBLPROPERTIES ('delta.autoOptimize.optimizeWrite'='false', 'delta.autoOptimize.autoCompact'='false')
""")

from pyspark.sql import functions as F

regiones = F.array(*[F.lit(r) for r in ["Norte", "Sur", "Este", "Oeste", "Centro"]])
canales = F.array(*[F.lit(c) for c in ["web", "tienda", "app", "telefono"]])

df = (spark.range(filas)
      .withColumn("cliente_id", F.concat(F.lit("C"), F.lpad((F.col("id") % 500 + 1).cast("string"), 4, "0")))
      .withColumn("producto_id", F.concat(F.lit("P"), F.lpad((F.col("id") % 100 + 1).cast("string"), 3, "0")))
      .withColumn("region", regiones[(F.hash("id") % 5 + 5) % 5])
      .withColumn("fecha_pedido", F.expr("date_add(DATE'2025-01-01', cast(abs(hash(id * 7)) % 730 as int))"))
      .withColumn("cantidad", (F.abs(F.hash("id", F.lit(1))) % 10 + 1).cast("int"))
      .withColumn("precio_unitario", F.round(F.abs(F.hash("id", F.lit(2))) % 20000 / 100.0 + 1, 2))
      .withColumn("importe_neto", F.round(F.col("cantidad") * F.col("precio_unitario"), 2))
      .withColumn("canal", canales[(F.hash("id", F.lit(3)) % 4 + 4) % 4])
      .withColumn("observaciones", F.concat(F.lit("pedido sintético "), F.col("id").cast("string"),
                                            F.lit(" - texto de relleno para ensanchar la fila")))
      # Columna ancha y poco compresible (hashes): hace visible el coste de SELECT * y de leer ficheros de más.
      .withColumn("huella", F.concat(F.sha2(F.col("id").cast("string"), 256),
                                     F.sha2(F.concat(F.col("id").cast("string"), F.lit("a")), 256),
                                     F.sha2(F.concat(F.col("id").cast("string"), F.lit("b")), 256),
                                     F.sha2(F.concat(F.col("id").cast("string"), F.lit("c")), 256)))
      .withColumnRenamed("id", "venta_id")
      .select("venta_id", "cliente_id", "producto_id", "region", "fecha_pedido",
              "cantidad", "precio_unitario", "importe_neto", "canal", "observaciones", "huella"))

(df.repartition(ficheros).write.mode("append").saveAsTable("perf.fact_ventas_base"))

det = spark.sql("DESCRIBE DETAIL perf.fact_ventas_base").first()
print(f"Escenario base -> filas: {spark.table('perf.fact_ventas_base').count():,} | "
      f"ficheros: {det['numFiles']} | tamaño: {det['sizeInBytes']/1024/1024:.1f} MB")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Escenario optimizado: liquid clustering + OPTIMIZE + estadísticas

# COMMAND ----------

spark.sql("DROP TABLE IF EXISTS perf.fact_ventas_opt")
spark.sql("""
CREATE TABLE perf.fact_ventas_opt CLUSTER BY (fecha_pedido, region)
AS SELECT * FROM perf.fact_ventas_base
""")
spark.sql("OPTIMIZE perf.fact_ventas_opt")
spark.sql("ANALYZE TABLE perf.fact_ventas_opt COMPUTE STATISTICS FOR ALL COLUMNS")

det2 = spark.sql("DESCRIBE DETAIL perf.fact_ventas_opt").first()
print(f"Escenario optimizado -> ficheros: {det2['numFiles']} | tamaño: {det2['sizeInBytes']/1024/1024:.1f} MB | "
      f"clustering: {det2['clusteringColumns']}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Medición: 3 consultas × 3 ejecuciones × 2 escenarios
# MAGIC * **Q1** filtro selectivo (un mes y una región) → se beneficia de *data skipping* por clustering.
# MAGIC * **Q2** agregación mensual por región.
# MAGIC * **Q3a** `SELECT *` con filtro frente a **Q3b** solo las columnas necesarias (poda de columnas).
# MAGIC
# MAGIC El resultado se descarta con el sumidero `noop`, que fuerza a calcular todo sin depender de la salida.

# COMMAND ----------

import time
from datetime import datetime

CONSULTAS = {
    "Q1_filtro_selectivo": """
        SELECT cliente_id, SUM(importe_neto) AS total
        FROM {t} WHERE fecha_pedido BETWEEN DATE'2025-03-01' AND DATE'2025-03-31' AND region = 'Norte'
        GROUP BY cliente_id""",
    "Q2_agregacion_mensual": """
        SELECT date_trunc('month', fecha_pedido) AS mes, region, COUNT(*) AS lineas, SUM(importe_neto) AS ventas
        FROM {t} GROUP BY 1, 2""",
    "Q3a_select_estrella": """
        SELECT * FROM {t} WHERE fecha_pedido BETWEEN DATE'2025-06-01' AND DATE'2025-06-30' AND region = 'Sur'""",
    "Q3b_solo_columnas": """
        SELECT venta_id, importe_neto FROM {t} WHERE fecha_pedido BETWEEN DATE'2025-06-01' AND DATE'2025-06-30' AND region = 'Sur'""",
}
ESCENARIOS = {"base": "perf.fact_ventas_base", "optimizada": "perf.fact_ventas_opt"}

filas_resultado = []
for escenario, tabla in ESCENARIOS.items():
    for nombre, sql in CONSULTAS.items():
        for n in (1, 2, 3):
            t0 = time.perf_counter()
            spark.sql(sql.format(t=tabla)).write.format("noop").mode("overwrite").save()
            seg = round(time.perf_counter() - t0, 3)
            filas_resultado.append((escenario, nombre, n, seg, filas, datetime.now()))
            print(f"{escenario:11s} {nombre:24s} ejecución {n}: {seg:7.3f} s")

spark.createDataFrame(filas_resultado,
    "escenario string, consulta string, ejecucion int, segundos double, filas_tabla long, ts timestamp"
).write.mode("append").saveAsTable("ops.perf_resultados")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Resumen comparativo
# MAGIC La primera ejecución incluye arranque y lectura en frío; por eso se informa también la **mediana** de las 3.

# COMMAND ----------

display(spark.sql(f"""
WITH m AS (
  SELECT consulta, escenario, ROUND(MEDIAN(segundos), 2) AS mediana_s, ROUND(MIN(segundos), 2) AS mejor_s,
         ROUND(MAX(CASE WHEN ejecucion = 1 THEN segundos END), 2) AS primera_s
  FROM ops.perf_resultados WHERE filas_tabla = {filas} GROUP BY consulta, escenario)
SELECT b.consulta,
       b.primera_s AS base_1a_ejecucion_s, o.primera_s AS optimizada_1a_ejecucion_s,
       b.mediana_s AS base_mediana_s, o.mediana_s AS optimizada_mediana_s,
       ROUND(b.mediana_s / NULLIF(o.mediana_s, 0), 2) AS mejora_x_mediana,
       ROUND(b.primera_s / NULLIF(o.primera_s, 0), 2) AS mejora_x_primera
FROM m b JOIN m o ON b.consulta = o.consulta AND b.escenario = 'base' AND o.escenario = 'optimizada'
ORDER BY b.consulta
"""))

# COMMAND ----------

display(spark.sql("DESCRIBE HISTORY perf.fact_ventas_opt"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Lectura de resultados (para el informe)
# MAGIC * Compara **número de ficheros** (base vs optimizada) y el efecto en Q1: menos ficheros leídos gracias al clustering.
# MAGIC * Q3a vs Q3b muestra el coste de `SELECT *`: la poda de columnas reduce los bytes leídos.
# MAGIC * Para la evidencia visual abre **Query History / Query Profile** de cada ejecución y compara *files read*, *bytes read* y *files pruned*.
# MAGIC * En Free Edition (serverless con Photon) las diferencias en tablas pequeñas pueden ser modestas; se reportan tal y como salen.
# MAGIC
# MAGIC **Limpieza:** `DROP SCHEMA perf CASCADE` cuando termines la evidencia, para no consumir almacenamiento.
