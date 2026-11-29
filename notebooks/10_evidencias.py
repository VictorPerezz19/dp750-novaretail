# Databricks notebook source
# MAGIC %md
# MAGIC # 10 · Consultas de evidencia (solo lectura)
# MAGIC
# MAGIC Consultas de comprobación sobre el estado actual del lakehouse, pensadas para documentar la ejecución
# MAGIC (informe y capturas). **No modifica ningún dato.** Ejecútalo después de cargar los días 0–3.

# COMMAND ----------

dbutils.widgets.text("catalog", "retail_dev", "Catálogo")
catalog = dbutils.widgets.get("catalog")
spark.sql(f"USE CATALOG {catalog}")

# COMMAND ----------
# MAGIC %md
# MAGIC ## 1. Volumen por capa y por lote (bronze → silver → gold)
# MAGIC
# MAGIC En silver, `_dia` es el lote que originó la **última versión** de cada línea: si un lote posterior actualiza una
# MAGIC línea (MERGE), esa línea pasa a contar en el lote nuevo. Por eso los totales de silver suman las líneas únicas de gold.

# COMMAND ----------

display(spark.sql("""
SELECT 'bronze.pedidos_raw' AS tabla, _dia AS dia, count(*) AS filas FROM bronze.pedidos_raw GROUP BY _dia
UNION ALL SELECT 'silver.pedidos_limpios (lote de la última versión)', _dia, count(*) FROM silver.pedidos_limpios GROUP BY _dia
UNION ALL SELECT 'silver.cuarentena_pedidos', _dia, count(*) FROM silver.cuarentena_pedidos GROUP BY _dia
ORDER BY tabla, dia
"""))

# COMMAND ----------

display(spark.sql("""
SELECT 'gold.fact_ventas' AS tabla, count(*) AS filas FROM gold.fact_ventas
UNION ALL SELECT 'gold.dim_cliente (todas las versiones)', count(*) FROM gold.dim_cliente
UNION ALL SELECT 'gold.dim_cliente (vigentes)', count(*) FROM gold.dim_cliente WHERE es_actual
UNION ALL SELECT 'gold.dim_producto', count(*) FROM gold.dim_producto
"""))

# COMMAND ----------
# MAGIC %md
# MAGIC ## 2. Calidad de datos: métricas por lote y regla

# COMMAND ----------

display(spark.sql("""
SELECT dia, entidad, regla, accion, registros, total_entrada
FROM ops.dq_metricas
WHERE run_ts = (SELECT max(run_ts) FROM ops.dq_metricas m WHERE m.dia = ops.dq_metricas.dia)
ORDER BY dia, entidad, regla
"""))

# COMMAND ----------

display(spark.sql("""
SELECT motivo_rechazo, count(*) AS lineas_en_cuarentena
FROM silver.cuarentena_pedidos GROUP BY motivo_rechazo ORDER BY lineas_en_cuarentena DESC
"""))

# COMMAND ----------
# MAGIC %md
# MAGIC ## 3. SCD tipo 2: clientes con más de una versión

# COMMAND ----------

display(spark.sql("""
SELECT cliente_sk, cliente_id, ciudad, region, segmento, valido_desde, valido_hasta, es_actual
FROM gold.dim_cliente
WHERE cliente_id IN (SELECT cliente_id FROM gold.dim_cliente GROUP BY cliente_id HAVING count(*) > 1)
ORDER BY cliente_id, valido_desde
LIMIT 20
"""))

# COMMAND ----------
# MAGIC %md
# MAGIC ## 4. Marts de negocio

# COMMAND ----------

display(spark.sql("SELECT * FROM gold.mart_rendimiento_region ORDER BY region, canal"))

# COMMAND ----------

display(spark.sql("SELECT * FROM gold.mart_ventas_mensuales ORDER BY anio_mes, categoria, canal LIMIT 20"))

# COMMAND ----------
# MAGIC %md
# MAGIC ## 5. Historial Delta de `fact_ventas` (un MERGE por lote)

# COMMAND ----------

display(spark.sql("""
SELECT version, timestamp, operation,
       operationMetrics['numTargetRowsInserted'] AS insertadas,
       operationMetrics['numTargetRowsUpdated'] AS actualizadas,
       operationMetrics['numOutputRows'] AS filas_salida
FROM (DESCRIBE HISTORY gold.fact_ventas) ORDER BY version
"""))

# COMMAND ----------
# MAGIC %md
# MAGIC ## 6. Registro de ejecuciones del pipeline

# COMMAND ----------

display(spark.sql("SELECT run_ts, dia, tarea, estado, detalle FROM ops.log_ejecuciones ORDER BY run_ts"))

# COMMAND ----------
# MAGIC %md
# MAGIC ## 7. Seguridad: lo que ve el usuario actual
# MAGIC
# MAGIC Con el row filter (`gold.fn_filtro_region`) y las máscaras de columna activos, un usuario sin privilegios
# MAGIC especiales solo ve sus regiones y los datos personales enmascarados.

# COMMAND ----------

display(spark.sql("""
SELECT current_user() AS usuario, region, count(*) AS lineas, round(sum(importe_neto), 2) AS ventas_netas
FROM gold.fact_ventas GROUP BY region ORDER BY region
"""))

# COMMAND ----------

display(spark.sql("SELECT cliente_id, nombre, email, telefono, region FROM gold.dim_cliente WHERE es_actual LIMIT 5"))

# COMMAND ----------
# MAGIC %md
# MAGIC ## 8. Rendimiento (Bloque G): resultados medidos y estado físico de las tablas
# MAGIC
# MAGIC Requiere haber ejecutado `08_rendimiento`. Si ya se limpió el esquema `perf`, estas celdas no devuelven datos.

# COMMAND ----------

display(spark.sql("""
SELECT consulta, escenario,
       round(min_by(segundos, ejecucion), 2) AS primera_ejecucion_s,
       round(percentile(segundos, 0.5), 2) AS mediana_s,
       max(filas_tabla) AS filas_tabla
FROM ops.perf_resultados GROUP BY consulta, escenario ORDER BY consulta, escenario
"""))

# COMMAND ----------

for t in ["perf.fact_ventas_base", "perf.fact_ventas_opt"]:
    try:
        display(spark.sql(f"DESCRIBE DETAIL {t}").select("name", "numFiles", "sizeInBytes", "clusteringColumns"))
    except Exception as e:
        print(f"{t}: no disponible ({type(e).__name__})")
