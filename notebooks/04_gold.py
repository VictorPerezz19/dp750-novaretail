# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Gold: modelo dimensional e ingesta incremental (Bloque D)
# MAGIC
# MAGIC | Tabla | Técnica |
# MAGIC |---|---|
# MAGIC | `dim_cliente` | **SCD tipo 2** con `MERGE`: si cambian ciudad, región o segmento se cierra la versión vigente y se abre otra |
# MAGIC | `dim_producto` | **SCD tipo 1** con `MERGE`: se sobrescribe el último valor |
# MAGIC | `fact_ventas` | `MERGE` por `(pedido_id, linea)`: inserta nuevos, actualiza modificados, ignora repetidos |
# MAGIC | `mart_*` | 3 data marts reconstruidos desde la tabla de hechos |
# MAGIC
# MAGIC El proceso es **idempotente**: ejecutar dos veces el mismo día deja exactamente el mismo estado.

# COMMAND ----------

import os
import sys

sys.path.append(os.path.abspath("../src"))

from calidad import registrar_log

dbutils.widgets.text("catalog", "retail_dev", "Catálogo")
dbutils.widgets.text("dia", "0", "Día (lote)")
catalog = dbutils.widgets.get("catalog")
dia = int(dbutils.widgets.get("dia"))
spark.sql(f"USE CATALOG {catalog}")

# COMMAND ----------
# MAGIC %md
# MAGIC ## dim_cliente · SCD tipo 2

# COMMAND ----------

spark.sql(f"SELECT * FROM silver.clientes_limpios WHERE _dia = {dia}").createOrReplaceTempView("stg_c")

# La fila con merge_key = cliente_id cierra la versión vigente (si ha cambiado) o inserta clientes nuevos.
# La fila con merge_key = NULL no casa nunca: inserta la nueva versión de los clientes que cambiaron.
spark.sql("""
MERGE INTO gold.dim_cliente t
USING (
    SELECT s.cliente_id AS merge_key, s.*, DATE'1900-01-01' AS desde_calc
    FROM stg_c s
    UNION ALL
    SELECT NULL AS merge_key, s.*, to_date(s.fecha_actualizacion) AS desde_calc
    FROM stg_c s JOIN gold.dim_cliente d ON s.cliente_id = d.cliente_id AND d.es_actual
    WHERE NOT (s.ciudad <=> d.ciudad AND s.region <=> d.region AND s.segmento <=> d.segmento)
) u
ON t.cliente_id = u.merge_key AND t.es_actual
WHEN MATCHED AND NOT (t.ciudad <=> u.ciudad AND t.region <=> u.region AND t.segmento <=> u.segmento) THEN
    UPDATE SET t.es_actual = false, t.valido_hasta = to_date(u.fecha_actualizacion)
WHEN NOT MATCHED THEN
    INSERT (cliente_id, nombre, email, telefono, ciudad, region, segmento, valido_desde, valido_hasta, es_actual)
    VALUES (u.cliente_id, u.nombre, u.email, u.telefono, u.ciudad, u.region, u.segmento, u.desde_calc, NULL, true)
""")

# COMMAND ----------
# MAGIC %md
# MAGIC ## dim_producto · SCD tipo 1

# COMMAND ----------

spark.sql(f"SELECT * FROM silver.productos_limpios WHERE _dia = {dia}").createOrReplaceTempView("stg_p")
spark.sql("""
MERGE INTO gold.dim_producto t USING stg_p s ON t.producto_id = s.producto_id
WHEN MATCHED AND s.fecha_actualizacion > t.fecha_actualizacion THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""")

# COMMAND ----------
# MAGIC %md
# MAGIC ## fact_ventas · MERGE incremental

# COMMAND ----------

# Cada línea se asocia a la versión del cliente vigente en la fecha del pedido (join "as-of" sobre el SCD2)
spark.sql(f"""
SELECT p.pedido_id, p.linea, d.cliente_sk, p.cliente_id, p.producto_id, d.region, p.canal,
       p.cantidad, p.precio_unitario, p.descuento,
       CAST(p.cantidad * p.precio_unitario AS DECIMAL(12,2)) AS importe_bruto,
       CAST(p.cantidad * p.precio_unitario * (1 - p.descuento) AS DECIMAL(12,2)) AS importe_neto,
       CAST(p.cantidad * p.precio_unitario * (1 - p.descuento) * 0.21 AS DECIMAL(12,2)) AS iva,
       p.fecha_pedido, p.estado, p.cupon, p.fecha_actualizacion
FROM silver.pedidos_limpios p
JOIN gold.dim_cliente d
  ON p.cliente_id = d.cliente_id
 AND p.fecha_pedido >= d.valido_desde
 AND p.fecha_pedido < coalesce(d.valido_hasta, DATE'9999-12-31')
WHERE p._dia = {dia}
""").createOrReplaceTempView("stg_f")

spark.sql("""
MERGE INTO gold.fact_ventas t USING stg_f s
  ON t.pedido_id = s.pedido_id AND t.linea = s.linea
WHEN MATCHED AND s.fecha_actualizacion > t.fecha_actualizacion THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Data marts (3)

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE TABLE gold.mart_ventas_mensuales
COMMENT 'Ventas netas por mes, categoría y canal (excluye devoluciones)' AS
SELECT date_format(f.fecha_pedido, 'yyyy-MM') AS anio_mes, p.categoria, f.canal,
       count(DISTINCT f.pedido_id) AS pedidos, sum(f.cantidad) AS unidades,
       sum(f.importe_neto) AS ventas_netas, sum(f.iva) AS iva
FROM gold.fact_ventas f JOIN gold.dim_producto p ON f.producto_id = p.producto_id
WHERE f.estado <> 'devuelto'
GROUP BY 1, 2, 3
""")

spark.sql("""
CREATE OR REPLACE TABLE gold.mart_valor_cliente
COMMENT 'RFM por cliente: recencia, frecuencia y valor monetario con puntuaciones 1-4' AS
WITH base AS (
    SELECT cliente_id, max(fecha_pedido) AS ultima_compra,
           count(DISTINCT pedido_id) AS frecuencia, sum(importe_neto) AS valor_monetario
    FROM gold.fact_ventas WHERE estado <> 'devuelto' GROUP BY cliente_id)
SELECT b.cliente_id, c.segmento, c.region, b.ultima_compra,
       datediff(current_date(), b.ultima_compra) AS recencia_dias, b.frecuencia, b.valor_monetario,
       ntile(4) OVER (ORDER BY b.ultima_compra) AS r_score,
       ntile(4) OVER (ORDER BY b.frecuencia) AS f_score,
       ntile(4) OVER (ORDER BY b.valor_monetario) AS m_score
FROM base b JOIN gold.dim_cliente c ON b.cliente_id = c.cliente_id AND c.es_actual
""")

spark.sql("""
CREATE OR REPLACE TABLE gold.mart_rendimiento_region
COMMENT 'Ventas, ticket medio y % de devoluciones por región y canal' AS
SELECT region, canal, count(DISTINCT pedido_id) AS pedidos,
       sum(CASE WHEN estado <> 'devuelto' THEN importe_neto END) AS ventas_netas,
       round(sum(CASE WHEN estado <> 'devuelto' THEN importe_neto END) / count(DISTINCT pedido_id), 2) AS ticket_medio,
       round(100 * count_if(estado = 'devuelto') / count(*), 2) AS pct_lineas_devueltas
FROM gold.fact_ventas GROUP BY region, canal
""")

registrar_log(spark, catalog, dia, "04_gold", "OK", "dims, fact y marts actualizados")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Evidencias de la carga incremental

# COMMAND ----------

# Qué hizo el MERGE de este lote sobre fact_ventas (inserts / updates) y sobre dim_cliente (SCD2)
display(spark.sql("""
SELECT version, timestamp, operation,
       operationMetrics.numTargetRowsInserted AS insertadas,
       operationMetrics.numTargetRowsUpdated AS actualizadas,
       operationMetrics.numTargetRowsDeleted AS borradas,
       operationMetrics.numSourceRows AS filas_origen
FROM (DESCRIBE HISTORY gold.fact_ventas) WHERE operation = 'MERGE' ORDER BY version DESC"""))
display(spark.sql("""
SELECT version, timestamp, operation,
       operationMetrics.numTargetRowsInserted AS insertadas,
       operationMetrics.numTargetRowsUpdated AS actualizadas
FROM (DESCRIBE HISTORY gold.dim_cliente) WHERE operation = 'MERGE' ORDER BY version DESC"""))

# COMMAND ----------

# Totales actuales
display(spark.sql("""
SELECT (SELECT count(*) FROM gold.fact_ventas) AS lineas_fact,
       (SELECT count(*) FROM gold.dim_cliente) AS versiones_cliente,
       (SELECT count(*) FROM gold.dim_cliente WHERE es_actual) AS clientes_vigentes,
       (SELECT count(*) FROM gold.dim_producto) AS productos"""))
