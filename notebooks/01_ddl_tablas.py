# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Catálogo, esquemas y tablas (Bloque A)
# MAGIC
# MAGIC Crea la organización de objetos en Unity Catalog. Es **idempotente** (`IF NOT EXISTS`), por lo que se puede
# MAGIC ejecutar en cualquier entorno (`retail_dev`, `retail_prod`) cambiando solo el parámetro `catalog`.
# MAGIC
# MAGIC **Convenciones de nombres**
# MAGIC - Catálogo: `retail_<entorno>` · Esquemas: capa medallion (`bronze`, `silver`, `gold`) + `landing` (entrada) + `ops` (operación).
# MAGIC - Tablas: minúsculas con guiones bajos. Bronze `<entidad>_raw`; silver `<entidad>_limpios`; gold `dim_*`, `fact_*`, `mart_*`.
# MAGIC - Columnas técnicas con prefijo `_` (`_dia`, `_source_file`, `_ingest_ts`).
# MAGIC
# MAGIC **Managed vs external**: todas las tablas y volumes son **managed**. El ciclo de vida (borrado de ficheros al
# MAGIC hacer `DROP`) lo gobierna Unity Catalog y no se necesita storage propio; Free Edition no permite locations externas.

# COMMAND ----------

dbutils.widgets.text("catalog", "retail_dev", "Catálogo")
catalog = dbutils.widgets.get("catalog")

spark.sql(f"CREATE CATALOG IF NOT EXISTS {catalog} COMMENT 'NovaRetail - proyecto final DP-750'")
for esquema, comentario in {
    "landing": "Zona de aterrizaje: volumes con ficheros crudos",
    "bronze": "Datos originales sin transformar (Auto Loader)",
    "silver": "Datos limpios, tipados y validados",
    "gold": "Modelo dimensional y data marts para consumo",
    "ops": "Métricas de calidad y registro de ejecuciones",
}.items():
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{esquema} COMMENT '{comentario}'")

spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.landing.entrada COMMENT 'Ficheros CSV y JSON por día'")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.landing.control COMMENT 'Manifiestos esperados y checkpoints de Auto Loader'")

# COMMAND ----------

ddl = [
    # ---------------------------------------------------------------- silver
    f"""CREATE TABLE IF NOT EXISTS {catalog}.silver.clientes_limpios (
        cliente_id STRING COMMENT 'Clave de negocio del cliente',
        nombre STRING COMMENT 'Nombre y apellidos (ficticios)',
        email STRING COMMENT 'Email (dato personal ficticio)',
        telefono STRING COMMENT 'Teléfono (dato personal ficticio)',
        ciudad STRING, region STRING, segmento STRING,
        fecha_alta DATE, fecha_actualizacion TIMESTAMP,
        email_valido BOOLEAN COMMENT 'R6: formato de email correcto (aviso, no rechaza)',
        _dia INT COMMENT 'Lote que originó la última versión')
        COMMENT 'Clientes tipados y deduplicados (última versión por cliente_id)'""",
    f"""CREATE TABLE IF NOT EXISTS {catalog}.silver.productos_limpios (
        producto_id STRING, nombre STRING, categoria STRING,
        precio DECIMAL(10,2), activo BOOLEAN, fecha_actualizacion TIMESTAMP, _dia INT)
        COMMENT 'Productos tipados y deduplicados'""",
    f"""CREATE TABLE IF NOT EXISTS {catalog}.silver.pedidos_limpios (
        pedido_id STRING, linea INT, cliente_id STRING, producto_id STRING, canal STRING,
        cantidad INT, precio_unitario DECIMAL(10,2), descuento DECIMAL(4,2),
        fecha_pedido DATE, estado STRING, cupon STRING, fecha_actualizacion TIMESTAMP, _dia INT)
        COMMENT 'Líneas de pedido válidas; clave de negocio (pedido_id, linea)'""",
    f"""CREATE TABLE IF NOT EXISTS {catalog}.silver.cuarentena_pedidos (
        registro_original STRING COMMENT 'Fila original en JSON',
        motivo_rechazo STRING COMMENT 'Primera regla de calidad incumplida',
        _dia INT, _source_file STRING, rechazado_ts TIMESTAMP)
        COMMENT 'Líneas de pedido rechazadas por las reglas de calidad'""",
    # ------------------------------------------------------------------- ops
    f"""CREATE TABLE IF NOT EXISTS {catalog}.ops.dq_metricas (
        run_ts TIMESTAMP, dia INT, entidad STRING, regla STRING, accion STRING,
        registros BIGINT, total_entrada BIGINT)
        COMMENT 'Métricas de calidad por ejecución, entidad y regla'""",
    f"""CREATE TABLE IF NOT EXISTS {catalog}.ops.log_ejecuciones (
        run_ts TIMESTAMP, dia INT, tarea STRING, estado STRING, detalle STRING)
        COMMENT 'Registro de ejecuciones del pipeline'""",
    # ------------------------------------------------------------------ gold
    f"""CREATE TABLE IF NOT EXISTS {catalog}.gold.dim_cliente (
        cliente_sk BIGINT GENERATED ALWAYS AS IDENTITY COMMENT 'Clave sustituta por versión (SCD2)',
        cliente_id STRING COMMENT 'Clave de negocio',
        nombre STRING, email STRING COMMENT 'PII: enmascarado para analistas',
        telefono STRING COMMENT 'PII: enmascarado para analistas',
        ciudad STRING, region STRING, segmento STRING,
        valido_desde DATE, valido_hasta DATE COMMENT 'NULL = versión vigente',
        es_actual BOOLEAN)
        COMMENT 'Dimensión de clientes con histórico (SCD tipo 2 sobre ciudad, región y segmento)'""",
    f"""CREATE TABLE IF NOT EXISTS {catalog}.gold.dim_producto (
        producto_id STRING, nombre STRING, categoria STRING,
        precio DECIMAL(10,2), activo BOOLEAN, fecha_actualizacion TIMESTAMP, _dia INT)
        COMMENT 'Dimensión de productos (SCD tipo 1: se sobrescribe el último valor)'""",
    f"""CREATE TABLE IF NOT EXISTS {catalog}.gold.fact_ventas (
        pedido_id STRING, linea INT, cliente_sk BIGINT, cliente_id STRING, producto_id STRING,
        region STRING COMMENT 'Región del cliente en la fecha del pedido (usada por el row filter)',
        canal STRING, cantidad INT, precio_unitario DECIMAL(10,2), descuento DECIMAL(4,2),
        importe_bruto DECIMAL(12,2), importe_neto DECIMAL(12,2), iva DECIMAL(12,2),
        fecha_pedido DATE, estado STRING, cupon STRING, fecha_actualizacion TIMESTAMP)
        COMMENT 'Hechos de venta a nivel de línea de pedido'""",
]
for sentencia in ddl:
    spark.sql(sentencia)

spark.sql(f"""CREATE OR REPLACE TABLE {catalog}.gold.dim_fecha
    COMMENT 'Calendario 2025-2027' AS
    SELECT d AS fecha, year(d) AS anio, month(d) AS mes, date_format(d, 'yyyy-MM') AS anio_mes,
           dayofweek(d) AS dia_semana, quarter(d) AS trimestre
    FROM (SELECT explode(sequence(DATE'2025-01-01', DATE'2027-12-31', INTERVAL 1 DAY)) AS d)""")

# COMMAND ----------

# Evidencia: árbol de objetos creado
display(spark.sql(f"SHOW SCHEMAS IN {catalog}"))
for esquema in ["silver", "ops", "gold"]:
    display(spark.sql(f"SHOW TABLES IN {catalog}.{esquema}"))
display(spark.sql(f"SHOW VOLUMES IN {catalog}.landing"))

# COMMAND ----------

# Evidencia: una tabla managed (ver "Type = MANAGED" y la ubicación gestionada por Unity Catalog)
display(spark.sql(f"DESCRIBE EXTENDED {catalog}.gold.dim_cliente"))
