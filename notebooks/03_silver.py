# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Silver: limpieza, calidad y cuarentena (Bloques C y E)
# MAGIC
# MAGIC Procesa el lote `dia` de bronze:
# MAGIC 1. **Tipado y normalización** (fechas, números, mayúsculas, espacios, vacíos → `NULL`).
# MAGIC 2. **Deduplicación** por clave de negocio (R7), conservando la versión más reciente.
# MAGIC 3. **Reglas de calidad** sobre los pedidos (R1–R5). Cada registro recibe el primer motivo de rechazo.
# MAGIC    - Válidos → `silver.pedidos_limpios` con `MERGE` (idempotente).
# MAGIC    - Inválidos → `silver.cuarentena_pedidos` con el motivo y el registro original.
# MAGIC 4. **Métricas** por regla en `ops.dq_metricas`.
# MAGIC
# MAGIC Re-ejecutar el mismo día no duplica nada: la cuarentena del día se reemplaza y los `MERGE` ignoran lo ya cargado.

# COMMAND ----------

import os
import sys

sys.path.append(os.path.abspath("../src"))

from pyspark.sql import functions as F

from calidad import (REGEX_EMAIL, REGLAS_PEDIDOS, aplicar_reglas, deduplicar, marcar_existencia,
                     registrar_log, registrar_metricas, texto_o_nulo)

dbutils.widgets.text("catalog", "retail_dev", "Catálogo")
dbutils.widgets.text("dia", "0", "Día (lote)")
catalog = dbutils.widgets.get("catalog")
dia = int(dbutils.widgets.get("dia"))
spark.sql(f"USE CATALOG {catalog}")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Clientes

# COMMAND ----------

b_cli = spark.table("bronze.clientes_raw").where(F.col("_dia") == dia)
n_cli = b_cli.count()
if n_cli:
    cli = (b_cli.select(
        texto_o_nulo("cliente_id").alias("cliente_id"),
        F.initcap(texto_o_nulo("nombre")).alias("nombre"),
        F.lower(texto_o_nulo("email")).alias("email"),
        texto_o_nulo("telefono").alias("telefono"),
        F.initcap(texto_o_nulo("ciudad")).alias("ciudad"),
        F.initcap(texto_o_nulo("region")).alias("region"),
        F.initcap(texto_o_nulo("segmento")).alias("segmento"),
        F.expr("try_to_date(fecha_alta)").alias("fecha_alta"),
        F.expr("try_to_timestamp(fecha_actualizacion)").alias("fecha_actualizacion"),
        "_dia")
        .withColumn("email_valido", F.coalesce(F.col("email").rlike(REGEX_EMAIL), F.lit(False))))
    cli = deduplicar(cli.where("cliente_id IS NOT NULL"), ["cliente_id"], "fecha_actualizacion")
    cli.createOrReplaceTempView("stg_clientes")
    spark.sql("""
        MERGE INTO silver.clientes_limpios t USING stg_clientes s ON t.cliente_id = s.cliente_id
        WHEN MATCHED AND s.fecha_actualizacion > t.fecha_actualizacion THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *""")
    emails_malos = cli.where("NOT email_valido").count()
    registrar_metricas(spark, catalog, dia, "clientes", n_cli,
                       [("R6_email_invalido", "aviso", emails_malos)])
    print(f"clientes: {n_cli} en bronze, {emails_malos} con email inválido (aviso R6)")
else:
    print("Sin clientes en este lote")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Productos

# COMMAND ----------

b_prod = spark.table("bronze.productos_raw").where(F.col("_dia") == dia)
n_prod = b_prod.count()
if n_prod:
    prod = (b_prod.select(
        texto_o_nulo("producto_id").alias("producto_id"),
        texto_o_nulo("nombre").alias("nombre"),
        F.initcap(texto_o_nulo("categoria")).alias("categoria"),
        F.expr("try_cast(precio AS DECIMAL(10,2))").alias("precio"),
        F.expr("try_cast(activo AS BOOLEAN)").alias("activo"),
        F.expr("try_to_timestamp(fecha_actualizacion)").alias("fecha_actualizacion"),
        "_dia"))
    prod = deduplicar(prod.where("producto_id IS NOT NULL"), ["producto_id"], "fecha_actualizacion")
    prod.createOrReplaceTempView("stg_productos")
    spark.sql("""
        MERGE INTO silver.productos_limpios t USING stg_productos s ON t.producto_id = s.producto_id
        WHEN MATCHED AND s.fecha_actualizacion > t.fecha_actualizacion THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *""")
    print(f"productos: {n_prod} en bronze")
else:
    print("Sin productos en este lote")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Pedidos: tipado, deduplicación y reglas de calidad

# COMMAND ----------

b_ped = spark.table("bronze.pedidos_raw").where(F.col("_dia") == dia)
n_ped = b_ped.count()
columnas_crudas = [c for c in b_ped.columns if not c.startswith("_")]

if n_ped:
    ped = (b_ped.select(
        F.to_json(F.struct(*columnas_crudas)).alias("registro_original"),
        texto_o_nulo("pedido_id").alias("pedido_id"),
        F.expr("try_cast(linea AS INT)").alias("linea"),
        texto_o_nulo("cliente_id").alias("cliente_id"),
        texto_o_nulo("producto_id").alias("producto_id"),
        F.lower(texto_o_nulo("canal")).alias("canal"),
        F.expr("try_cast(cantidad AS INT)").alias("cantidad"),
        F.expr("try_cast(precio_unitario AS DECIMAL(10,2))").alias("precio_unitario"),
        F.expr("try_cast(descuento AS DECIMAL(4,2))").alias("descuento"),
        F.expr("try_to_date(fecha_pedido)").alias("fecha_pedido"),
        F.lower(texto_o_nulo("estado")).alias("estado"),
        F.expr("try_to_timestamp(fecha_actualizacion)").alias("fecha_actualizacion"),
        F.get_json_object("_rescued_data", "$.cupon").alias("cupon"),   # columna nueva del día 3
        "_dia", "_source_file"))

    # R7: duplicados exactos de clave (pedido_id, linea) dentro del lote. Las filas sin clave no se deduplican.
    con_clave = ped.where("pedido_id IS NOT NULL AND linea IS NOT NULL")
    sin_clave = ped.where("pedido_id IS NULL OR linea IS NULL")
    dedup = deduplicar(con_clave, ["pedido_id", "linea"], "fecha_actualizacion")
    duplicados = con_clave.count() - dedup.count()
    candidatos = dedup.unionByName(sin_clave)

    # R4: integridad referencial contra silver
    candidatos = marcar_existencia(candidatos, spark.table("silver.clientes_limpios"), "cliente_id", "cliente_existe")
    candidatos = marcar_existencia(candidatos, spark.table("silver.productos_limpios"), "producto_id", "producto_existe")
    evaluados = aplicar_reglas(candidatos, REGLAS_PEDIDOS)   # sin cache(): no está soportado en serverless

    validos = evaluados.where("motivo_rechazo IS NULL")
    rechazados = evaluados.where("motivo_rechazo IS NOT NULL")

    # Cuarentena (se reemplaza la del día para que re-ejecutar no duplique)
    spark.sql(f"DELETE FROM silver.cuarentena_pedidos WHERE _dia = {dia}")
    (rechazados.select("registro_original", "motivo_rechazo", "_dia", "_source_file",
                       F.current_timestamp().alias("rechazado_ts"))
     .write.mode("append").saveAsTable("silver.cuarentena_pedidos"))

    # Válidos → silver con MERGE: nuevos se insertan, modificados (fecha_actualizacion mayor) se actualizan, repetidos se ignoran
    validos.select("pedido_id", "linea", "cliente_id", "producto_id", "canal", "cantidad", "precio_unitario",
                   "descuento", "fecha_pedido", "estado", "cupon", "fecha_actualizacion", "_dia") \
           .createOrReplaceTempView("stg_pedidos")
    spark.sql("""
        MERGE INTO silver.pedidos_limpios t USING stg_pedidos s
          ON t.pedido_id = s.pedido_id AND t.linea = s.linea
        WHEN MATCHED AND s.fecha_actualizacion > t.fecha_actualizacion THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *""")

    # Métricas de calidad
    por_regla = {r["motivo_rechazo"]: r["n"] for r in rechazados.groupBy("motivo_rechazo").agg(F.count("*").alias("n")).collect()}
    filas = [(nombre, "cuarentena", por_regla.get(nombre, 0)) for nombre, _ in REGLAS_PEDIDOS]
    filas.append(("R7_duplicados_en_lote", "deduplicado", duplicados))
    n_validos = validos.count()
    filas.append(("VALIDOS", "silver", n_validos))
    registrar_metricas(spark, catalog, dia, "pedidos", n_ped, filas)
    print(f"pedidos: {n_ped} en bronze · {duplicados} duplicados · {sum(por_regla.values())} rechazados · {n_validos} válidos")
else:
    print("Sin pedidos en este lote")

registrar_log(spark, catalog, dia, "03_silver", "OK", f"pedidos={n_ped} clientes={n_cli} productos={n_prod}")

# COMMAND ----------

# Evidencia: motivos de rechazo del lote y métricas registradas
display(spark.sql(f"SELECT motivo_rechazo, count(*) AS registros FROM silver.cuarentena_pedidos WHERE _dia = {dia} GROUP BY 1 ORDER BY 1"))
display(spark.sql(f"SELECT entidad, regla, accion, registros, total_entrada FROM ops.dq_metricas WHERE dia = {dia} ORDER BY run_ts DESC, entidad, regla LIMIT 20"))
