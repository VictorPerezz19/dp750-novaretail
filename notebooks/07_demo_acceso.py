# Databricks notebook source
# MAGIC %md
# MAGIC # 07 · Demostración de acceso por rol (Bloque B)
# MAGIC
# MAGIC Dos modos:
# MAGIC - **`preparar`** (lo ejecuta un administrador): asigna una región a una identidad en `ops.acl_usuario_region`.
# MAGIC - **`consultar`** (lo ejecuta un Job con *Run as* = service principal analista): comprueba lo que ve un analista:
# MAGIC   solo su región, datos personales enmascarados y **sin acceso** a las capas bronze/silver/ops.
# MAGIC
# MAGIC El identificador del service principal (Application ID) **no se guarda en el repositorio**: se pasa como parámetro.

# COMMAND ----------

dbutils.widgets.text("catalog", "retail_dev", "Catálogo")
dbutils.widgets.dropdown("modo", "consultar", ["preparar", "consultar"], "Modo")
dbutils.widgets.text("usuario", "", "Identidad (solo modo preparar)")
dbutils.widgets.text("region", "Norte", "Región (solo modo preparar)")
catalog = dbutils.widgets.get("catalog")
modo = dbutils.widgets.get("modo")
spark.sql(f"USE CATALOG {catalog}")

# COMMAND ----------

if modo == "preparar":
    usuario, region = dbutils.widgets.get("usuario").strip(), dbutils.widgets.get("region").strip()
    assert usuario and region, "Indica usuario y región"
    spark.sql("DELETE FROM ops.acl_usuario_region WHERE usuario = :u", args={"u": usuario})
    spark.sql("INSERT INTO ops.acl_usuario_region VALUES (:u, :r)", args={"u": usuario, "r": region})
    display(spark.sql("SELECT * FROM ops.acl_usuario_region"))
    dbutils.notebook.exit("preparado")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Modo consultar: lo que ve el analista

# COMMAND ----------

print("Identidad que ejecuta:", spark.sql("SELECT current_user()").first()[0])

# COMMAND ----------

# 1) Row filter: solo debe aparecer la región asignada
display(spark.sql("SELECT region, count(*) AS lineas, round(sum(importe_neto), 2) AS ventas_netas FROM gold.fact_ventas GROUP BY region ORDER BY region"))

# COMMAND ----------

# 2) Column mask: email y teléfono enmascarados
display(spark.sql("SELECT cliente_id, nombre, email, telefono, region FROM gold.dim_cliente WHERE es_actual LIMIT 5"))

# COMMAND ----------

# 3) Mínimo privilegio: sin acceso a las demás capas
for tabla in ["silver.pedidos_limpios", "bronze.pedidos_raw", "ops.dq_metricas"]:
    try:
        n = spark.table(tabla).count()
        print(f"AVISO: {tabla}: acceso permitido ({n} filas) — NO esperado")
    except Exception as e:
        print(f"OK: {tabla}: acceso denegado (esperado) -> {type(e).__name__}")
