# Databricks notebook source
# MAGIC %md
# MAGIC # 05 · Reconciliación y validaciones post-carga (Bloques E y F)
# MAGIC
# MAGIC Compara lo que hay en el lakehouse con el **manifiesto esperado** que escribió el generador
# MAGIC (`landing/control/esperado_diaN.json`). Si algo no cuadra, el notebook lanza una excepción y el Job falla
# MAGIC (lo que activa la tarea de alerta y permite probar el *repair run*).
# MAGIC
# MAGIC Comprobaciones: líneas únicas en `fact_ventas`, clientes y versiones SCD2, rechazos por regla de calidad,
# MAGIC claves duplicadas y huérfanas en gold.

# COMMAND ----------

import json
import os
import sys

sys.path.append(os.path.abspath("../src"))

from calidad import registrar_log

dbutils.widgets.text("catalog", "retail_dev", "Catálogo")
dbutils.widgets.text("dia", "0", "Día (lote)")
catalog = dbutils.widgets.get("catalog")
dia = int(dbutils.widgets.get("dia"))
spark.sql(f"USE CATALOG {catalog}")

ruta = f"/Volumes/{catalog}/landing/control/esperado_dia{dia}.json"
with open(ruta, encoding="utf-8") as f:
    esperado = json.load(f)

resultados = []   # (comprobación, esperado, real, ok)


def comprobar(nombre, esp, real):
    resultados.append((nombre, esp, real, esp == real))


def escalar(sql):
    return spark.sql(sql).first()[0]


# COMMAND ----------

comprobar("fact_ventas: líneas únicas acumuladas",
          esperado["lineas_unicas_acumuladas"], escalar("SELECT count(*) FROM gold.fact_ventas"))
comprobar("fact_ventas: claves (pedido_id, linea) duplicadas",
          0, escalar("SELECT count(*) FROM (SELECT pedido_id, linea FROM gold.fact_ventas GROUP BY 1, 2 HAVING count(*) > 1)"))
comprobar("fact_ventas: líneas sin cliente en dim_cliente",
          0, escalar("""SELECT count(*) FROM gold.fact_ventas f
                        LEFT JOIN gold.dim_cliente c ON f.cliente_sk = c.cliente_sk WHERE c.cliente_sk IS NULL"""))
comprobar("silver.pedidos_limpios = fact_ventas",
          escalar("SELECT count(*) FROM silver.pedidos_limpios"), escalar("SELECT count(*) FROM gold.fact_ventas"))

if "clientes_unicos_acumulados" in esperado:
    comprobar("dim_cliente: clientes vigentes",
              esperado["clientes_unicos_acumulados"], escalar("SELECT count(*) FROM gold.dim_cliente WHERE es_actual"))
if "versiones_scd2_acumuladas" in esperado:
    comprobar("dim_cliente: versiones SCD2 acumuladas",
              esperado["versiones_scd2_acumuladas"], escalar("SELECT count(*) FROM gold.dim_cliente"))
comprobar("dim_cliente: clientes con más de una versión vigente",
          0, escalar("SELECT count(*) FROM (SELECT cliente_id FROM gold.dim_cliente WHERE es_actual GROUP BY 1 HAVING count(*) > 1)"))

# Rechazos por regla: se comparan por prefijo (R1, R2…) porque el generador y silver nombran igual solo el prefijo
if "rechazos_esperados_por_regla" in esperado:
    reales = {r["regla"]: r["n"] for r in spark.sql(
        f"SELECT split(motivo_rechazo, '_')[0] AS regla, count(*) AS n FROM silver.cuarentena_pedidos WHERE _dia = {dia} GROUP BY 1").collect()}
    for regla, n_esp in esperado["rechazos_esperados_por_regla"].items():
        prefijo = regla.split("_")[0]
        comprobar(f"cuarentena día {dia}: {prefijo}", n_esp, reales.get(prefijo, 0))
    comprobar(f"cuarentena día {dia}: total", esperado["rechazos_esperados_total"], sum(reales.values()))
elif dia in (0, 1, 3):
    comprobar(f"cuarentena día {dia}: sin rechazos", 0,
              escalar(f"SELECT count(*) FROM silver.cuarentena_pedidos WHERE _dia = {dia}"))

if esperado.get("columna_nueva"):
    col = esperado["columna_nueva"]
    comprobar(f"schema drift: columna '{col}' presente en silver", True, col in spark.table("silver.pedidos_limpios").columns)
    comprobar(f"schema drift: líneas con {col} informado en día {dia}", esperado["lineas_validas_unicas"],
              escalar(f"SELECT count(*) FROM silver.pedidos_limpios WHERE _dia = {dia} AND {col} IS NOT NULL"))

# COMMAND ----------

informe = spark.createDataFrame(
    [(n, str(e), str(r), "OK" if ok else "FALLO") for n, e, r, ok in resultados],
    "comprobacion string, esperado string, real string, resultado string")
display(informe)

fallos = [n for n, _, _, ok in resultados if not ok]
registrar_log(spark, catalog, dia, "05_checks", "OK" if not fallos else "FALLO",
              f"{len(resultados) - len(fallos)}/{len(resultados)} comprobaciones OK" + (f"; fallos: {fallos}" if fallos else ""))
if fallos:
    raise AssertionError(f"Reconciliación día {dia} fallida en {len(fallos)} comprobaciones: {fallos}")
print(f"Reconciliación día {dia}: {len(resultados)} comprobaciones OK")
