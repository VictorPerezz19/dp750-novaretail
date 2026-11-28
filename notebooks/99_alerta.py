# Databricks notebook source
# MAGIC %md
# MAGIC # 99 · Alerta ante fallo (Bloque F)
# MAGIC
# MAGIC Se ejecuta solo cuando falla alguna tarea anterior del Job (`run_if: AT_LEAST_ONE_FAILED`).
# MAGIC Deja constancia en `ops.log_ejecuciones` con el identificador del run y, en un entorno real, aquí se
# MAGIC enviaría un aviso (webhook/email) usando un **secreto de Databricks**, nunca credenciales en el código.
# MAGIC En Free Edition basta con el registro + las notificaciones por email del propio Job.

# COMMAND ----------

import os
import sys

sys.path.append(os.path.abspath("../src"))

from calidad import registrar_log

dbutils.widgets.text("catalog", "retail_dev", "Catálogo")
dbutils.widgets.text("dia", "0", "Día (lote)")
dbutils.widgets.text("run_id", "", "ID del run del Job")
catalog = dbutils.widgets.get("catalog")
dia = int(dbutils.widgets.get("dia"))
run_id = dbutils.widgets.get("run_id")

registrar_log(spark, catalog, dia, "99_alerta", "ALERTA", f"El pipeline del día {dia} ha fallado (run_id={run_id or 'manual'})")
print(f"ALERTA: el pipeline del día {dia} ha fallado. Revisa {catalog}.ops.log_ejecuciones y el run {run_id or 'manual'}.")
display(spark.sql(f"SELECT * FROM {catalog}.ops.log_ejecuciones ORDER BY run_ts DESC LIMIT 10"))
