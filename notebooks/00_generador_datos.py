# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Generador de datos sintéticos (NovaRetail)
# MAGIC
# MAGIC Escribe en el volume `landing.entrada` los ficheros CSV y JSON de un día (lote) y, aparte, el
# MAGIC manifiesto con los **recuentos esperados** en `landing.control`. Es determinista (semilla fija),
# MAGIC así que cualquiera puede reproducir exactamente los mismos datos.
# MAGIC
# MAGIC | Día | Qué demuestra |
# MAGIC |---|---|
# MAGIC | 0 | Carga inicial |
# MAGIC | 1 | Carga incremental: nuevas, repetidas y modificadas + cambios de cliente (SCD2) y precio (SCD1) |
# MAGIC | 2 | Errores sembrados con recuento exacto por regla de calidad |
# MAGIC | 3 | Schema drift: columna nueva `cupon` |

# COMMAND ----------

import os
import sys

# Estructura del repo (notebooks/ y src/ separados) y carpeta plana del workspace
sys.path.append(os.path.abspath("../src"))
from generador import escribir_lote

# COMMAND ----------

dbutils.widgets.text("catalog", "retail_dev", "Catálogo")
dbutils.widgets.dropdown("dia", "0", ["0", "1", "2", "3"], "Día (lote)")
dbutils.widgets.text("semilla", "750", "Semilla")

catalog = dbutils.widgets.get("catalog")
dia = int(dbutils.widgets.get("dia"))
semilla = int(dbutils.widgets.get("semilla"))

spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.landing.control COMMENT 'Manifiestos con los recuentos esperados por lote'")

base = f"/Volumes/{catalog}/landing"
manifiesto = escribir_lote(dia, f"{base}/entrada", f"{base}/control", semilla=semilla)

import json
print(json.dumps(manifiesto, indent=2, ensure_ascii=False))

# COMMAND ----------

# Comprobación: ficheros escritos en el lote
for f in dbutils.fs.ls(f"{base}/entrada/dia={dia}"):
    print(f"{f.name:28s} {f.size:>10,d} bytes")
