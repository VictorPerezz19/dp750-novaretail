# Databricks notebook source
# MAGIC %md
# MAGIC # 09 · Ejecución de las pruebas unitarias en Databricks (Bloque H)
# MAGIC
# MAGIC Ejecuta `pytest` sobre la carpeta `tests/` usando la sesión de Spark del propio entorno (serverless).
# MAGIC Así las pruebas de `calidad.py` corren contra Spark real, no contra un simulacro.
# MAGIC
# MAGIC * En local: `pytest -q` (las pruebas de Spark se saltan si no hay pyspark/Java).
# MAGIC * En CI o con el bundle: este notebook puede lanzarse como tarea de un Job.
# MAGIC
# MAGIC El notebook **falla** si alguna prueba falla, de modo que sirve como puerta de calidad.

# COMMAND ----------

import os
import sys

try:
    import pytest
except ImportError:  # pytest suele venir preinstalado; si no, se instala en el entorno del notebook
    get_ipython().run_line_magic("pip", "install -q pytest")
    import pytest

# Carpeta del proyecto: en un bundle los notebooks están en <raiz>/notebooks y los tests en <raiz>/tests;
# en una importación plana (todo en la misma carpeta) se buscan en la propia carpeta.
aqui = os.getcwd()
candidatos = [os.path.join(aqui, "..", "tests"), os.path.join(aqui, "tests"), aqui]
carpeta_tests = next((os.path.abspath(c) for c in candidatos
                      if os.path.exists(os.path.join(c, "test_calidad_spark.py"))), None)
assert carpeta_tests, f"No se encuentra tests/test_calidad_spark.py (buscado en {candidatos})"
print("Carpeta de pruebas:", carpeta_tests)

# COMMAND ----------

sys.dont_write_bytecode = True

# El proceso Python del notebook sigue vivo entre ejecuciones: se purgan los módulos de prueba y de
# código bajo test para que pytest vea siempre la versión actual de los ficheros.
for nombre in list(sys.modules):
    if nombre.split(".")[0] in ("calidad", "generador", "conftest") or nombre.startswith("test_"):
        del sys.modules[nombre]

codigo = pytest.main([carpeta_tests, "-v", "-p", "no:cacheprovider", "--tb=short"])
assert codigo == 0, f"pytest terminó con código {int(codigo)}: hay pruebas fallidas"
print("Todas las pruebas pasan")
