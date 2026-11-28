"""Configuración común de pytest para NovaRetail.

* Añade `src/` al path para importar `calidad` y `generador`.
* Proporciona una sesión de Spark: la activa de Databricks (serverless / Databricks Connect)
  o, en local, una sesión `local[1]` (requiere Java y pyspark).
"""
import os
import sys

import pytest

RAIZ = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
for ruta in (os.path.join(RAIZ, "src"), RAIZ):
    if ruta not in sys.path:
        sys.path.insert(0, ruta)


@pytest.fixture(scope="session")
def spark():
    pyspark_sql = pytest.importorskip("pyspark.sql")
    sesion = pyspark_sql.SparkSession.getActiveSession()
    if sesion is not None:
        return sesion
    try:  # Databricks Connect, si está instalado y configurado
        from databricks.connect import DatabricksSession
        return DatabricksSession.builder.getOrCreate()
    except Exception:
        pass
    try:
        return (pyspark_sql.SparkSession.builder.master("local[1]")
                .appName("novaretail-tests").config("spark.ui.enabled", "false")
                .config("spark.sql.shuffle.partitions", "1").getOrCreate())
    except Exception as e:  # sin Java u otra causa: no es un fallo del código
        pytest.skip(f"No hay sesión de Spark disponible: {type(e).__name__}")
