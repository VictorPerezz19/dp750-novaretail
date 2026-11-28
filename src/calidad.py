"""Reglas de calidad de datos (Bloque E) y utilidades de limpieza para NovaRetail.

Las reglas son expresiones SQL evaluadas por prioridad: a cada registro se le
asigna el PRIMER motivo de rechazo que incumple (o ninguno si es valido).
"""
from datetime import datetime, timezone

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

ESTADOS_VALIDOS = ("creado", "enviado", "entregado", "devuelto")

# (nombre, condicion SQL que indica INCUMPLIMIENTO). El orden es la prioridad.
REGLAS_PEDIDOS = [
    ("R1_claves_nulas",
     "pedido_id IS NULL OR linea IS NULL OR cliente_id IS NULL OR producto_id IS NULL"),
    ("R2_cantidad_precio",
     "cantidad IS NULL OR cantidad <= 0 OR precio_unitario IS NULL OR precio_unitario < 0 "
     "OR descuento IS NULL OR descuento < 0 OR descuento > 1"),
    ("R3_fecha_invalida",
     "fecha_pedido IS NULL OR fecha_pedido > current_date() OR fecha_pedido < DATE'2020-01-01'"),
    ("R4_fk_huerfana",
     "NOT cliente_existe OR NOT producto_existe"),
    ("R5_estado_invalido",
     "estado IS NULL OR estado NOT IN ('creado','enviado','entregado','devuelto')"),
]

REGEX_EMAIL = r"^[^@\s]+@[^@\s]+\.[^@\s]+$"


def texto_o_nulo(nombre: str):
    """Recorta espacios y convierte la cadena vacia en NULL."""
    return F.expr(f"nullif(trim({nombre}), '')")


def aplicar_reglas(df: DataFrame, reglas=REGLAS_PEDIDOS) -> DataFrame:
    """Anade `motivo_rechazo` con la primera regla incumplida (NULL si es valido)."""
    motivo = F.lit(None).cast("string")
    for nombre, condicion in reversed(reglas):
        motivo = F.when(F.expr(condicion), F.lit(nombre)).otherwise(motivo)
    return df.withColumn("motivo_rechazo", motivo)


def deduplicar(df: DataFrame, claves: list[str], orden: str) -> DataFrame:
    """Conserva una fila por clave de negocio: la de `orden` mas reciente (R7)."""
    ventana = Window.partitionBy(*claves).orderBy(F.col(orden).desc_nulls_last())
    return (df.withColumn("_rn", F.row_number().over(ventana))
              .where("_rn = 1").drop("_rn"))


def marcar_existencia(df: DataFrame, referencia: DataFrame, columna: str, indicador: str) -> DataFrame:
    """Anade un booleano `indicador`: la clave existe en la tabla de referencia."""
    claves = (referencia.select(F.col(columna).alias("_k")).distinct()
                        .withColumn(indicador, F.lit(True)))
    return (df.join(claves, df[columna] == claves["_k"], "left")
              .drop("_k")
              .withColumn(indicador, F.coalesce(F.col(indicador), F.lit(False))))


def registrar_metricas(spark, catalogo: str, dia: int, entidad: str, total_entrada: int,
                       filas: list[tuple]) -> None:
    """Guarda metricas de calidad: filas = [(regla, accion, registros), ...]."""
    ahora = datetime.now(timezone.utc)
    datos = [(ahora, dia, entidad, regla, accion, int(n), int(total_entrada))
             for regla, accion, n in filas]
    if not datos:
        return
    esquema = "run_ts timestamp, dia int, entidad string, regla string, accion string, registros long, total_entrada long"
    spark.createDataFrame(datos, esquema).write.mode("append").saveAsTable(f"{catalogo}.ops.dq_metricas")


def registrar_log(spark, catalogo: str, dia: int, tarea: str, estado: str, detalle: str = "") -> None:
    ahora = datetime.now(timezone.utc)
    esquema = "run_ts timestamp, dia int, tarea string, estado string, detalle string"
    spark.createDataFrame([(ahora, dia, tarea, estado, detalle)], esquema) \
         .write.mode("append").saveAsTable(f"{catalogo}.ops.log_ejecuciones")
