"""Pruebas unitarias de las reglas de calidad (Bloque E) con Spark.

Se saltan automáticamente si no hay pyspark/Spark; en Databricks se ejecutan con el
notebook `09_tests`. Cada prueba usa datos mínimos y comprueba UNA regla.
"""
import re
from datetime import date, timedelta

import pytest

pytest.importorskip("pyspark")
import calidad  # noqa: E402  (depende de pyspark)

COLUMNAS = ("pedido_id, linea, cliente_id, producto_id, cantidad, precio_unitario, descuento, "
            "fecha_pedido, estado, cliente_existe, producto_existe")


def _pedido(**cambios):
    """Pedido válido por defecto; `cambios` sobrescribe campos para forzar un incumplimiento."""
    base = dict(pedido_id="P1", linea=1, cliente_id="C0001", producto_id="P001", cantidad=2,
                precio_unitario=10.0, descuento=0.0, fecha_pedido=date(2025, 3, 1),
                estado="creado", cliente_existe=True, producto_existe=True)
    base.update(cambios)
    return base


ESQUEMA = ("pedido_id string, linea int, cliente_id string, producto_id string, cantidad int, "
           "precio_unitario double, descuento double, fecha_pedido date, estado string, "
           "cliente_existe boolean, producto_existe boolean")


def _motivos(spark, **cambios):
    # Esquema explícito + tuplas: con un único valor None Spark (y Spark Connect con diccionarios)
    # no puede inferir el tipo de la columna.
    fila = _pedido(**cambios)
    columnas = [c.strip().split()[0] for c in ESQUEMA.split(",")]
    df = spark.createDataFrame([tuple(fila[c] for c in columnas)], ESQUEMA)
    return [r["motivo_rechazo"] for r in calidad.aplicar_reglas(df).collect()]


def test_pedido_valido_no_tiene_motivo(spark):
    assert _motivos(spark) == [None]


@pytest.mark.parametrize("cambios, esperado", [
    ({"pedido_id": None}, "R1_claves_nulas"),
    ({"cliente_id": None}, "R1_claves_nulas"),
    ({"cantidad": 0}, "R2_cantidad_precio"),
    ({"precio_unitario": -1.0}, "R2_cantidad_precio"),
    ({"descuento": 1.5}, "R2_cantidad_precio"),
    ({"fecha_pedido": date.today() + timedelta(days=30)}, "R3_fecha_invalida"),
    ({"fecha_pedido": date(2019, 12, 31)}, "R3_fecha_invalida"),
    ({"cliente_existe": False}, "R4_fk_huerfana"),
    ({"producto_existe": False}, "R4_fk_huerfana"),
    ({"estado": "perdido"}, "R5_estado_invalido"),
    ({"estado": None}, "R5_estado_invalido"),
])
def test_cada_regla_detecta_su_incumplimiento(spark, cambios, esperado):
    assert _motivos(spark, **cambios) == [esperado]


def test_se_asigna_la_primera_regla_por_prioridad(spark):
    # Incumple R2 (cantidad 0) y R5 (estado inválido): gana R2 por orden de prioridad.
    assert _motivos(spark, cantidad=0, estado="perdido") == ["R2_cantidad_precio"]


def test_deduplicar_conserva_la_version_mas_reciente(spark):
    df = spark.createDataFrame(
        [("P1", 1, "2025-01-01", 5), ("P1", 1, "2025-02-01", 9), ("P2", 1, "2025-01-15", 3)],
        "pedido_id string, linea int, fecha_actualizacion string, cantidad int")
    res = {(r.pedido_id, r.linea): r.cantidad
           for r in calidad.deduplicar(df, ["pedido_id", "linea"], "fecha_actualizacion").collect()}
    assert res == {("P1", 1): 9, ("P2", 1): 3}


def test_marcar_existencia_distingue_claves_huerfanas(spark):
    pedidos = spark.createDataFrame([("C1",), ("C9",)], "cliente_id string")
    clientes = spark.createDataFrame([("C1",), ("C2",)], "cliente_id string")
    res = {r.cliente_id: r.cliente_existe
           for r in calidad.marcar_existencia(pedidos, clientes, "cliente_id", "cliente_existe").collect()}
    assert res == {"C1": True, "C9": False}


def test_texto_o_nulo_convierte_vacios_en_nulo(spark):
    df = spark.createDataFrame([("  ",), (" abc ",), ("",)], "v string")
    res = [r["x"] for r in df.select(calidad.texto_o_nulo("v").alias("x")).collect()]
    assert res == [None, "abc", None]


@pytest.mark.parametrize("email, valido", [
    ("ana@correo.com", True), ("sin_arroba.com", False), ("a@b", False), ("a b@c.com", False)])
def test_regex_email_regla_r6(email, valido):
    assert bool(re.match(calidad.REGEX_EMAIL, email)) is valido
