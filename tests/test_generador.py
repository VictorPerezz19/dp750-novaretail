import csv
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src import generador as g  # noqa: E402


def _leer_csv(ruta):
    with open(ruta, newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def test_determinismo(tmp_path):
    a, b = tmp_path / "a", tmp_path / "b"
    for dia in range(4):
        g.escribir_lote(dia, a, semilla=750)
        g.escribir_lote(dia, b, semilla=750)
    for f in sorted(a.rglob("*")):
        if f.is_file():
            assert f.read_bytes() == (b / f.relative_to(a)).read_bytes()


def test_dia0_recuentos_y_claves_unicas(tmp_path):
    m = g.escribir_lote(0, tmp_path)
    pedidos = _leer_csv(tmp_path / "dia=0" / "pedidos_dia0.csv")
    assert len(pedidos) == m["lineas_en_fichero"] > 3000
    assert len({(p["pedido_id"], p["linea"]) for p in pedidos}) == len(pedidos)
    assert len(_leer_csv(tmp_path / "dia=0" / "clientes_dia0.csv")) == 500


def test_skew_del_cliente_marketplace(tmp_path):
    g.escribir_lote(0, tmp_path)
    pedidos = _leer_csv(tmp_path / "dia=0" / "pedidos_dia0.csv")
    cuota = sum(p["cliente_id"] == g.CLIENTE_MARKETPLACE for p in pedidos) / len(pedidos)
    assert 0.30 < cuota < 0.50


def test_dia1_nuevas_repetidas_modificadas(tmp_path):
    g.escribir_lote(0, tmp_path)
    m = g.escribir_lote(1, tmp_path)
    base = {(p["pedido_id"], p["linea"]): p for p in _leer_csv(tmp_path / "dia=0" / "pedidos_dia0.csv")}
    dia1 = _leer_csv(tmp_path / "dia=1" / "pedidos_dia1.csv")
    nuevas = [p for p in dia1 if (p["pedido_id"], p["linea"]) not in base]
    repetidas = [p for p in dia1 if base.get((p["pedido_id"], p["linea"])) == p]
    modificadas = [p for p in dia1 if (p["pedido_id"], p["linea"]) in base and base[(p["pedido_id"], p["linea"])] != p]
    assert (len(nuevas), len(repetidas), len(modificadas)) == (120, 30, 20)
    assert m["lineas_unicas_acumuladas"] == len(base) + 120
    assert all(m_["estado"] != base[(m_["pedido_id"], m_["linea"])]["estado"] for m_ in modificadas)


def test_dia1_clientes_scd2_y_productos_scd1(tmp_path):
    g.escribir_lote(0, tmp_path)
    m = g.escribir_lote(1, tmp_path)
    base = {c["cliente_id"]: c for c in _leer_csv(tmp_path / "dia=0" / "clientes_dia0.csv")}
    dia1 = _leer_csv(tmp_path / "dia=1" / "clientes_dia1.csv")
    cambiados = [c for c in dia1 if c["cliente_id"] in base]
    assert len(cambiados) == 10 and len(dia1) - len(cambiados) == 5
    for c in cambiados:
        o = base[c["cliente_id"]]
        assert (c["segmento"], c["region"]) != (o["segmento"], o["region"])
    assert len(m["ids_productos_cambiados"]) == 5


def test_dia2_errores_exactos(tmp_path):
    g.escribir_lote(0, tmp_path)
    g.escribir_lote(1, tmp_path)
    m = g.escribir_lote(2, tmp_path)
    p = _leer_csv(tmp_path / "dia=2" / "pedidos_dia2.csv")
    assert len(p) == m["lineas_en_fichero"] == 40 + 24 + g.DUPLICADOS_DIA2
    r1 = [x for x in p if not x["pedido_id"] or not x["cliente_id"] or not x["producto_id"]]
    r2 = [x for x in p if x["pedido_id"] and (int(x["cantidad"]) <= 0 or float(x["precio_unitario"]) < 0)]
    r3 = [x for x in p if x["fecha_pedido"] > "2026-12-31"]
    r5 = [x for x in p if x["estado"] not in g.ESTADOS]
    r4 = [x for x in p if x["cliente_id"].startswith("C9") or x["producto_id"].startswith("P9")]
    esperado = m["rechazos_esperados_por_regla"]
    assert (len(r1), len(r2), len(r3), len(r4), len(r5)) == (
        esperado["R1_claves_nulas"], esperado["R2_cantidad_precio"], esperado["R3_fecha_futura"],
        esperado["R4_fk_huerfana"], esperado["R5_estado_invalido"])
    emails = _leer_csv(tmp_path / "dia=2" / "clientes_dia2.csv")
    assert sum("@" not in c["email"] or c["email"].endswith("@") or c["email"].startswith("@") for c in emails) == 3


def test_dia3_schema_drift_y_sin_colision_de_claves(tmp_path):
    todos = {}
    for dia in range(4):
        g.escribir_lote(dia, tmp_path)
    p3 = _leer_csv(tmp_path / "dia=3" / "pedidos_dia3.csv")
    assert "cupon" in p3[0] and len(p3) == 30
    claves0 = {(x["pedido_id"], x["linea"]) for x in _leer_csv(tmp_path / "dia=0" / "pedidos_dia0.csv")}
    claves1 = {(x["pedido_id"], x["linea"]) for x in _leer_csv(tmp_path / "dia=1" / "pedidos_dia1.csv")}
    claves2 = {(x["pedido_id"], x["linea"]) for x in _leer_csv(tmp_path / "dia=2" / "pedidos_dia2.csv") if x["pedido_id"]}
    claves3 = {(x["pedido_id"], x["linea"]) for x in p3}
    assert not (claves3 & (claves0 | claves1 | claves2))
    assert not (claves2 & (claves0 | claves1))


def test_sin_datos_personales_reales(tmp_path):
    g.escribir_lote(0, tmp_path)
    for c in _leer_csv(tmp_path / "dia=0" / "clientes_dia0.csv"):
        assert c["email"].endswith("@example.com")


def test_manifiesto_se_guarda(tmp_path):
    g.escribir_lote(1, tmp_path / "entrada", tmp_path / "control")
    datos = json.loads((tmp_path / "control" / "esperado_dia1.json").read_text(encoding="utf-8"))
    assert datos["lineas_nuevas"] == 120
