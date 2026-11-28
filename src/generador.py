"""Generador de datos sinteticos de NovaRetail (retail multicanal).

Sin dependencias externas: solo biblioteca estandar. Es determinista: misma
semilla => mismos ficheros. Todos los datos son ficticios (emails @example.com).

Lotes (dias):
    0  Carga inicial: 500 clientes, 100 productos y unas 4.500 lineas de pedido.
    1  Incremental: 120 lineas nuevas, 30 repetidas, 20 modificadas,
       10 clientes con cambios (SCD2), 5 clientes nuevos y 5 cambios de precio (SCD1).
    2  Errores sembrados con un numero exacto de casos por regla de calidad.
    3  Schema drift: el fichero de pedidos trae una columna nueva (cupon).

Cada lote devuelve un manifiesto con los recuentos esperados, que luego se
compara con lo que realmente ha procesado el pipeline.
"""
from __future__ import annotations

import csv
import json
import random
from datetime import date, datetime, timedelta
from pathlib import Path

REGIONES = {
    "Norte": ["Bilbao", "Santander", "Oviedo"],
    "Sur": ["Sevilla", "Malaga", "Cadiz"],
    "Este": ["Valencia", "Barcelona", "Alicante"],
    "Oeste": ["Badajoz", "Caceres", "Salamanca"],
    "Centro": ["Madrid", "Toledo", "Valladolid"],
}
SEGMENTOS = ["Basico", "Premium", "VIP"]
CANALES = ["web", "tienda"]
ESTADOS = ["creado", "enviado", "entregado", "devuelto"]
CATEGORIAS = ["Electronica", "Hogar", "Moda", "Deporte", "Juguetes"]
NOMBRES = ["Ana", "Luis", "Marta", "Pedro", "Lucia", "Jorge", "Elena", "Carlos",
           "Sara", "Pablo", "Laura", "David", "Irene", "Raul", "Nuria", "Hugo"]
APELLIDOS = ["Garcia", "Lopez", "Martin", "Sanchez", "Perez", "Gomez", "Ruiz",
             "Diaz", "Moreno", "Alonso", "Navarro", "Torres", "Romero", "Vega"]

N_CLIENTES = 500
N_PRODUCTOS = 100
N_PEDIDOS_DIA0 = 1500
CLIENTE_MARKETPLACE = "C0001"   # concentra ~40 % de los pedidos (skew para el Bloque G)
FECHA_BASE_CARGA = date(2026, 7, 1)

COLS_CLIENTES = ["cliente_id", "nombre", "email", "telefono", "ciudad", "region",
                 "segmento", "fecha_alta", "fecha_actualizacion"]
COLS_PRODUCTOS = ["producto_id", "nombre", "categoria", "precio", "activo",
                  "fecha_actualizacion"]
COLS_PEDIDOS = ["pedido_id", "linea", "cliente_id", "producto_id", "canal",
                "cantidad", "precio_unitario", "descuento", "fecha_pedido",
                "estado", "fecha_actualizacion"]

# Numero exacto de errores sembrados en el dia 2, por regla de calidad.
ERRORES_DIA2 = {
    "R1_claves_nulas": 5,       # 2 pedido_id, 2 cliente_id, 1 producto_id vacios
    "R2_cantidad_precio": 6,    # 4 cantidades <= 0 y 2 precios negativos
    "R3_fecha_futura": 3,
    "R4_fk_huerfana": 7,        # 4 clientes y 3 productos inexistentes
    "R5_estado_invalido": 3,
}
EMAILS_INVALIDOS_DIA2 = 3       # R6 (aviso, no rechaza)
DUPLICADOS_DIA2 = 4             # R7 (se deduplican)
VALIDAS_DIA2 = 40
VALIDAS_DIA3 = 30


def _ts(d: date, rng: random.Random | None = None) -> str:
    h, m, s = (9, 0, 0) if rng is None else (rng.randint(8, 21), rng.randint(0, 59), rng.randint(0, 59))
    return datetime(d.year, d.month, d.day, h, m, s).strftime("%Y-%m-%d %H:%M:%S")


def fecha_carga(dia: int) -> date:
    return FECHA_BASE_CARGA + timedelta(days=dia)


# --------------------------------------------------------------------------- #
# Estado base (dia 0)
# --------------------------------------------------------------------------- #
def _cliente(i: int, rng: random.Random) -> dict:
    region = rng.choice(list(REGIONES))
    nombre, apellido = rng.choice(NOMBRES), rng.choice(APELLIDOS)
    alta = date(2023, 1, 1) + timedelta(days=rng.randint(0, 900))
    return {
        "cliente_id": f"C{i:04d}",
        "nombre": f"{nombre} {apellido}",
        "email": f"{nombre.lower()}.{apellido.lower()}{i}@example.com",
        "telefono": f"6{rng.randint(10_000_000, 99_999_999)}",
        "ciudad": rng.choice(REGIONES[region]),
        "region": region,
        "segmento": rng.choice(SEGMENTOS),
        "fecha_alta": alta.isoformat(),
        "fecha_actualizacion": _ts(alta),
    }


def _producto(i: int, rng: random.Random) -> dict:
    return {
        "producto_id": f"P{i:03d}",
        "nombre": f"Producto {i:03d}",
        "categoria": rng.choice(CATEGORIAS),
        "precio": round(rng.uniform(5, 500), 2),
        "activo": True,
        "fecha_actualizacion": _ts(date(2025, 1, 1)),
    }


def _linea(pedido_id: str, linea: int, cliente_id: str, producto: dict,
           fecha: date, rng: random.Random, estado: str | None = None,
           fecha_actualizacion: str | None = None) -> dict:
    return {
        "pedido_id": pedido_id,
        "linea": linea,
        "cliente_id": cliente_id,
        "producto_id": producto["producto_id"],
        "canal": rng.choice(CANALES),
        "cantidad": rng.randint(1, 6),
        "precio_unitario": producto["precio"],
        "descuento": rng.choice([0, 0, 0, 0.05, 0.10, 0.15]),
        "fecha_pedido": fecha.isoformat(),
        "estado": estado or rng.choice(ESTADOS),
        "fecha_actualizacion": fecha_actualizacion or _ts(fecha, rng),
    }


def construir_dia0(semilla: int = 750) -> dict:
    rng = random.Random(semilla)
    clientes = [_cliente(i, rng) for i in range(1, N_CLIENTES + 1)]
    productos = [_producto(i, rng) for i in range(1, N_PRODUCTOS + 1)]
    pedidos: list[dict] = []
    inicio = date(2025, 1, 1)
    for n in range(1, N_PEDIDOS_DIA0 + 1):
        cliente = CLIENTE_MARKETPLACE if rng.random() < 0.40 else \
            f"C{rng.randint(2, N_CLIENTES):04d}"
        fecha = inicio + timedelta(days=rng.randint(0, 545))
        for linea in range(1, rng.randint(1, 5) + 1):
            producto = productos[rng.randint(0, N_PRODUCTOS - 1)]
            pedidos.append(_linea(f"O{n:06d}", linea, cliente, producto, fecha, rng))
    return {"clientes": clientes, "productos": productos, "pedidos": pedidos}


# --------------------------------------------------------------------------- #
# Lotes por dia
# --------------------------------------------------------------------------- #
def _nuevas_lineas(base: dict, primer_pedido: int, n_lineas: int, fecha: date,
                   rng: random.Random, lineas_por_pedido: int = 3) -> list[dict]:
    """Genera exactamente n_lineas lineas nuevas, validas y de pedidos nuevos."""
    res: list[dict] = []
    pedido = primer_pedido
    while len(res) < n_lineas:
        cliente = f"C{rng.randint(1, N_CLIENTES):04d}"
        for linea in range(1, lineas_por_pedido + 1):
            if len(res) == n_lineas:
                break
            producto = base["productos"][rng.randint(0, N_PRODUCTOS - 1)]
            res.append(_linea(f"O{pedido:06d}", linea, cliente, producto, fecha, rng,
                              fecha_actualizacion=_ts(fecha, rng)))
        pedido += 1
    return res


def _lote_dia0(base: dict) -> dict:
    return {"clientes": base["clientes"], "productos": base["productos"],
            "pedidos": base["pedidos"],
            "manifiesto": {
                "dia": 0,
                "clientes_en_fichero": len(base["clientes"]),
                "productos_en_fichero": len(base["productos"]),
                "lineas_en_fichero": len(base["pedidos"]),
                "lineas_nuevas": len(base["pedidos"]),
                "lineas_unicas_acumuladas": len(base["pedidos"]),
                "clientes_unicos_acumulados": len(base["clientes"]),
                "versiones_scd2_acumuladas": len(base["clientes"]),
            }}


def _lote_dia1(base: dict, semilla: int) -> dict:
    rng = random.Random(semilla + 1)
    fecha = fecha_carga(1)
    ts = _ts(fecha, rng)
    n0 = len(base["pedidos"])
    ultimo_pedido = int(base["pedidos"][-1]["pedido_id"][1:])

    nuevas = _nuevas_lineas(base, ultimo_pedido + 1, 120, fecha, rng, lineas_por_pedido=5)

    idx = rng.sample(range(n0), 50)
    repetidas = [dict(base["pedidos"][i]) for i in idx[:30]]      # identicas
    modificadas = []
    for i in idx[30:]:
        fila = dict(base["pedidos"][i])
        fila["estado"] = ESTADOS[(ESTADOS.index(fila["estado"]) + 1) % len(ESTADOS)]
        fila["fecha_actualizacion"] = ts
        modificadas.append(fila)

    # Clientes: 10 cambian (SCD2) + 5 nuevos
    cambiados = []
    for c in rng.sample(base["clientes"][1:], 10):  # el marketplace no cambia
        fila = dict(c)
        if rng.random() < 0.5:
            fila["segmento"] = rng.choice([s for s in SEGMENTOS if s != c["segmento"]])
        else:
            nueva_region = rng.choice([r for r in REGIONES if r != c["region"]])
            fila["region"], fila["ciudad"] = nueva_region, rng.choice(REGIONES[nueva_region])
        fila["fecha_actualizacion"] = ts
        cambiados.append(fila)
    nuevos_clientes = []
    for i in range(N_CLIENTES + 1, N_CLIENTES + 6):
        c = _cliente(i, rng)
        c["fecha_alta"], c["fecha_actualizacion"] = fecha.isoformat(), ts
        nuevos_clientes.append(c)

    # Productos: 5 cambios de precio (SCD1)
    productos = []
    for p in rng.sample(base["productos"], 5):
        fila = dict(p)
        fila["precio"] = round(p["precio"] * rng.choice([0.9, 1.1, 1.2]), 2)
        fila["fecha_actualizacion"] = ts
        productos.append(fila)

    pedidos = nuevas + repetidas + modificadas
    rng.shuffle(pedidos)
    return {"clientes": cambiados + nuevos_clientes, "productos": productos,
            "pedidos": pedidos,
            "manifiesto": {
                "dia": 1,
                "clientes_en_fichero": 15, "productos_en_fichero": 5,
                "lineas_en_fichero": len(pedidos),
                "lineas_nuevas": 120, "lineas_repetidas": 30, "lineas_modificadas": 20,
                "clientes_cambiados_scd2": 10, "clientes_nuevos": 5,
                "productos_con_cambio_precio": 5,
                "lineas_unicas_acumuladas": n0 + 120,
                "clientes_unicos_acumulados": N_CLIENTES + 5,
                "versiones_scd2_acumuladas": N_CLIENTES + 5 + 10,
                "ids_clientes_cambiados": [c["cliente_id"] for c in cambiados],
                "ids_productos_cambiados": [p["producto_id"] for p in productos],
            }}


def _lote_dia2(base: dict, semilla: int) -> dict:
    rng = random.Random(semilla + 2)
    fecha = fecha_carga(2)
    n0 = len(base["pedidos"]) + 120
    primero = int(base["pedidos"][-1]["pedido_id"][1:]) + 25   # evita los ids del dia 1

    def nueva(k: int) -> dict:
        return _nuevas_lineas(base, primero + k, 1, fecha, rng)[0]

    k = 0
    validas = []
    for _ in range(VALIDAS_DIA2):
        validas.append(nueva(k)); k += 1
    errores: list[dict] = []

    def err(mutador) -> None:
        nonlocal k
        fila = nueva(k); k += 1
        mutador(fila)
        errores.append(fila)

    for _ in range(2): err(lambda f: f.update(pedido_id=""))
    for _ in range(2): err(lambda f: f.update(cliente_id=""))
    err(lambda f: f.update(producto_id=""))
    for v in (0, 0, -1, -3): err(lambda f, v=v: f.update(cantidad=v))
    for _ in range(2): err(lambda f: f.update(precio_unitario=-9.99))
    for d in ("2027-03-15", "2027-06-01", "2028-01-01"): err(lambda f, d=d: f.update(fecha_pedido=d))
    for i in range(4): err(lambda f, i=i: f.update(cliente_id=f"C9{i:03d}"))
    for i in range(3): err(lambda f, i=i: f.update(producto_id=f"P9{i:02d}"))
    for e in ("perdido", "XX", ""): err(lambda f, e=e: f.update(estado=e))

    duplicados = [dict(f) for f in rng.sample(validas, DUPLICADOS_DIA2)]

    clientes = []
    for i in range(N_CLIENTES + 6, N_CLIENTES + 9):          # 3 clientes con email invalido (R6)
        c = _cliente(i, rng)
        c["email"] = ["sin-arroba.example.com", "usuario@", "@example.com"][i - N_CLIENTES - 6]
        c["fecha_alta"], c["fecha_actualizacion"] = fecha.isoformat(), _ts(fecha, rng)
        clientes.append(c)

    pedidos = validas + errores + duplicados
    rng.shuffle(pedidos)
    return {"clientes": clientes, "productos": [], "pedidos": pedidos,
            "manifiesto": {
                "dia": 2,
                "clientes_en_fichero": len(clientes),
                "lineas_en_fichero": len(pedidos),
                "lineas_validas_unicas": VALIDAS_DIA2,
                "lineas_duplicadas_en_fichero": DUPLICADOS_DIA2,
                "rechazos_esperados_por_regla": ERRORES_DIA2,
                "rechazos_esperados_total": sum(ERRORES_DIA2.values()),
                "avisos_email_invalido_R6": EMAILS_INVALIDOS_DIA2,
                "lineas_unicas_acumuladas": n0 + VALIDAS_DIA2,
            }}


def _lote_dia3(base: dict, semilla: int) -> dict:
    rng = random.Random(semilla + 3)
    fecha = fecha_carga(3)
    primero = int(base["pedidos"][-1]["pedido_id"][1:]) + 200
    lineas = _nuevas_lineas(base, primero, VALIDAS_DIA3, fecha, rng)
    for f in lineas:                                           # columna nueva: cupon
        f["cupon"] = rng.choice(["", "", "VERANO10", "BLACK15", "VIP20"])
    n0 = len(base["pedidos"]) + 120 + VALIDAS_DIA2
    return {"clientes": [], "productos": [], "pedidos": lineas,
            "columnas_pedidos": COLS_PEDIDOS + ["cupon"],
            "manifiesto": {
                "dia": 3, "lineas_en_fichero": len(lineas),
                "lineas_validas_unicas": VALIDAS_DIA3,
                "columna_nueva": "cupon",
                "lineas_unicas_acumuladas": n0 + VALIDAS_DIA3,
            }}


# --------------------------------------------------------------------------- #
# Escritura
# --------------------------------------------------------------------------- #
def construir_lote(dia: int, semilla: int = 750) -> dict:
    base = construir_dia0(semilla)
    if dia == 0:
        return _lote_dia0(base)
    if dia == 1:
        return _lote_dia1(base, semilla)
    if dia == 2:
        return _lote_dia2(base, semilla)
    if dia == 3:
        return _lote_dia3(base, semilla)
    raise ValueError("dia debe estar entre 0 y 3")


def _escribir_csv(ruta: Path, columnas: list[str], filas: list[dict]) -> None:
    with open(ruta, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=columnas, extrasaction="ignore")
        w.writeheader()
        w.writerows(filas)


def escribir_lote(dia: int, destino: str | Path, destino_control: str | Path | None = None,
                  semilla: int = 750) -> dict:
    """Escribe los ficheros del dia en destino/dia=N/ y el manifiesto en destino_control."""
    lote = construir_lote(dia, semilla)
    carpeta = Path(destino) / f"dia={dia}"
    carpeta.mkdir(parents=True, exist_ok=True)
    if lote["clientes"]:
        _escribir_csv(carpeta / f"clientes_dia{dia}.csv", COLS_CLIENTES, lote["clientes"])
    if lote["productos"]:
        with open(carpeta / f"productos_dia{dia}.json", "w", encoding="utf-8") as f:
            for p in lote["productos"]:                      # JSON Lines
                f.write(json.dumps(p, ensure_ascii=False) + "\n")
    if lote["pedidos"]:
        _escribir_csv(carpeta / f"pedidos_dia{dia}.csv",
                      lote.get("columnas_pedidos", COLS_PEDIDOS), lote["pedidos"])
    if destino_control is not None:
        ctrl = Path(destino_control)
        ctrl.mkdir(parents=True, exist_ok=True)
        with open(ctrl / f"esperado_dia{dia}.json", "w", encoding="utf-8") as f:
            json.dump(lote["manifiesto"], f, indent=2, ensure_ascii=False)
    return lote["manifiesto"]
