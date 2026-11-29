# NovaRetail · Proyecto Final DP-750 (Práctica 17)

Pipeline de ingeniería de datos de extremo a extremo en **Databricks (Free Edition)** para un caso de retail multicanal ficticio, **NovaRetail**. Cubre los bloques A–H de la práctica: Unity Catalog, ingesta incremental, calidad de datos, modelo dimensional, orquestación con Lakeflow Jobs, seguridad, rendimiento y ciclo de vida del software (pruebas + bundle).

---

## 1. Descripción

NovaRetail vende por tienda física, web y app. Cada día llegan ficheros a un volumen de aterrizaje: **CSV** (pedidos y clientes) y **JSON Lines** (productos, un objeto JSON por línea). El proyecto los convierte en un modelo analítico fiable:

- Ingesta incremental con Auto Loader (capa **bronze**).
- Limpieza, validación y cuarentena de registros erróneos (capa **silver**).
- Modelo dimensional con histórico de clientes (SCD2) y 3 marts de negocio (capa **gold**).
- Orquestación con Lakeflow Jobs (dependencias, reintentos, rama de error, reparación, trigger por llegada de ficheros, notificaciones).
- Gobierno con Unity Catalog: filtro de filas por región, máscaras de columna, grants, etiquetas.
- Medición de rendimiento (tabla sin clustering frente a OPTIMIZE + liquid clustering + estadísticas).
- Pruebas automáticas (pytest) y despliegue reproducible con un bundle (`databricks.yml`).

**Escenario de datos incluido:** el generador produce 4 «días» de datos con incidencias deliberadas (duplicados, claves nulas, cantidades/precios inválidos, fechas imposibles, claves huérfanas, estados inválidos, emails mal formados y una **deriva de esquema** el día 3 con una columna nueva `cupon`).

## 2. Arquitectura

```
 generador (notebook 00)
        │  CSV y JSON Lines por día
        ▼
 /Volumes/retail_dev/landing/entrada/{pedidos,clientes,productos}/dia=N
        │  Auto Loader (cloudFiles, _rescued_data)
        ▼
 BRONZE  retail_dev.bronze.*   (crudo + metadatos de ingesta)
        │  reglas DQ R1–R7, deduplicado, tipado
        ├──────────────► retail_dev.silver.cuarentena_pedidos (motivo del rechazo)
        ▼
 SILVER  retail_dev.silver.*   (pedidos limpios, clientes, productos)
        │  MERGE (SCD2 / SCD1 / hechos)
        ▼
 GOLD    retail_dev.gold.dim_cliente (SCD2) · dim_producto (SCD1) · fact_ventas
         + 3 marts de negocio
        │
        ▼  Unity Catalog: row filter · column masks · grants · tags
```

Orquestación (job `novaretail_pipeline`):

```
generar → bronze → silver → gold → checks ──(AT_LEAST_ONE_FAILED)──► alerta
```

- `bronze` con 1 reintento (30 s de espera).
- `alerta` solo se ejecuta si falla alguna tarea anterior (`run_if: AT_LEAST_ONE_FAILED`).
- Parámetros de job: `catalog` y `dia`. Cola activada, 1 ejecución concurrente.
- Trigger de llegada de ficheros sobre `/Volumes/retail_dev/landing/entrada/` (se deja **pausado**).
- Notificación por email en caso de fallo.

## 3. Tecnologías

| Área | Tecnología |
|---|---|
| Plataforma | Databricks Free Edition (serverless) |
| Almacenamiento / gobierno | Delta Lake, Unity Catalog (catálogo, esquemas, volúmenes) |
| Ingesta | Auto Loader (`cloudFiles`) |
| Procesamiento | PySpark, Spark SQL |
| Orquestación | Lakeflow Jobs |
| Pruebas | pytest (unitarias puras + pruebas Spark ejecutadas en Databricks) |
| Despliegue | Declarative Automation Bundle (`databricks.yml`) |
| Control de versiones | Git / GitHub |

## 4. Instalación y configuración

**Requisitos:** una cuenta de Databricks Free Edition (o un workspace con Unity Catalog) y, opcionalmente, la Databricks CLI para el bundle.

1. Importa la carpeta `notebooks/` y los ficheros `src/` y `tests/` en tu workspace (por ejemplo en `/Users/<tu-usuario>/dp750-novaretail`, estructura plana).
2. Ejecuta `01_ddl_tablas` para crear el catálogo `retail_dev`, los esquemas (`landing`, `bronze`, `silver`, `gold`, `ops`) y los volúmenes (`landing.entrada`, `landing.control`).
3. Ejecuta el pipeline por días: `00_generador_datos` (parámetro `dia` = 0, 1, 2, 3) → `02_bronze` → `03_silver` → `04_gold` → `05_checks`; o crea un job con esas tareas (ver `databricks.yml`).
4. Seguridad: ejecuta `06_seguridad.sql` y comprueba con `07_demo_acceso`. Los grupos (`grp_data_engineers`, `grp_analistas_norte`, `grp_analistas_sur`) se crean desde *Settings → Identity and access*.
5. Rendimiento (opcional, genera ~5 GB): `08_rendimiento`. Limpieza: `DROP SCHEMA retail_dev.perf CASCADE`.
6. Pruebas: ejecuta `09_tests` (resultado esperado: **20 passed**). Las pruebas puras también corren en local (`pip install -r requirements.txt` y `pytest`) (las que necesitan Spark se omiten si no hay Spark disponible). `10_evidencias` (solo lectura) reúne las consultas usadas para documentar la ejecución.
7. Bundle (opcional):
   ```bash
   databricks bundle validate -t dev
   databricks bundle deploy -t dev
   ```
   El bundle no incluye host, tokens ni emails: usa tu autenticación local de la CLI.

## 5. Datos y modelo

**Fuentes (CSV y JSON Lines, sintéticas):** `pedidos` en CSV (pedido_id, linea, cliente_id, producto_id, cantidad, precio_unitario, descuento, fecha_pedido, estado, canal, región, observaciones, email…), `clientes` en CSV y `productos` en JSON Lines.

**Reglas de calidad (silver):**

| Regla | Comprobación | Acción |
|---|---|---|
| R1 | Claves nulas | Cuarentena |
| R2 | Cantidad o precio no positivos | Cuarentena |
| R3 | Fecha inválida | Cuarentena |
| R4 | Clave huérfana (cliente/producto inexistente) | Cuarentena |
| R5 | Estado fuera del dominio | Cuarentena |
| R6 | Email mal formado | Aviso (se conserva) |
| R7 | Duplicados | Se conserva la versión más reciente |

Cada fila en cuarentena guarda el motivo; si incumple varias reglas se asigna la de mayor prioridad.

**Modelo gold (esquema estrella):**

- `dim_cliente`: **SCD2** (vigencia desde/hasta, indicador de versión actual) mediante `MERGE`.
- `dim_producto`: **SCD1** (sobrescritura).
- `fact_ventas`: hechos con `MERGE` por clave de línea (idempotente).
- 3 marts de negocio derivados de los hechos.

La idempotencia se demostró re-ejecutando días ya cargados sin duplicar filas; la deriva de esquema del día 3 (`cupon`) queda capturada en `_rescued_data` sin romper la ingesta.

**Seguridad (Unity Catalog):** función de filtro de filas `gold.fn_filtro_region` sobre `fact_ventas` (usa la tabla `ops.acl_usuario_region` y `current_user()`; los ingenieros ven todo), máscaras `fn_mask_email` / `fn_mask_telefono` sobre `dim_cliente`, `GRANT`s por grupo y etiquetas.

## 6. Ejemplos de ejecución

Resultados observados durante el desarrollo:

- **Pipeline:** ejecuciones de los días 0, 1, 2 y 3. Un día 0 relanzado tras el día 3 provoca un fallo natural en `checks` (los totales ya no cuadran con el día cargado); la tarea `alerta` se dispara y la ejecución termina como «Succeeded with failures». Se repara con *Repair run* cambiando el parámetro `dia`.
- **Seguridad:** el job `novaretail_demo_analista` se ejecuta como service principal `sp_analista_norte` y solo ve la región Norte; el ingeniero ve todas.
- **Rendimiento** (20 M de filas, ~2,7 GB): tabla base sin clustering (42 ficheros) frente a tabla con liquid clustering por (`fecha_pedido`, `region`), `OPTIMIZE` y estadísticas (40 ficheros). Medianas en segundos, base → optimizada: Q1 filtro selectivo 0,93 → 0,65; Q2 agregación mensual 0,99 → 0,72; Q3a `SELECT *` 1,53 → 0,68; Q3b solo columnas 0,77 → 0,52 (mejoras de 1,4× a 2,3×). **Matiz:** el notebook pedía 1000 ficheros pequeños en la base, pero serverless escribió 42, así que el escenario no reproduce el problema clásico de «small files»; la mejora medida se debe sobre todo al clustering, a las estadísticas y a leer menos columnas. Además, las consultas ya duran menos de 2 s en serverless con Photon y la caché de resultados no se puede desactivar, por lo que se documentan la primera ejecución (fría) y la mediana.
- **Pruebas:** `09_tests` → `20 passed` (9 tests puros del generador + 11 de reglas de calidad sobre Spark).

## 7. Conclusiones

- El diseño medallion con Unity Catalog permite trazabilidad de extremo a extremo, calidad medible (cuarentena con motivo) y un modelo analítico idempotente.
- Las reglas de seguridad a nivel de fila y columna se aplican en la propia tabla, no en las aplicaciones consumidoras.
- Las mejoras de rendimiento dependen mucho del volumen y de la caché; con datos pequeños en serverless la diferencia es limitada.
- **Limitaciones conocidas:** el trigger de llegada de ficheros se deja pausado para evitar bucles; el bundle se validó con la Databricks CLI v1.26.0 desde el terminal web del workspace (`databricks bundle validate -t dev` y `-t prod` → «Validation OK!») pero **no se ha desplegado** (`bundle deploy`); las pruebas con Spark solo se ejecutan en Databricks.
- **Mejoras futuras:** Lakeflow Declarative Pipelines para bronze/silver, expectativas nativas, CI con GitHub Actions y un entorno `prod` real.

---

### Estructura del repositorio

```
.
├── README.md
├── databricks.yml        # bundle (jobs + targets dev/prod)
├── pytest.ini
├── requirements.txt      # dependencias mínimas para las pruebas locales
├── .gitignore
├── docs/                 # informe PDF y presentación PPTX
├── notebooks/            # 00–10 y 99 (pipeline, seguridad, rendimiento, tests, evidencias, alerta)
├── src/                  # generador.py, calidad.py (lógica reutilizable y testeable)
└── tests/                # conftest.py, test_generador.py, test_calidad_spark.py
```
