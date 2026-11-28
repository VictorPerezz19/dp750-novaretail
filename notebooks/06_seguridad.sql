-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 06 · Seguridad y gobierno en Unity Catalog (Bloque B)
-- MAGIC
-- MAGIC | Objetivo | Mecanismo |
-- MAGIC |---|---|
-- MAGIC | Mínimo privilegio | `GRANT`/`REVOKE` por grupo: ingenieros ven todo; analistas **solo `gold`** |
-- MAGIC | Un analista solo ve su región | **Row filter** en `gold.fact_ventas` con tabla de mapeo `ops.acl_usuario_region` |
-- MAGIC | Proteger datos personales | **Column mask** en `email` y `telefono` de `gold.dim_cliente` |
-- MAGIC | Documentación y descubrimiento | `COMMENT`, **tags** (`dominio`, `pii`, `capa`) y linaje |
-- MAGIC
-- MAGIC > **Orden recomendado:** ejecutar este notebook **después** de cargar los 4 días. Los ingenieros y los administradores
-- MAGIC > (`is_member('admins')`) quedan exentos del filtro y de las máscaras, por lo que el pipeline sigue funcionando igualmente.
-- MAGIC >
-- MAGIC > Free Edition no tiene consola de cuenta/SSO: los grupos se gestionan en *Settings → Identity and access*.
-- MAGIC > Si no se pudiera crear un grupo, la tabla de mapeo permite el mismo control por usuario (`current_user()`).

-- COMMAND ----------

USE CATALOG retail_dev;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1. Tabla de mapeo usuario → región (para el row filter)
-- MAGIC `'*'` significa todas las regiones. Los usuarios se rellenan con las identidades reales de prueba (no se versionan en Git).

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS ops.acl_usuario_region (
  usuario STRING COMMENT 'Email/identidad tal y como la devuelve current_user()',
  region  STRING COMMENT 'Región permitida o * para todas')
COMMENT 'Control de acceso por región: qué usuario puede ver qué región en gold.fact_ventas';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2. Funciones del row filter y de las máscaras

-- COMMAND ----------

CREATE OR REPLACE FUNCTION gold.fn_filtro_region(p_region STRING)
RETURN
  is_account_group_member('grp_data_engineers')
  OR is_member('admins')
  OR EXISTS (SELECT 1 FROM ops.acl_usuario_region a
             WHERE a.usuario = current_user() AND (a.region = '*' OR a.region = p_region));

-- COMMAND ----------

CREATE OR REPLACE FUNCTION gold.fn_mask_email(email STRING)
RETURN CASE
  WHEN is_account_group_member('grp_data_engineers') OR is_member('admins') THEN email
  ELSE regexp_replace(email, '(^.).*(@.*$)', '$1***$2') END;

-- COMMAND ----------

CREATE OR REPLACE FUNCTION gold.fn_mask_telefono(telefono STRING)
RETURN CASE
  WHEN is_account_group_member('grp_data_engineers') OR is_member('admins') THEN telefono
  ELSE concat('******', right(telefono, 3)) END;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3. Aplicar row filter y máscaras

-- COMMAND ----------

ALTER TABLE gold.fact_ventas SET ROW FILTER gold.fn_filtro_region ON (region);

-- COMMAND ----------

ALTER TABLE gold.dim_cliente ALTER COLUMN email SET MASK gold.fn_mask_email;

-- COMMAND ----------

ALTER TABLE gold.dim_cliente ALTER COLUMN telefono SET MASK gold.fn_mask_telefono;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4. Permisos (mínimo privilegio)
-- MAGIC Los analistas reciben `USE CATALOG`, `USE SCHEMA` y `SELECT` **únicamente sobre `gold`**. No tienen acceso a bronze, silver, ops ni landing.

-- COMMAND ----------

GRANT USE CATALOG ON CATALOG retail_dev TO `grp_data_engineers`;
GRANT ALL PRIVILEGES ON CATALOG retail_dev TO `grp_data_engineers`;

-- COMMAND ----------

GRANT USE CATALOG ON CATALOG retail_dev TO `grp_analistas_norte`;
GRANT USE SCHEMA, SELECT ON SCHEMA retail_dev.gold TO `grp_analistas_norte`;
GRANT USE CATALOG ON CATALOG retail_dev TO `grp_analistas_sur`;
GRANT USE SCHEMA, SELECT ON SCHEMA retail_dev.gold TO `grp_analistas_sur`;

-- COMMAND ----------

-- Ejemplo de REVOKE: retirar el acceso de lectura a un grupo (se usa en la demostración)
-- REVOKE SELECT ON SCHEMA retail_dev.gold FROM `grp_analistas_sur`;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 5. Comentarios y tags (descubrimiento y clasificación)

-- COMMAND ----------

ALTER TABLE gold.dim_cliente SET TAGS ('capa' = 'gold', 'dominio' = 'ventas', 'pii' = 'true');
ALTER TABLE gold.fact_ventas SET TAGS ('capa' = 'gold', 'dominio' = 'ventas', 'pii' = 'false');
ALTER TABLE gold.dim_producto SET TAGS ('capa' = 'gold', 'dominio' = 'ventas');
ALTER TABLE silver.clientes_limpios SET TAGS ('capa' = 'silver', 'pii' = 'true');

-- COMMAND ----------

ALTER TABLE gold.dim_cliente ALTER COLUMN email SET TAGS ('clasificacion' = 'dato_personal');
ALTER TABLE gold.dim_cliente ALTER COLUMN telefono SET TAGS ('clasificacion' = 'dato_personal');

-- COMMAND ----------

COMMENT ON TABLE gold.mart_ventas_mensuales IS 'Ventas netas por mes, categoría y canal. Fuente: gold.fact_ventas + gold.dim_producto';
COMMENT ON COLUMN gold.fact_ventas.importe_neto IS 'cantidad x precio_unitario x (1 - descuento), sin IVA';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 6. Evidencias

-- COMMAND ----------

SHOW GRANTS ON SCHEMA retail_dev.gold;

-- COMMAND ----------

SHOW GRANTS ON CATALOG retail_dev;

-- COMMAND ----------

-- Row filter y máscaras activos (consulta al catálogo de información)
SELECT table_name, column_name, mask_name FROM retail_dev.information_schema.column_masks;

-- COMMAND ----------

SELECT table_name, filter_name FROM retail_dev.information_schema.row_filters;

-- COMMAND ----------

SELECT table_name, tag_name, tag_value FROM retail_dev.information_schema.table_tags ORDER BY table_name, tag_name;

-- COMMAND ----------

-- Vista de lo que ve un analista sin privilegios (email enmascarado, solo su región)
SELECT cliente_id, nombre, email, telefono, region FROM gold.dim_cliente LIMIT 5;
