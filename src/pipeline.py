"""Pipeline de Movimientos Financieros — Tyba Data Engineering.

Ingiere cortes diarios en formato Parquet, los normaliza y los consolida de
forma evolutiva (SCD Tipo 2) sobre DuckDB, manteniendo trazabilidad completa
de registros nuevos, corregidos y eliminados entre cortes.

Decisiones de diseño y justificación: ver docs/DECISIONS.md.

Puntos clave de la arquitectura:
- Lectura nativa en DuckDB (`read_parquet`) + limpieza en SQL: evita cargar
  millones de filas en memoria con Pandas (requisito de escala del enunciado).
- Identidad sintética: el glosario define un `id` de transacción que NO existe
  en los datos (solo `id_cliente`, que se repite). Se reconstruye una llave
  natural + un ordinal `dup_seq` que desempata las tuplas no únicas sin perder
  ni fabricar transacciones. Ver docs/DECISIONS.md §Identidad.
- `row_hash` (hash-diff) sobre los atributos variables para detectar
  correcciones sin comparar columna por columna.
- Idempotencia: cada corte se registra en `cortes_procesados`; reprocesar el
  mismo corte es un no-op (seguro para `docker compose up` repetido).
"""

import logging
import os
from datetime import datetime

import duckdb

import analytics

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
)

# --------------------------------------------------------------------------
# Normalización de vocabularios cerrados (categóricos).
#
# `type` y `fund` llegan con inconsistencias de mayúsculas/espacios pero su
# dominio es cerrado y pequeño. Se modela como DATOS (tablas de referencia),
# no como código: agregar un mapeo nuevo es una fila, no un `if`. Los valores
# no vistos hacen fallback a su forma normalizada (nunca se pierden en silencio).
# --------------------------------------------------------------------------
TYPE_CANONICAL = {
    "in": "entrada",
    "entrada": "entrada",
    "out": "salida",
    "salida": "salida",
}

FUND_CANONICAL = {
    "renta fija": "Renta Fija",
    "renta variable": "Renta Variable",
    "crecimiento": "Crecimiento",
    "conservador": "Conservador",
    "balanceado": "Balanceado",
    "internacional": "Internacional",
    "mercado monetario": "Mercado Monetario",
}

# Orden de columnas de la tabla histórica (fuente de verdad para los INSERT).
HIST_COLUMNS = (
    "tx_id, dup_seq, id_cliente, date, product, type, fund, amount, "
    "description, commercial_name, row_hash, valid_from, valid_to, "
    "is_active, change_type, closed_reason"
)


def create_schema(con):
    """Crea las tablas destino si no existen (idempotente)."""
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS movimientos_historicos (
            tx_id           VARCHAR,   -- identidad lógica (llave natural + dup_seq)
            dup_seq         INTEGER,   -- desempate de tuplas no únicas
            id_cliente      VARCHAR,
            date            VARCHAR,
            product         VARCHAR,
            type            VARCHAR,
            fund            VARCHAR,
            amount          DOUBLE,
            description     VARCHAR,
            commercial_name VARCHAR,
            row_hash        VARCHAR,   -- hash-diff de atributos variables
            valid_from      VARCHAR,   -- corte en que esta versión pasó a activa
            valid_to        VARCHAR,   -- corte en que se cerró (NULL si activa)
            is_active       BOOLEAN,   -- TRUE = versión vigente
            change_type     VARCHAR,   -- evento que creó la versión: nuevo | corregido
            closed_reason   VARCHAR    -- por qué se cerró: NULL | corregido | eliminado
        );
        """
    )
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS cortes_procesados (
            corte_id     VARCHAR PRIMARY KEY,
            load_seq     INTEGER,       -- orden monotónico de aplicación
            processed_at VARCHAR
        );
        """
    )


def load_reference_tables(con):
    """Materializa los mapeos categóricos como tablas de referencia en DuckDB."""
    for name, mapping in (("ref_type", TYPE_CANONICAL), ("ref_fund", FUND_CANONICAL)):
        con.execute(
            f"CREATE OR REPLACE TABLE {name}(raw_key VARCHAR, canonical VARCHAR)"
        )
        con.executemany(
            f"INSERT INTO {name} VALUES (?, ?)", list(mapping.items())
        )


def build_staging(con, file_path):
    """Lee el Parquet y produce `stg_movimientos` limpia, con tx_id y row_hash.

    Toda la limpieza ocurre en SQL (set-based) para escalar a millones de filas.
    """
    con.execute(
        """
        CREATE OR REPLACE TABLE stg_movimientos AS
        WITH raw AS (
            SELECT * FROM read_parquet(?)
        ),
        norm AS (
            SELECT
                CAST(id_cliente AS VARCHAR)                          AS id_cliente,
                CAST(date AS VARCHAR)                                AS date,
                trim(CAST(product AS VARCHAR))                       AS product,
                -- Normalización categórica vía tablas de referencia + fallback.
                COALESCE(
                    rt.canonical,
                    lower(trim(CAST(raw.type AS VARCHAR)))
                )                                                    AS type,
                COALESCE(
                    rf.canonical,
                    regexp_replace(lower(trim(CAST(raw.fund AS VARCHAR))), '\\s+', ' ', 'g')
                )                                                    AS fund,
                CAST(amount AS DOUBLE)                               AS amount,
                -- Nulos/vacíos de texto -> sentinela explícita.
                COALESCE(NULLIF(trim(CAST(description AS VARCHAR)), ''), 'Sin Especificar')
                                                                     AS description,
                COALESCE(NULLIF(trim(CAST(commercial_name AS VARCHAR)), ''), 'Sin Especificar')
                                                                     AS commercial_name
            FROM raw
            LEFT JOIN ref_type rt
                ON lower(trim(CAST(raw.type AS VARCHAR))) = rt.raw_key
            LEFT JOIN ref_fund rf
                ON regexp_replace(lower(trim(CAST(raw.fund AS VARCHAR))), '\\s+', ' ', 'g')
                   = rf.raw_key
        ),
        seq AS (
            SELECT
                *,
                -- Ordinal determinista: desempata tuplas no únicas SIN perder
                -- ni fabricar filas. El orden es por reproducibilidad, no por
                -- estabilidad semántica (ver docs/DECISIONS.md §Colisiones).
                row_number() OVER (
                    PARTITION BY id_cliente, date, product, type, fund
                    ORDER BY amount NULLS LAST, description, commercial_name
                ) AS dup_seq
            FROM norm
        )
        SELECT
            -- tx_id: identidad. concat_ws con separador '|' evita colisiones
            -- por concatenación (ej: 'a'||'bc' == 'ab'||'c').
            sha256(concat_ws('|', id_cliente, date, product, type, fund,
                             CAST(dup_seq AS VARCHAR)))                       AS tx_id,
            -- row_hash: hash-diff de atributos variables. COALESCE evita que un
            -- amount NULL propague NULL a todo el hash (bug clásico de SQL).
            sha256(concat_ws('|', COALESCE(CAST(amount AS VARCHAR), '<NULL>'),
                             description, commercial_name))                    AS row_hash,
            id_cliente, date, product, type, fund, amount,
            description, commercial_name, dup_seq
        FROM seq;
        """,
        [file_path],
    )


def process_file(con, file_path, corte_id):
    """Ingiere un corte y aplica la evolución SCD2 sobre la tabla histórica."""
    logging.info("Procesando corte %s desde %s", corte_id, file_path)

    already = con.execute(
        "SELECT count(*) FROM cortes_procesados WHERE corte_id = ?", [corte_id]
    ).fetchone()[0]
    if already:
        logging.info("Corte %s ya fue procesado; se omite (idempotencia).", corte_id)
        return

    build_staging(con, file_path)

    is_initial = (
        con.execute("SELECT count(*) FROM cortes_procesados").fetchone()[0] == 0
    )

    if is_initial:
        logging.info("Carga inicial: todos los registros entran como 'nuevo'.")
        con.execute(
            f"""
            INSERT INTO movimientos_historicos ({HIST_COLUMNS})
            SELECT tx_id, dup_seq, id_cliente, date, product, type, fund, amount,
                   description, commercial_name, row_hash,
                   ? AS valid_from, NULL AS valid_to, TRUE AS is_active,
                   'nuevo' AS change_type, NULL AS closed_reason
            FROM stg_movimientos;
            """,
            [corte_id],
        )
    else:
        logging.info("Aplicando evolución SCD2 para el corte %s...", corte_id)

        # (a) Cerrar versiones CORREGIDAS: tx_id presente pero con row_hash
        #     distinto. `IS DISTINCT FROM` trata NULL de forma segura.
        con.execute(
            """
            UPDATE movimientos_historicos
            SET valid_to = ?, is_active = FALSE, closed_reason = 'corregido'
            WHERE is_active = TRUE
              AND EXISTS (
                  SELECT 1 FROM stg_movimientos s
                  WHERE s.tx_id = movimientos_historicos.tx_id
                    AND s.row_hash IS DISTINCT FROM movimientos_historicos.row_hash
              );
            """,
            [corte_id],
        )

        # (b) Cerrar versiones ELIMINADAS: tx_id ya no aparece en el corte.
        #     No se inserta versión nueva -> el eliminado NO queda activo.
        con.execute(
            """
            UPDATE movimientos_historicos
            SET valid_to = ?, is_active = FALSE, closed_reason = 'eliminado'
            WHERE is_active = TRUE
              AND NOT EXISTS (
                  SELECT 1 FROM stg_movimientos s
                  WHERE s.tx_id = movimientos_historicos.tx_id
              );
            """,
            [corte_id],
        )

        # (c) Insertar la versión vigente de los CORREGIDOS.
        con.execute(
            f"""
            INSERT INTO movimientos_historicos ({HIST_COLUMNS})
            SELECT s.tx_id, s.dup_seq, s.id_cliente, s.date, s.product, s.type,
                   s.fund, s.amount, s.description, s.commercial_name, s.row_hash,
                   ?, NULL, TRUE, 'corregido', NULL
            FROM stg_movimientos s
            WHERE EXISTS (
                SELECT 1 FROM movimientos_historicos h
                WHERE h.tx_id = s.tx_id
                  AND h.valid_to = ?
                  AND h.closed_reason = 'corregido'
            );
            """,
            [corte_id, corte_id],
        )

        # (d) Insertar los NUEVOS: tx_id nunca visto en la historia.
        con.execute(
            f"""
            INSERT INTO movimientos_historicos ({HIST_COLUMNS})
            SELECT s.tx_id, s.dup_seq, s.id_cliente, s.date, s.product, s.type,
                   s.fund, s.amount, s.description, s.commercial_name, s.row_hash,
                   ?, NULL, TRUE, 'nuevo', NULL
            FROM stg_movimientos s
            WHERE NOT EXISTS (
                SELECT 1 FROM movimientos_historicos h WHERE h.tx_id = s.tx_id
            );
            """,
            [corte_id],
        )

    # Registrar el corte como procesado (idempotencia + orden de aplicación).
    load_seq = con.execute(
        "SELECT COALESCE(max(load_seq), 0) + 1 FROM cortes_procesados"
    ).fetchone()[0]
    con.execute(
        "INSERT INTO cortes_procesados VALUES (?, ?, ?)",
        [corte_id, load_seq, datetime.now().isoformat(timespec="seconds")],
    )
    logging.info("Corte %s procesado exitosamente.", corte_id)


def main():
    here = os.path.dirname(os.path.abspath(__file__))
    repo = os.path.dirname(here)

    raw_dir = os.getenv("RAW_DATA_PATH", os.path.join(repo, "data", "data", "raw"))
    db_path = os.getenv(
        "OUTPUT_DB_PATH", os.path.join(repo, "data", "output", "tyba.duckdb")
    )

    os.makedirs(os.path.dirname(db_path), exist_ok=True)

    logging.info("Conectando a DuckDB en %s", db_path)
    con = duckdb.connect(db_path)
    try:
        create_schema(con)
        load_reference_tables(con)

        cortes = [
            ("T", os.path.join(raw_dir, "movimientos_dia_T.parquet")),
            ("T1", os.path.join(raw_dir, "movimientos_dia_T1.parquet")),
        ]
        for corte_id, path in cortes:
            if os.path.exists(path):
                process_file(con, path, corte_id)
            else:
                logging.error("No se encontró el archivo %s", path)

        logging.info("Generando insights...")
        analytics.generate_insights(con, db_path)
    finally:
        con.close()


if __name__ == "__main__":
    main()
