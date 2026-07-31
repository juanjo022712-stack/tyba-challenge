"""Capa semántica: insights agregados sobre el histórico SCD2.

`compute_insights` devuelve un dict de DataFrames (fácil de testear con
aserciones sobre valores exactos). `generate_insights` es el escritor delgado
que renderiza el reporte Markdown. Toda la agregación ocurre en SQL sobre la
historia activa; ya no hace falta el filtro `!= 'eliminado'` porque los
registros eliminados NO quedan activos.
"""

import os


def _latest_corte(con):
    """Devuelve el corte_id más reciente según el orden de aplicación."""
    row = con.execute(
        "SELECT corte_id FROM cortes_procesados ORDER BY load_seq DESC LIMIT 1"
    ).fetchone()
    return row[0] if row else None


def compute_insights(con):
    """Calcula todos los insights y los devuelve como dict de DataFrames."""
    latest = _latest_corte(con)
    insights = {}

    # 1) Volumetría del estado vigente (activos), por tipo de evento de origen.
    insights["estado_actual"] = con.execute(
        """
        SELECT change_type AS estado, COUNT(*) AS cantidad
        FROM movimientos_historicos
        WHERE is_active = TRUE
        GROUP BY change_type
        ORDER BY cantidad DESC
        """
    ).df()

    # 2) Evolución del último corte: nuevos, corregidos, eliminados, sin cambios.
    #    Se resuelve por load_seq para no depender del orden lexicográfico del
    #    corte_id.
    insights["evolucion_ultimo_corte"] = con.execute(
        """
        WITH ls AS (SELECT corte_id, load_seq FROM cortes_procesados),
             latest AS (SELECT max(load_seq) AS m FROM cortes_procesados)
        SELECT 'nuevo' AS evento, COUNT(*) AS cantidad
        FROM movimientos_historicos h
        JOIN ls ON ls.corte_id = h.valid_from, latest
        WHERE h.is_active = TRUE AND h.change_type = 'nuevo' AND ls.load_seq = latest.m
        UNION ALL
        SELECT 'corregido', COUNT(*)
        FROM movimientos_historicos h
        JOIN ls ON ls.corte_id = h.valid_from, latest
        WHERE h.is_active = TRUE AND h.change_type = 'corregido' AND ls.load_seq = latest.m
        UNION ALL
        SELECT 'eliminado', COUNT(*)
        FROM movimientos_historicos h
        JOIN ls ON ls.corte_id = h.valid_to, latest
        WHERE h.closed_reason = 'eliminado' AND ls.load_seq = latest.m
        UNION ALL
        SELECT 'sin_cambios', COUNT(*)
        FROM movimientos_historicos h
        JOIN ls ON ls.corte_id = h.valid_from, latest
        WHERE h.is_active = TRUE AND ls.load_seq < latest.m
        """
    ).df()

    # 3) Monto total por tipo de movimiento (sobre activos).
    insights["monto_por_tipo"] = con.execute(
        """
        SELECT type, SUM(amount) AS monto_total, COUNT(*) AS cantidad
        FROM movimientos_historicos
        WHERE is_active = TRUE
        GROUP BY type
        ORDER BY monto_total DESC
        """
    ).df()

    # 4) Top fondos por cantidad de transacciones activas.
    insights["top_fondos"] = con.execute(
        """
        SELECT fund, COUNT(*) AS cantidad, SUM(amount) AS monto_total
        FROM movimientos_historicos
        WHERE is_active = TRUE
        GROUP BY fund
        ORDER BY cantidad DESC
        """
    ).df()

    # 5) Transacciones activas por producto.
    insights["por_producto"] = con.execute(
        """
        SELECT product, COUNT(*) AS cantidad
        FROM movimientos_historicos
        WHERE is_active = TRUE
        GROUP BY product
        ORDER BY cantidad DESC
        """
    ).df()

    return latest, insights


def generate_insights(con, db_path=None):
    """Renderiza el reporte Markdown junto a la base de datos destino."""
    if db_path is None:
        db_path = os.getenv("OUTPUT_DB_PATH", "tyba.duckdb")
    output_file = os.path.join(os.path.dirname(db_path) or ".", "insights.md")

    latest, insights = compute_insights(con)

    sections = [
        ("estado_actual", "1. Volumetría del Estado Vigente (registros activos)"),
        (
            "evolucion_ultimo_corte",
            f"2. Evolución del Último Corte ({latest})",
        ),
        ("monto_por_tipo", "3. Monto Total por Tipo de Movimiento (activos)"),
        ("top_fondos", "4. Top Fondos por Transacciones Activas"),
        ("por_producto", "5. Transacciones Activas por Producto"),
    ]

    with open(output_file, "w", encoding="utf-8") as f:
        f.write("# Insights de Movimientos Financieros\n\n")
        f.write(f"_Corte más reciente procesado: **{latest}**_\n\n")
        for key, title in sections:
            f.write(f"## {title}\n\n")
            f.write(insights[key].to_markdown(index=False, floatfmt=",.2f"))
            f.write("\n\n")

    print(f"Insights generados en: {output_file}")
    return output_file
