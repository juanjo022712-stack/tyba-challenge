"""Pruebas de la capa de analítica.

Se validan VALORES exactos de las agregaciones (no la mera presencia de un
substring en el Markdown), usando un DuckDB real en memoria con datos
controlados.
"""

import os
import sys
import tempfile
import unittest

import duckdb

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "../src")))

import analytics  # noqa: E402
import pipeline  # noqa: E402


class AnalyticsTestBase(unittest.TestCase):
    def setUp(self):
        self.con = duckdb.connect(":memory:")
        pipeline.create_schema(self.con)
        self.addCleanup(self.con.close)

        # Ledger de cortes: T (load_seq 1) y T1 (load_seq 2, el más reciente).
        self.con.execute(
            "INSERT INTO cortes_procesados VALUES ('T',1,'x'),('T1',2,'y')"
        )

        # id, dup, id_cli, date, prod, type, fund, amount, desc, comm, hash,
        # valid_from, valid_to, is_active, change_type, closed_reason
        self.con.execute(
            """
            INSERT INTO movimientos_historicos VALUES
            -- activos
            ('h1',1,'1','d','P1','entrada','Crecimiento',1000.0,'D','C','r1','T1',NULL,TRUE,'nuevo',NULL),
            ('h2',1,'2','d','P1','salida','Crecimiento',500.0,'D','C','r2','T1',NULL,TRUE,'corregido',NULL),
            ('h3',1,'3','d','P2','entrada','Renta Fija',200.0,'D','C','r3','T',NULL,TRUE,'nuevo',NULL),
            -- cerrados
            ('h4',1,'4','d','P2','salida','Renta Fija',999.0,'D','C','r4','T','T1',FALSE,'nuevo','eliminado'),
            ('h2',1,'2','d','P1','salida','Crecimiento',450.0,'D','C','r2o','T','T1',FALSE,'nuevo','corregido')
            """
        )


class TestComputeInsights(AnalyticsTestBase):
    def test_estado_actual_solo_activos(self):
        _, ins = analytics.compute_insights(self.con)
        estado = dict(zip(ins["estado_actual"]["estado"], ins["estado_actual"]["cantidad"]))
        self.assertEqual(estado, {"nuevo": 2, "corregido": 1})  # h1,h3 nuevos; h2 corregido

    def test_evolucion_ultimo_corte(self):
        _, ins = analytics.compute_insights(self.con)
        ev = dict(zip(
            ins["evolucion_ultimo_corte"]["evento"],
            ins["evolucion_ultimo_corte"]["cantidad"],
        ))
        self.assertEqual(ev["nuevo"], 1)        # h1 (valid_from T1)
        self.assertEqual(ev["corregido"], 1)    # h2 (valid_from T1)
        self.assertEqual(ev["eliminado"], 1)    # h4 (valid_to T1)
        self.assertEqual(ev["sin_cambios"], 1)  # h3 (valid_from T, sobrevive)

    def test_monto_por_tipo_suma_solo_activos(self):
        _, ins = analytics.compute_insights(self.con)
        montos = dict(zip(
            ins["monto_por_tipo"]["type"], ins["monto_por_tipo"]["monto_total"]
        ))
        self.assertAlmostEqual(montos["entrada"], 1200.0)  # h1 1000 + h3 200
        self.assertAlmostEqual(montos["salida"], 500.0)    # h2 500 (no el cerrado 450)
        # El eliminado h4 (999) NO cuenta: no está activo.
        self.assertNotIn(999.0, montos.values())


class TestGenerateInsightsWritesFile(AnalyticsTestBase):
    def test_writes_markdown_report(self):
        with tempfile.TemporaryDirectory() as d:
            db_path = os.path.join(d, "tyba.duckdb")
            out = analytics.generate_insights(self.con, db_path)
            self.assertTrue(os.path.exists(out))
            with open(out, encoding="utf-8") as f:
                content = f.read()
        self.assertIn("Corte más reciente procesado: **T1**", content)
        self.assertIn("Evolución del Último Corte", content)


if __name__ == "__main__":
    unittest.main()
