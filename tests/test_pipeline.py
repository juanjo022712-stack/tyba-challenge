"""Pruebas del pipeline SCD2.

Estrategia: en vez de mockear el motor SQL (lo que solo probaría los mocks),
usamos un DuckDB real en memoria y fixtures Parquet reales en un directorio
temporal. Así se ejercita la lógica SQL de verdad, que es donde vive el riesgo.
Es un test de integración de la unidad `process_file`, y es intencional.
"""

import os
import sys
import tempfile
import unittest

import duckdb
import pandas as pd

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "../src")))

import pipeline  # noqa: E402

RAW_COLS = [
    "id_cliente", "date", "product", "type", "fund",
    "amount", "description", "commercial_name",
]


def _row(id_cliente="CLI1", date="2024-01-01", product="Bonos", type="entrada",
         fund="Renta Fija", amount=100.0, description="Aporte",
         commercial_name="BBVA"):
    return dict(id_cliente=id_cliente, date=date, product=product, type=type,
                fund=fund, amount=amount, description=description,
                commercial_name=commercial_name)


class PipelineTestBase(unittest.TestCase):
    def setUp(self):
        self.con = duckdb.connect(":memory:")
        pipeline.create_schema(self.con)
        pipeline.load_reference_tables(self.con)
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.addCleanup(self.con.close)

    def _parquet(self, rows, name):
        path = os.path.join(self._tmp.name, name)
        pd.DataFrame(rows, columns=RAW_COLS).to_parquet(path, index=False)
        return path

    def _rows(self, sql):
        return self.con.execute(sql).fetchall()


class TestNormalizationAndInitialLoad(PipelineTestBase):
    def test_type_fund_normalized_and_all_new(self):
        rows = [
            _row(type="IN", fund="  renta   fija "),
            _row(id_cliente="CLI2", type="OUT", fund="RENTA VARIABLE"),
        ]
        pipeline.process_file(self.con, self._parquet(rows, "T.parquet"), "T")

        res = self._rows(
            "SELECT type, fund, change_type, is_active "
            "FROM movimientos_historicos ORDER BY id_cliente"
        )
        self.assertEqual(len(res), 2)
        self.assertEqual(res[0][:2], ("entrada", "Renta Fija"))
        self.assertEqual(res[1][:2], ("salida", "Renta Variable"))
        for r in res:
            self.assertEqual(r[2], "nuevo")
            self.assertTrue(r[3])

    def test_null_text_becomes_sentinel(self):
        rows = [_row(description=None, commercial_name=None)]
        pipeline.process_file(self.con, self._parquet(rows, "T.parquet"), "T")
        d, c = self._rows(
            "SELECT description, commercial_name FROM movimientos_historicos"
        )[0]
        self.assertEqual(d, "Sin Especificar")
        self.assertEqual(c, "Sin Especificar")


class TestScd2Evolution(PipelineTestBase):
    def _load_T(self, rows):
        pipeline.process_file(self.con, self._parquet(rows, "T.parquet"), "T")

    def _load_T1(self, rows):
        pipeline.process_file(self.con, self._parquet(rows, "T1.parquet"), "T1")

    def test_correction_closes_old_and_opens_new(self):
        self._load_T([_row(amount=100.0)])
        self._load_T1([_row(amount=150.0)])  # mismo tx_id, monto corregido

        versions = self._rows(
            "SELECT amount, is_active, change_type, closed_reason, valid_from, valid_to "
            "FROM movimientos_historicos ORDER BY is_active"
        )
        self.assertEqual(len(versions), 2)
        old, new = versions
        self.assertEqual((old[0], old[1], old[3], old[5]), (100.0, False, "corregido", "T1"))
        self.assertEqual((new[0], new[1], new[2], new[4]), (150.0, True, "corregido", "T1"))

    def test_deletion_closes_without_active_version(self):
        self._load_T([_row(id_cliente="A"), _row(id_cliente="B")])
        self._load_T1([_row(id_cliente="A")])  # B desaparece

        b = self._rows(
            "SELECT is_active, closed_reason FROM movimientos_historicos "
            "WHERE id_cliente='B'"
        )
        self.assertEqual(b, [(False, "eliminado")])
        # No debe existir ninguna versión ACTIVA de B (bug clásico corregido).
        active_b = self._rows(
            "SELECT count(*) FROM movimientos_historicos "
            "WHERE id_cliente='B' AND is_active"
        )[0][0]
        self.assertEqual(active_b, 0)

    def test_new_record_in_next_cut(self):
        self._load_T([_row(id_cliente="A")])
        self._load_T1([_row(id_cliente="A"), _row(id_cliente="C")])
        c = self._rows(
            "SELECT change_type, is_active, valid_from FROM movimientos_historicos "
            "WHERE id_cliente='C'"
        )
        self.assertEqual(c, [("nuevo", True, "T1")])

    def test_unchanged_stays_single_active_version(self):
        self._load_T([_row(id_cliente="A")])
        self._load_T1([_row(id_cliente="A")])  # idéntico
        a = self._rows(
            "SELECT change_type, is_active, valid_from, valid_to FROM movimientos_historicos "
            "WHERE id_cliente='A'"
        )
        self.assertEqual(a, [("nuevo", True, "T", None)])

    def test_collision_ordinal_preserves_both_transactions(self):
        # Misma llave natural, montos distintos -> 2 transacciones reales.
        rows = [_row(amount=14.0, description="Ajuste"),
                _row(amount=27.0, description="Traslado")]
        self._load_T(rows)
        preserved = self._rows(
            "SELECT dup_seq, amount FROM movimientos_historicos ORDER BY dup_seq"
        )
        self.assertEqual(preserved, [(1, 14.0), (2, 27.0)])
        distinct_ids = self._rows("SELECT count(DISTINCT tx_id) FROM movimientos_historicos")[0][0]
        self.assertEqual(distinct_ids, 2)


class TestNullAmountHashing(PipelineTestBase):
    def test_null_amount_does_not_break_hash_or_correction(self):
        # amount NULL no debe anular row_hash ni impedir detectar correcciones.
        p_t = self._parquet([_row(amount=None, description="X")], "T.parquet")
        pipeline.process_file(self.con, p_t, "T")
        null_hashes = self._rows(
            "SELECT count(*) FROM movimientos_historicos WHERE row_hash IS NULL"
        )[0][0]
        self.assertEqual(null_hashes, 0)

        # Corrige la descripción (amount sigue NULL) -> debe detectarse corregido.
        p_t1 = self._parquet([_row(amount=None, description="Y")], "T1.parquet")
        pipeline.process_file(self.con, p_t1, "T1")
        active = self._rows(
            "SELECT description, change_type FROM movimientos_historicos WHERE is_active"
        )
        self.assertEqual(active, [("Y", "corregido")])


class TestIdempotency(PipelineTestBase):
    def test_reprocessing_same_cut_is_noop(self):
        path = self._parquet([_row(), _row(id_cliente="A")], "T.parquet")
        pipeline.process_file(self.con, path, "T")
        before = self._rows("SELECT count(*) FROM movimientos_historicos")[0][0]

        pipeline.process_file(self.con, path, "T")  # mismo corte otra vez
        after = self._rows("SELECT count(*) FROM movimientos_historicos")[0][0]
        self.assertEqual(before, after)

        cortes = self._rows("SELECT count(*) FROM cortes_procesados WHERE corte_id='T'")[0][0]
        self.assertEqual(cortes, 1)


class TestMainOrchestration(unittest.TestCase):
    def test_main_wires_cuts_and_analytics(self):
        from unittest.mock import MagicMock, patch

        with patch("pipeline.duckdb.connect") as mock_connect, \
             patch("pipeline.os.path.exists", return_value=True), \
             patch("pipeline.os.makedirs"), \
             patch("pipeline.create_schema"), \
             patch("pipeline.load_reference_tables"), \
             patch("pipeline.process_file") as mock_process, \
             patch("pipeline.analytics.generate_insights") as mock_insights:
            mock_con = MagicMock()
            mock_connect.return_value = mock_con

            pipeline.main()

            self.assertEqual(mock_process.call_count, 2)  # T y T1
            mock_insights.assert_called_once()
            mock_con.close.assert_called_once()


if __name__ == "__main__":
    unittest.main()
