"""Regression cases for DataClean's DuckDB transformations. Synthetic data only."""

from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from backend.pipelines.large_engine import DuckDBSession, ROW_ID_COL


class RuleTests(unittest.TestCase):
    def setUp(self):
        self.session = DuckDBSession("rules-test", "synthetic.csv")
        self.addCleanup(self.session.close)

    def load(self, sql):
        self.session.con.execute(f"CREATE OR REPLACE TABLE data AS {sql}")
        self.session._invalidate_cache()

    def rows(self):
        return self.session.con.execute(
            f"SELECT * EXCLUDE ({ROW_ID_COL}) FROM data ORDER BY {ROW_ID_COL}"
        ).fetchall()

    def test_fractional_fills_and_invalid_constants(self):
        for kind in ("mean", "median"):
            self.load(f"SELECT * FROM (VALUES (1,1),(2,2),(3,NULL)) t({ROW_ID_COL},n)")
            request = {"action": "impute-" + kind, "columns": ["n"]}
            self.assertTrue(self.session.preview_action(request)["has_changes"])
            self.assertEqual(self.rows()[-1], (None,))
            self.session.apply_action(request)
            self.assertEqual(self.rows(), [(1,), (2,), (1.5,)])
            self.session.undo()
            for bad in ("unknown", "", "NaN", "Infinity"):
                with self.assertRaises(ValueError):
                    self.session.apply_action({"action": "impute-constant", "constant_value": bad})
                self.assertEqual(self.rows()[-1], (None,))

    def test_normalize_drop_then_fill(self):
        self.load(f"""SELECT * FROM (VALUES
            (1,'yes','$10','ny'),(2,'N/A','90','a'),(3,'yes','NULL','NA'),(4,'yes','14',''))
            t({ROW_ID_COL},status,amount,city)""")
        request = {"action": "column-rules", "column_rules": {
            "status": {"missing": "drop", "normalize_placeholders": True},
            "amount": {"missing": "mean", "strip_currency": True, "normalize_placeholders": True},
            "city": {"missing": "custom", "custom_value": "  new   delhi ",
                     "trim": True, "case": "upper", "normalize_placeholders": True, "rename": "place"},
        }}
        self.assertEqual(self.session.preview_action(request)["impacts"]["rows_removed"], 1)
        self.session.apply_action(request)
        self.assertEqual(self.rows(), [("yes","10","NY"), ("yes","12.0","NEW DELHI"), ("yes","14","NEW DELHI")])
        self.assertEqual(self.session._fetch_schema()[-1][0], "place")

    def test_mode_uses_first_surviving_value(self):
        self.load(f"SELECT * FROM (VALUES (1,'z'), (2,'a'), (3,'')) t({ROW_ID_COL},val)")
        self.session.apply_action({"action": "impute-mode"})
        self.assertEqual(self.rows()[-1], ("z",))

    def test_conditional_null_is_not_a_match(self):
        self.load(f"SELECT * FROM (VALUES (1,NULL,NULL),(2,'yes',NULL),(3,'no','')) t({ROW_ID_COL},a,b)")
        request = {"action": "validate-rules", "rules": [
            {"kind": "requires", "when_col": "a", "when_op": "equals", "when_val": "yes",
             "then_col": "b", "mode": "drop"}]}
        self.assertEqual(self.session.preview_action(request)["impacts"]["rows_removed"], 1)
        self.session.apply_action(request)
        self.assertEqual(self.rows(), [(None,None), ("no","")])
        with self.assertRaises(ValueError):
            self.session.apply_action({"action": "validate-rules", "rules": [
                {"kind": "bounds", "col": "a", "min_val": 4, "max_val": 1}]})

    def test_currency_mixed_vs_clean(self):
        self.load(f"""SELECT * FROM (VALUES
            (1,'$1,200.50','$1,200.50'),(2,'1,50','2'),(3,'abc',NULL)) t({ROW_ID_COL},mixed,clean)""")
        self.session.apply_action({"action": "fix-numeric-text", "columns": ["mixed","clean"]})
        self.assertEqual(self.rows(), [("1200.50",1200.5), ("1,50",2.0), ("abc",None)])
        self.assertEqual(dict(self.session._fetch_schema()), {"mixed":"VARCHAR", "clean":"DOUBLE"})
        with self.assertRaises(ValueError):
            self.session.apply_action({"action": "cast-type", "columns": ["mixed"], "target_type": "float"})

    def test_detect_types_entire_column_and_time(self):
        self.load(f"""SELECT i AS {ROW_ID_COL}, CASE WHEN i=1501 THEN 'oops' ELSE '1' END AS mixed,
                   '2026-11-02 12:34:56' AS stamp FROM range(1,1502) t(i)""")
        self.session.apply_action({"action": "detect-types"})
        self.assertEqual(dict(self.session._fetch_schema()), {"mixed":"VARCHAR", "stamp":"TIMESTAMP"})
        self.assertEqual(self.rows()[-1][0], "oops")
        self.assertEqual(str(self.rows()[-1][1]), "2026-11-02 12:34:56")

    def test_both_uses_zscore_if_iqr_is_zero(self):
        self.load(f"SELECT i AS {ROW_ID_COL}, CASE WHEN i=20 THEN 100 ELSE 0 END AS n FROM range(1,21) t(i)")
        request = {"action": "winsorize", "method": "both", "z_threshold": 1.0, "columns": ["n"]}
        self.assertEqual(self.session.preview_action(request)["impacts"]["cells_modified"], 1)
        self.session.apply_action(request)
        self.assertLess(self.rows()[-1][0], 30)
        self.assertGreater(self.rows()[-1][0], 20)


if __name__ == "__main__":
    unittest.main()
