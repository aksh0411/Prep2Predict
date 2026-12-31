"""Run exported Python against synthetic inputs and compare actual file bytes."""

from __future__ import annotations

import sys
import tempfile
import unittest
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from backend.pipelines.large_engine import DuckDBSessionStore
from backend.pipelines.recipe import generate_pandas_recipe
from backend.pipelines.cleaning import detect_csv_encoding, transcode_csv_to_utf8, to_py_scalar


def load_script(script):
    scope = {"__name__": "exported_recipe"}
    exec(compile(script, "exported_recipe.py", "exec"), scope)
    return scope


class RecipeTests(unittest.TestCase):
    def setUp(self):
        work = tempfile.TemporaryDirectory(prefix="dataclean_recipe_")
        self.addCleanup(work.cleanup)
        self.folder = Path(work.name)
        self.out = self.folder / "result.csv"
        self.store = DuckDBSessionStore()
        self.addCleanup(self.store.close_all)

    def test_advanced_steps_and_source_encoding(self):
        source = self.folder / "prices.csv"
        original = (
            "code;city;price;group;note\n"
            "001; Café ;$12;A;ok\n"
            "002; Lima ;$80;B;ok\n"
            "003; Oslo ;$90;A;ok\n"
            "004; Lima ;$400;A;ok\n"
        ).encode("cp1252")
        source.write_bytes(original)
        session = self.store.create_from_file(source, encoding="cp1252")
        for step in [
            {"action": "column-rules", "column_rules": {"city": {"trim": True, "rename": "town"}}},
            {"action": "fix-numeric-text", "columns": ["price"]},
            {"action": "validate-rules", "rules": [
                {"kind": "bounds", "col": "price", "max_val": 200, "mode": "drop"}
            ]},
            {"action": "winsorize", "method": "range", "range_max": 85, "columns": ["price"]},
            {"action": "minmax", "columns": ["price"]},
            {"action": "one-hot-encode", "columns": ["group"]},
            {"action": "drop-column", "columns": ["note"]},
        ]:
            session.apply_action(step, push_snap=False)
        expected = session.export_to_file("csv")[0].read_bytes()
        script = load_script(session.build_python_recipe())
        self.assertEqual(script["RECIPE"]["encoding"], "cp1252")
        self.assertEqual(len(script["RECIPE"]["steps"]), 7)
        script["replay"](source, self.out)
        self.assertEqual(self.out.read_bytes(), expected)
        self.assertEqual(source.read_bytes(), original)
        frame = script["read_result"](self.out)
        self.assertEqual(frame.code.tolist(), ["001", "002", "003"])
        self.assertEqual(frame.town.iloc[0], "Café")
        self.assertEqual(frame.group_B.tolist(), ["0", "1", "0"])

    def test_formats_and_formula_option(self):
        frame = pd.DataFrame({"ID": ["001", "002"], "comment": ["=1+1", "-5"]})
        for ext in ("xlsx", "parquet", "json"):
            with self.subTest(ext=ext):
                source = self.folder / f"data.{ext}"
                output = self.folder / f"{ext}.csv"
                if ext == "xlsx":
                    # An actual Excel formula would be evaluated on workbook read.
                    frame.assign(comment=["+text", "-5"]).to_excel(source, index=False)
                elif ext == "parquet":
                    frame.to_parquet(source, index=False)
                else:
                    frame.to_json(source, orient="records")
                session = self.store.create_from_file(source)
                expected = session.export_to_file("csv", neutralize_formulas=True)[0].read_bytes()
                script = load_script(session.build_python_recipe())
                script["replay"](source, output, neutralize_formulas=True)
                self.assertEqual(output.read_bytes(), expected)
                df = script["read_result"](output)
                self.assertEqual(df.ID.tolist(), ["001", "002"])
                self.assertTrue(df.comment.iloc[0].startswith("'"))
                self.assertEqual(df.comment.iloc[1], "-5")

    def test_conflict_approval_required(self):
        source = self.folder / "orders.csv"
        source.write_text("id,val\nA,1\nA,2\nB,3\n", encoding="utf-8")
        session = self.store.create_from_file(source)
        group = session.inspect_conflicts(["id"])["groups"][0]
        step = {"action": "resolve-conflicts", "conflict_reason": "verified", "key_columns": ["id"],
                "choices": {group["group_key"]: group["records"][0]["__row_num__"]}}
        legacy = load_script(generate_pandas_recipe(source.name, [step]))
        with self.assertRaisesRegex(ValueError, "Conflict"):
            legacy["replay"](source, self.out)
        self.assertFalse(self.out.exists())
        session.apply_action(step, push_snap=False)
        script = load_script(session.build_python_recipe())
        script["replay"](source, self.out)
        self.assertEqual(script["read_result"](self.out).val.tolist(), ["1", "3"])
        source.write_text("id,val\nB,3\nA,1\nA,2\n", encoding="utf-8")
        other = self.folder / "another.csv"
        with self.assertRaises(ValueError):
            script["replay"](source, other)
        self.assertFalse(other.exists())

    def test_untrusted_literals_and_existing_files(self):
        source = self.folder / "input.csv"
        initial = b"id,comment\n001,\n002,test\n"
        source.write_bytes(initial)
        text = """quoted ' and " values\nraise Exception('not code')\n\u2603"""
        script = load_script(generate_pandas_recipe(
            source.name,
            [{"action": "impute-constant", "columns": ["comment"], "constant_value": text}],
            expected_columns=["id", "comment"],
        ))
        with self.assertRaises(FileExistsError):
            script["replay"](source, source)
        self.assertEqual(source.read_bytes(), initial)
        script["replay"](source, self.out)
        self.assertEqual(script["read_result"](self.out).comment.iloc[0], text)
        with self.assertRaises(FileExistsError):
            script["replay"](source, self.out)
        source.write_bytes(b"id,changed\n1,ok\n")
        other = self.folder / "new.csv"
        with self.assertRaisesRegex(ValueError, "Column names"):
            script["replay"](source, other)
        self.assertFalse(other.exists())

    def test_demo_is_self_contained_in_local_project(self):
        session = self.store.ensure_sample()
        session.apply_action({"action": "deduplicate"}, push_snap=False)
        script = load_script(session.build_python_recipe())
        script["replay"](output=self.out)
        self.assertEqual(self.out.read_bytes(), session.export_to_file("csv")[0].read_bytes())

    def test_decode_boundaries_and_scalar_precision(self):
        source = self.folder / "sample.csv"
        source.write_bytes("city\nCafé".encode("cp1252"))
        self.assertEqual(detect_csv_encoding(source), "cp1252")
        with self.assertRaises(UnicodeDecodeError):
            transcode_csv_to_utf8(source, self.out, "utf-8")
        source.write_bytes("city\nCafé\n".encode("utf-8"))
        self.assertEqual(detect_csv_encoding(source, sample_bytes=9), "utf-8")
        self.assertEqual(to_py_scalar(pd.Timestamp("2026-02-01 13:14:15")), "2026-02-01 13:14:15")
        self.assertEqual(to_py_scalar(1.123456789), 1.123456789)


if __name__ == "__main__":
    unittest.main(verbosity=2)
