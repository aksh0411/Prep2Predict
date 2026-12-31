"""Regression checks for local imports, precision, and reviewed transformations."""
import json
from pathlib import Path
import tempfile
import unittest

from openpyxl import load_workbook

from backend.pipelines.large_engine import DuckDBSessionStore, UPLOAD_TMP


class Safeguards(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.store = DuckDBSessionStore()
        self.addCleanup(self.store.close_all)

    def load(self, text, name="test.csv"):
        source = self.root / name
        source.write_text(text, encoding="utf-8")
        return self.store.create_from_file(source)

    def test_key_disagreements_and_zero_row_guards(self):
        s = self.load("id,amount,blank\n001,30,\n001,35,\n002,10,\n")
        op = {"action": "deduplicate", "columns": ["id"]}
        for apply in (s.apply_action, s.preview_action, lambda a: s.export_to_file("csv", preview_params=a)):
            with self.assertRaisesRegex(ValueError, "Conflicting"):
                apply(op)
        for push in (True, False):
            with self.assertRaisesRegex(ValueError, "every row"):
                s.apply_action({"action": "drop-null-rows"}, push_snap=push)
        self.assertEqual(s.row_count(), 3)
        self.assertFalse(s.undo_stack)
        self.assertFalse(s.action_journal)
        self.assertEqual((self.root / "test.csv").read_text(), "id,amount,blank\n001,30,\n001,35,\n002,10,\n")

    def test_review_and_original_rows_through_history(self):
        s = self.load("id,val\n001,30\n001,30\n001,35\n002,10\n")
        s.apply_action({"action": "deduplicate"})
        key = s.inspect_conflicts(["id"])["groups"][0]["group_key"]
        op = {"action": "resolve-conflicts", "key_columns": ["id"], "choices": {key: 3}}
        for reason in (None, "", "custom text"):
            with self.assertRaisesRegex(ValueError, "reason"):
                s.apply_action(dict(op, conflict_reason=reason))
        s.apply_action(dict(op, conflict_reason="verified"))
        report = s.build_audit_report()
        self.assertEqual(report["original_rows"], 4)
        first, second = report["steps"]
        self.assertEqual(first["row_changes"][0]["original_row"], 2)
        self.assertEqual(second["row_changes"][0]["original_row"], 1)
        self.assertTrue(second["row_changes"][0]["removed"])
        self.assertEqual(second["selected_rows"], [3])
        self.assertEqual(second["conflict_reason"], "verified")
        self.assertNotIn("001", json.dumps(report))
        self.assertTrue(s.undo())
        self.assertEqual(s.build_audit_report()["steps"], [first])
        self.assertTrue(s.redo())
        self.assertEqual(s.build_audit_report()["steps"], [first, second])
        self.assertTrue(s.restore_original())
        self.assertEqual(s.build_audit_report()["steps"], [])

    def test_recognize_rejects_and_hide_derived_names(self):
        s = self.load("id,cat\n1,PRIVATE_VALUE\n2,Blue\n3,extra,field\n4,Blue\n", "PRIVATE_INPUT.csv")
        s.apply_action({"action": "one-hot-encode", "columns": ["cat"]})
        s.apply_action({"action": "drop-column", "columns": ["cat_PRIVATE_VALUE"]})
        report = s.build_audit_report()
        self.assertEqual(report["rejects_count"], 1)
        self.assertEqual(report["original_rows"], 3)
        self.assertNotIn("PRIVATE", json.dumps(report))
        self.assertIn("PRIVATE", json.dumps(s.build_audit_report(include_samples=True)))

    def test_header_validation_and_quoted_semicolon(self):
        for header in ("id,id", "id, ID ", "id,", "id,__row_num__"):
            with self.assertRaisesRegex(ValueError, "header|reserved"):
                self.load(header + "\n1,a\n2,b\n")
        s = self.load('"id;code";"text"\n001;"A;B"\n')
        self.assertEqual(s.get_profile()["preview"]["rows"][0]["id;code"], "001")

    def test_json_numbers_excel_and_browser(self):
        s = self.load('[{"id":9007199254740993},{"id":9007199254740992}]', "ids.json")
        prof = s.get_profile()
        self.assertFalse(prof["import_info"]["raw_text_mode"])
        expected = ["9007199254740993", "9007199254740992"]
        self.assertEqual([r["id"] for r in prof["preview"]["rows"]], expected)
        wb = load_workbook(s.export_to_file("xlsx")[0], read_only=True)
        try:
            self.assertEqual([r[0] for r in list(wb.active.values)[1:]], expected)
        finally:
            wb.close()

    def test_no_op_and_unfixable_validation(self):
        s = self.load("id,day\n001,\n002,yes\n")
        self.assertEqual(s.apply_action({"action":"cast", "target_type":"string", "columns":["id"]})["affected"], 0)
        with self.assertRaisesRegex(ValueError, "already missing"):
            s.apply_action({"action": "validate-rules", "rules":[
                {"kind":"requires", "when_col":"id", "then_col":"day", "mode":"blank"}]})
        self.assertFalse(s.undo_stack)
        self.assertFalse(s.action_journal)

    def test_upload_move_scope_and_redecode(self):
        path = self.root / "own.csv"
        path.write_text("id,x\n001,a\n", encoding="utf8")
        with self.assertRaisesRegex(ValueError, "disposable"):
            self.store.create_from_file(path, copy_to_work_dir=True, move_upload=True)
        self.assertTrue(path.exists())
        with tempfile.NamedTemporaryFile(dir=UPLOAD_TMP, suffix=".csv", delete=False) as f:
            f.write(path.read_bytes())
            src = Path(f.name)
        self.addCleanup(src.unlink, missing_ok=True)
        s = self.store.create_from_file(src, copy_to_work_dir=True, move_upload=True)
        self.assertFalse(src.exists())
        s.redecode("utf-8")
        self.assertEqual(s.source_path.read_bytes(), path.read_bytes())

    def test_bounded_audit(self):
        s = self.load("id,text\n" + "".join(f"{i},  hello   world\n" for i in range(600)))
        s.apply_action({"action": "trim", "columns": ["text"]})
        result = s.build_audit_report()["steps"][0]
        self.assertTrue(result["truncated"])
        self.assertEqual(len(result["row_changes"]), 500)
        self.assertEqual(result["rows_after"], 600)

    def test_flag_only_is_audited_and_undoable(self):
        s = self.load("id,qty\n001,5\n002,10\n")
        op = {"action":"validate-rules", "rules":[{"kind":"bounds", "mode":"flag",
                                                   "col":"qty", "max_val":7}]}
        self.assertFalse(s.preview_action(op)["has_changes"])
        self.assertFalse(s.action_journal)
        meta = s.apply_action(op)
        self.assertEqual(meta["resolved_delta"], 0)
        self.assertTrue(meta["journaled"])
        self.assertEqual(s.build_workflow_json()["steps"], [op])
        self.assertEqual(s.build_audit_report()["steps"][0]["row_changes"],
                         [{"original_row":2, "reason":"flagged", "removed":False}])
        self.assertTrue(s.undo())
        self.assertFalse(s.validation_findings)
        self.assertFalse(s.build_audit_report()["steps"])
        self.assertTrue(s.redo())
        self.assertEqual(s.validation_findings[0]["violations"], 1)

    def test_advanced_empty_table_rejection(self):
        s = self.load("id,x\n1,NA\n2,NULL\n")
        action = {"action":"column-rules", "column_rules":{"x":{
            "normalize_placeholders":True, "missing":"drop"}}}
        with self.assertRaisesRegex(ValueError, "every row"):
            s.apply_action(action)
        self.assertFalse(s.undo_stack)
        self.assertEqual(s.row_count(), 2)
