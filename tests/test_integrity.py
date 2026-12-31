"""Disk-backed, synthetic integration checks for DataClean's mutation boundaries."""

import csv
import json
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from fastapi import HTTPException
from backend.main import WorkflowPayload, apply_workflow, store
from backend.pipelines.large_engine import ROW_ID_COL


class IntegrityTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)

    def load(self, text, filename="source.csv"):
        path = self.root / filename
        path.write_text(text, encoding="utf-8", newline="")
        session = store.create_from_file(path)
        self.addCleanup(store.delete, session.dataset_id)
        return session

    @staticmethod
    def rows(session):
        return session.con.execute(
            f"SELECT * EXCLUDE ({ROW_ID_COL}) FROM data ORDER BY {ROW_ID_COL}"
        ).fetchall()

    def test_resolve_only_reviewed_conflicts(self):
        s = self.load("id,val\n" + "".join(f"{i},a\n{i},b\n" for i in range(41)))
        review = s.inspect_conflicts(["id"])
        self.assertEqual(review["total_conflict_groups"], 41)
        self.assertEqual(len(review["groups"]), 40)
        request = {
            "action": "resolve-conflicts", "conflict_reason": "verified", "key_columns": ["id"],
            "choices": {g["group_key"]: g["records"][1]["__row_num__"] for g in review["groups"]},
        }
        self.assertEqual(s.preview_action(request)["impacts"]["rows_removed"], 40)
        s.apply_action(request)
        self.assertEqual(self.rows(s), [(str(i), "b") for i in range(40)] + [("40", "a"), ("40", "b")])
        self.assertEqual(s.inspect_conflicts(["id"])["total_conflict_groups"], 1)

    def test_large_group_and_stale_choices(self):
        s = self.load("id,val\n" + "".join(f"a,{i}\n" for i in range(26)) + "b,other\n")
        group = s.inspect_conflicts(["id"])["groups"][0]
        self.assertEqual(len(group["records"]), 26)
        key = group["group_key"]
        original = self.rows(s)
        with self.assertRaises(ValueError):
            s.apply_action({"action": "resolve-conflicts", "conflict_reason": "verified", "key_columns": ["id"], "choices": {key: 27}})
        self.assertEqual(self.rows(s), original)
        s.apply_action({"action": "resolve-conflicts", "conflict_reason": "verified", "key_columns": ["id"], "choices": {key: 26}})
        self.assertEqual(self.rows(s), [("a", "25"), ("b", "other")])
        saved = WorkflowPayload(**s.build_workflow_json())
        # A row number can still be valid after its corresponding value changed.
        t = self.load("id,val\n" + "".join(f"a,{i}\n" for i in reversed(range(26))) + "b,other\n", "new.csv")
        before = self.rows(t)
        with self.assertRaises(HTTPException) as rejected:
            apply_workflow(t.dataset_id, saved)
        self.assertEqual(rejected.exception.status_code, 400)
        self.assertEqual(self.rows(t), before)
        self.assertFalse(t.undo_stack)

    def test_dedup_preserves_rn_and_mileage(self):
        s = self.load("_rn,mileage,age\nfoo,25000,21\nfoo,25000,21\nbar,25000,121\n")
        profile = s.get_profile()
        self.assertEqual(profile["invalid_cells"], 1)
        self.assertEqual(profile["preview"]["invalid_cells"], {"3": {"age": "Age out of [0,120]"}})
        self.assertEqual(s.preview_action({"action": "deduplicate"})["impacts"]["rows_removed"], 1)
        s.apply_action({"action": "deduplicate"})
        self.assertEqual(self.rows(s), [("foo", "25000", "21"), ("bar", "25000", "121")])

    def test_safe_batch_preview_download_apply_and_single_undo(self):
        text = 'id,name,note\n001,"A  B",N/A\n001,"A  B",N/A\n001,A B,N/A\n002,B,\n'
        s = self.load(text)
        before = self.rows(s)
        preview = s.preview_action({"action": "apply-suggestions"})
        self.assertEqual(preview["impacts"]["rows_removed"], 1)
        self.assertEqual(preview["impacts"]["cells_modified"], 1)
        expected = [["id", "name", "note"], ["001", "A B", "N/A"], ["001", "A B", "N/A"], ["002", "B", ""]]
        path, _, _ = s.export_to_file("csv", preview_params={"action": "apply-suggestions"})
        with path.open(encoding="utf-8", newline="") as fp:
            self.assertEqual(list(csv.reader(fp)), expected)
        self.assertEqual(self.rows(s), before)
        self.assertFalse(s.undo_stack)
        s.apply_action({"action": "apply-suggestions"})
        current, _, _ = s.export_to_file("csv")
        self.assertEqual(path.read_bytes(), current.read_bytes())
        self.assertEqual(len(s.undo_stack), 1)
        self.assertTrue(s.undo())
        self.assertEqual(self.rows(s), before)
        self.assertEqual((self.root / "source.csv").read_text(encoding="utf-8"), text)

    def test_audit_redacts_formula_and_custom_values(self):
        s = self.load("id,note\n001,=PRIVATE_FORMULA\n002,\n")
        s.apply_action({"action": "impute-constant", "columns": ["note"], "constant_value": "PRIVATE_FILL"})
        report = s.build_audit_report()
        self.assertTrue(report["redacted"])
        self.assertEqual(report["formula_risks"][0]["column"], "Column 2")
        self.assertNotIn("PRIVATE", json.dumps(report))
        self.assertNotIn("sample_rows", report)

    def test_redecode_failure_preserves_history_and_snapshots(self):
        s = self.load("id,val\n001,x\n001,x\n002,y\n")
        original = self.rows(s)
        s.apply_action({"action": "deduplicate"})
        before = self.rows(s), s.build_workflow_json(), list(s.history_log), s.encoding_requested
        with self.assertRaises((UnicodeError, ValueError)):
            s.redecode(encoding="utf-16")
        self.assertEqual((self.rows(s), s.build_workflow_json(), s.history_log, s.encoding_requested), before)
        self.assertTrue(s.undo())
        self.assertEqual(self.rows(s), original)
        self.assertTrue(s.redo())
        self.assertEqual(self.rows(s), before[0])

    def test_comparison_counts_copies_and_rejects_unsafe_keys(self):
        s = self.load("id,val\n001,a\n002,b\n")
        other = self.root / "other.csv"
        other.write_text("id,val\n001,a\n001,a\n002,b\n", encoding="utf-8")
        diff = s.compare_with_file(other)
        self.assertEqual((diff["only_in_current"], diff["only_in_other"]), (0, 1))
        with self.assertRaises(ValueError):
            s.compare_with_file(other, ["id"])
        for key in ("", "   ", "\t"):
            with self.subTest(key=repr(key)), self.assertRaises(ValueError):
                other.write_text(f'id,val\n001,a\n"{key}",b\n', encoding="utf-8")
                s.compare_with_file(other, ["id"])
        other.write_text("id,val\n001,a\n002,b\n", encoding="utf-8")
        for keys in (["missing"], ["id", "missing"]):
            with self.subTest(keys=keys), self.assertRaises(ValueError):
                s.compare_with_file(other, keys)
        self.assertEqual(self.rows(s), [("001", "a"), ("002", "b")])

    def test_repeated_failures_on_fresh_session_are_atomic(self):
        s = self.load("id,note\n1,  keep me  \n2,ok\n")
        initial = self.rows(s)
        for _ in range(2):
            with self.assertRaises(HTTPException):
                apply_workflow(s.dataset_id, WorkflowPayload(
                    expected_columns=["id", "note"],
                    steps=[{"action":"trim"}, {"action":"cast-type", "columns":["note"], "target_type":"int"}]))
            self.assertEqual(self.rows(s), initial)
            self.assertEqual(s.undo_stack, [])
            self.assertIsNone(s._pending_deletes)
            self.assertFalse(list(s.work_dir.glob("snap_*.parquet")))

    def test_workflow_original_schema_replay_and_failure_rollback(self):
        text = "id,val,extra\n001,a,1\n002,b,2\n"
        s = self.load(text)
        s.apply_action({"action": "drop-column", "columns": ["extra"]})
        s.apply_action({"action": "column-rules", "column_rules": {"val": {"case": "upper", "rename": "city"}}})
        wf = WorkflowPayload(**s.build_workflow_json())
        self.assertEqual(wf.expected_columns, ["id", "val", "extra"])
        t = self.load(text, "new.csv")
        original = self.rows(t)
        apply_workflow(t.dataset_id, wf)
        self.assertEqual(self.rows(t), [("001", "A"), ("002", "B")])
        self.assertEqual(t._fetch_schema(), s._fetch_schema())
        self.assertEqual(len(t.undo_stack), 1)
        self.assertTrue(t.undo())
        self.assertEqual(self.rows(t), original)
        wf.steps.append({"action": "cast-type", "columns": ["city"], "target_type": "int"})
        with self.assertRaises(HTTPException) as rejected:
            apply_workflow(t.dataset_id, wf)
        self.assertEqual(rejected.exception.status_code, 400)
        self.assertEqual(self.rows(t), original)
        self.assertFalse(t.undo_stack)
        self.assertFalse(t.action_journal)
        self.assertTrue(t.redo())
        self.assertEqual(self.rows(t), self.rows(s))


if __name__ == "__main__":
    unittest.main()
