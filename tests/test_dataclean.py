"""Comprehensive end-to-end test suite for Prep2Predict backend, security, and performance."""

from __future__ import annotations

import http.client
import json
import shutil
import socket
import sys
import tempfile
import threading
import time
import unittest
import urllib.parse
import uuid
from pathlib import Path

import uvicorn

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from backend.main import APP_TOKEN, app, store  # noqa: E402
from backend.pipelines.large_engine import ROW_ID_COL  # noqa: E402


HEADERS = {"X-DataClean-Token": APP_TOKEN}


def _find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


class _LocalHttpResponse:
    def __init__(self, status: int, headers: dict[str, str], body: bytes) -> None:
        self.status_code = status
        self.headers = {k.lower(): v for k, v in headers.items()}
        self.content = body
        self.text = body.decode("utf-8", errors="replace")

    def json(self):
        return json.loads(self.text)


class _LocalServerClient:
    def __init__(self, port: int) -> None:
        self.host = "127.0.0.1"
        self.port = port

    def request(
        self,
        method: str,
        path: str,
        headers: dict[str, str] | None = None,
        json_body: dict | None = None,
        files: dict | None = None,
        data: dict[str, str] | None = None,
    ) -> _LocalHttpResponse:
        req_headers = dict(headers or {})
        body: bytes | None = None

        if files is not None:
            boundary = f"----dcsBoundary{uuid.uuid4().hex}"
            parts: list[bytes] = []
            for k, v in (data or {}).items():
                parts.append(
                    f"--{boundary}\r\nContent-Disposition: form-data; name=\"{k}\"\r\n\r\n{v}\r\n".encode("utf-8")
                )
            for field_name, (fname, file_obj, ctype) in files.items():
                file_bytes = file_obj.read()
                parts.append(
                    (
                        f"--{boundary}\r\n"
                        f"Content-Disposition: form-data; name=\"{field_name}\"; filename=\"{fname}\"\r\n"
                        f"Content-Type: {ctype}\r\n\r\n"
                    ).encode("utf-8")
                    + file_bytes
                    + b"\r\n"
                )
            parts.append(f"--{boundary}--\r\n".encode("utf-8"))
            body = b"".join(parts)
            req_headers["Content-Type"] = f"multipart/form-data; boundary={boundary}"
        elif json_body is not None:
            body = json.dumps(json_body).encode("utf-8")
            req_headers["Content-Type"] = "application/json"

        conn = http.client.HTTPConnection(self.host, self.port, timeout=30)
        try:
            conn.request(method, path, body=body, headers=req_headers)
            resp = conn.getresponse()
            raw = resp.read()
            hdrs = {k: v for k, v in resp.getheaders()}
            return _LocalHttpResponse(resp.status, hdrs, raw)
        finally:
            conn.close()

    def get(self, path: str, headers: dict[str, str] | None = None) -> _LocalHttpResponse:
        return self.request("GET", path, headers=headers)

    def post(
        self,
        path: str,
        headers: dict[str, str] | None = None,
        json: dict | None = None,
        files: dict | None = None,
        data: dict[str, str] | None = None,
    ) -> _LocalHttpResponse:
        return self.request("POST", path, headers=headers, json_body=json, files=files, data=data)

    def delete(self, path: str, headers: dict[str, str] | None = None) -> _LocalHttpResponse:
        return self.request("DELETE", path, headers=headers)


class DataCleanStudioTests(unittest.TestCase):
    server: uvicorn.Server
    server_thread: threading.Thread
    client: _LocalServerClient

    @classmethod
    def setUpClass(cls) -> None:
        port = _find_free_port()
        config = uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error")
        cls.server = uvicorn.Server(config)
        cls.server_thread = threading.Thread(target=cls.server.run, daemon=True)
        cls.server_thread.start()
        cls.client = _LocalServerClient(port)
        deadline = time.time() + 10.0
        while time.time() < deadline:
            try:
                r = cls.client.get("/api/health")
                if r.status_code == 200:
                    break
            except Exception:
                time.sleep(0.05)

    @classmethod
    def tearDownClass(cls) -> None:
        cls.server.should_exit = True
        cls.server_thread.join(timeout=5.0)
        store.close_all()

    def setUp(self) -> None:
        self.tmp = Path(tempfile.mkdtemp(prefix="dcs_test_"))

    def tearDown(self) -> None:
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_live_session_resume_and_expiry(self):
        path = self.tmp / "reload.csv"
        path.write_text("id,city\n001,Delhi\n001,Delhi\n002,Pune\n", encoding="utf-8")
        with path.open("rb") as f:
            r = self.client.post("/api/upload", headers=HEADERS, files={"file": ("reload.csv", f, "text/csv")})
        self.assertEqual(r.status_code, 200, r.text[:300])
        sid = r.json()["dataset_id"]
        self.addCleanup(store.delete, sid)
        loaded = store.get(sid)
        self.assertTrue(loaded.source_path.is_file())
        self.assertEqual(loaded.source_path.read_bytes(), path.read_bytes())
        resume = f"/api/resume/{sid}"
        self.assertEqual(self.client.get(resume).status_code, 403)
        result = self.client.post(f"/api/clean/{sid}", headers=HEADERS, json={"action":"deduplicate"}).json()
        payload = self.client.get(resume, headers=HEADERS).json()
        self.assertTrue(payload["can_undo"])
        self.assertEqual(payload["revision"], result["revision"])
        self.assertEqual(payload["profile"]["shape"]["rows"], 2)
        self.assertEqual(self.client.delete(f"/api/session/{sid}", headers=HEADERS).status_code, 200)
        self.assertEqual(self.client.get(resume, headers=HEADERS).status_code, 404)
        self.assertTrue(path.is_file())

    def test_conflicts_on_all_api_paths_and_blank_table_guard(self):
        path = self.tmp / "review.csv"
        path.write_text("id,price,empty\n001,30,\n001,35,\n002,10,\n", encoding="utf-8")
        session = store.create_from_file(path)
        sid = session.dataset_id
        self.addCleanup(store.delete, sid)
        rev = session.revision
        def post(route, body):
            return self.client.post("/api/"+route.replace("ID",sid), headers=HEADERS, json=body)
        group = session.inspect_conflicts(["id"])["groups"][0]
        resolution = {"action":"resolve-conflicts","key_columns":["id"],
                      "choices":{group["group_key"]:group["records"][1]["__row_num__"]}}
        for step in [resolution, {"action":"deduplicate","columns":["id"]},
                     {"action":"drop-null-rows","columns":["empty"]}]:
            r = post("clean/ID",step)
            self.assertEqual(r.status_code,400,r.text[:250])
            wf = {"steps":[step],"expected_columns":["id","price","empty"]}
            self.assertEqual(post("workflow/ID/apply",wf).status_code,400)
            self.assertEqual(session.revision,rev)
            self.assertEqual(session.row_count(),3)
            self.assertFalse(session.undo_stack)
        resolution["conflict_reason"] = "verified"
        response = post("preview/ID",resolution)
        self.assertEqual(response.status_code,200,response.text[:250])
        ticket = post("export-ticket/ID",{"preview_params":resolution,"expected_revision":rev}).json()["ticket"]
        preview = self.client.get(f"/api/export/{sid}?ticket={ticket}")
        self.assertEqual(preview.status_code,200,preview.text[:250])
        self.assertEqual(session.row_count(),3)
        self.assertEqual(post("clean/ID", resolution).status_code,200)
        current = self.client.get(f"/api/export/{sid}",headers=HEADERS)
        self.assertEqual(preview.content,current.content)
        self.assertIn("001,35",current.text)
        self.assertNotIn("001,30",current.text)
        self.assertEqual(post("export-ticket/ID",{"expected_revision":rev}).status_code,409)

    def test_security_headers_csp_and_token_enforcement(self) -> None:
        r = self.client.get("/")
        self.assertEqual(r.status_code, 200)
        self.assertIn(f'<meta name="dataclean-token" content="{APP_TOKEN}" />', r.text)
        csp = r.headers.get("content-security-policy", "")
        self.assertIn("script-src 'self'", csp)
        self.assertIn("style-src 'self'", csp)
        self.assertNotIn("'unsafe-inline'", csp)
        self.assertEqual(r.headers.get("x-content-type-options"), "nosniff")
        self.assertEqual(r.headers.get("x-frame-options"), "DENY")
        self.assertIsNone(r.headers.get("access-control-allow-origin"))

        # Static assets work and index.html / app.js have no inline styles or scripts
        self.assertEqual(self.client.get("/static/app.css").status_code, 200)
        self.assertEqual(self.client.get("/static/app.js").status_code, 200)

        r_unauth = self.client.get("/api/sample")
        self.assertEqual(r_unauth.status_code, 403)

        # System path blocked on /api/load-path
        r_sys = self.client.post(
            "/api/load-path",
            headers=HEADERS,
            json={"path": r"C:\Windows\System32\drivers\etc\hosts"},
        )
        self.assertIn(r_sys.status_code, (400, 403))

        html_src = (ROOT_DIR / "index.html").read_text(encoding="utf-8")
        self.assertNotIn('style="', html_src)
        self.assertNotIn("<script>", html_src)
        self.assertNotIn("<style>", html_src)
        js_src = (ROOT_DIR / "static" / "app.js").read_text(encoding="utf-8")
        self.assertNotIn('style="', js_src)

    def test_duckdb_allowed_directories_lock_and_undo_export(self) -> None:
        csv_path = self.tmp / "orders.csv"
        csv_path.write_text("id,amount,note\n001,100,ok\n002,-5,=cmd\n002,-5,=cmd\n", encoding="utf-8")

        sess = store.create_from_file(csv_path, display_name="orders.csv")
        try:
            with self.assertRaises(Exception):
                sess.con.execute("SELECT * FROM read_csv_auto('C:/Windows/System32/drivers/etc/hosts')")

            meta = sess.apply_action({"action": "deduplicate"})
            self.assertEqual(meta["affected"], 1)
            self.assertEqual(sess.row_count(), 2)
            self.assertTrue(sess.undo())
            self.assertEqual(sess.row_count(), 3)
            self.assertTrue(sess.redo())
            self.assertEqual(sess.row_count(), 2)

            out_path, _, _ = sess.export_to_file("csv", neutralize_formulas=True)
            exported = out_path.read_text(encoding="utf-8")
            self.assertIn("001,100,ok", exported)
            self.assertIn("002,-5,'=cmd", exported)
            self.assertNotIn("'-5", exported)
        finally:
            store.delete(sess.dataset_id)

    def test_raw_text_leading_zeros_rejects_and_preview_detect_types(self) -> None:
        csv_path = self.tmp / "raw.csv"
        csv_path.write_text(
            "id,price,note\n"
            "001,12.50,ok\n"
            "002,bad,row,extra\n"
            "003,25.00,ok\n",
            encoding="utf-8",
        )
        with csv_path.open("rb") as f:
            res = self.client.post("/api/upload", headers=HEADERS, files={"file": ("raw.csv", f, "text/csv")})
        self.assertEqual(res.status_code, 200)
        payload = res.json()
        sid = payload["dataset_id"]
        try:
            prof = payload["profile"]
            self.assertTrue(prof["import_info"]["raw_text_mode"])
            self.assertEqual(prof["import_info"]["rejects_count"], 1)
            self.assertIn("id", prof["import_info"]["leading_zero_columns"])

            rows = payload["preview"]["rows"]
            self.assertEqual([r["id"] for r in rows], ["001", "003"])

            prev_res = self.client.post(f"/api/preview/{sid}", headers=HEADERS, json={"action": "detect-types"})
            self.assertEqual(prev_res.status_code, 200)
            prev = prev_res.json()
            self.assertTrue(any("leading zeros" in w for w in prev["type_warnings"]))
            self.assertEqual(self.client.get(f"/api/profile/{sid}", headers=HEADERS).json()["profile"]["columns"][1]["dtype"], "VARCHAR")

            clean_res = self.client.post(f"/api/clean/{sid}", headers=HEADERS, json={"action": "detect-types"})
            self.assertEqual(clean_res.status_code, 200)
            cols = {c["name"]: c["dtype"] for c in clean_res.json()["profile"]["columns"]}
            self.assertEqual(cols["id"], "VARCHAR")
            self.assertEqual(cols["price"], "DOUBLE")

            rest_res = self.client.post(f"/api/restore/{sid}", headers=HEADERS)
            self.assertEqual(rest_res.status_code, 200)
            cols_rest = {c["name"]: c["dtype"] for c in rest_res.json()["profile"]["columns"]}
            self.assertEqual(cols_rest["price"], "VARCHAR")
        finally:
            self.client.delete(f"/api/session/{sid}", headers=HEADERS)

    def test_row_order_stability_encoding_and_ticket_download(self) -> None:
        csv_path = self.tmp / "cp1252.csv"
        csv_path.write_bytes("id,city,amount\n001,Café,10\n002,München,20\n003,Naïve,30\n".encode("cp1252"))
        with csv_path.open("rb") as f:
            res = self.client.post("/api/upload", headers=HEADERS, files={"file": ("cp1252.csv", f, "text/csv")})
        self.assertEqual(res.status_code, 200)
        sid = res.json()["dataset_id"]
        try:
            self.assertEqual(res.json()["profile"]["import_info"]["encoding_detected"], "cp1252")
            cities = [r["city"] for r in res.json()["preview"]["rows"]]
            self.assertEqual(cities, ["Café", "München", "Naïve"])

            t_res = self.client.post(f"/api/export-ticket/{sid}", headers=HEADERS, json={"format": "csv"})
            self.assertEqual(t_res.status_code, 200)
            ticket = urllib.parse.quote(t_res.json()["ticket"], safe="")

            dl_res = self.client.get(f"/api/export/{sid}?format=csv&ticket={ticket}")
            self.assertEqual(dl_res.status_code, 200)
            self.assertNotIn(ROW_ID_COL, dl_res.text)
            self.assertIn("001,Café,10", dl_res.text)

            dl_reuse = self.client.get(f"/api/export/{sid}?format=csv&ticket={ticket}")
            self.assertEqual(dl_reuse.status_code, 403)
        finally:
            self.client.delete(f"/api/session/{sid}", headers=HEADERS)

    def test_inf_nan_european_commas_ohe_and_cache_bugs_fixed(self) -> None:
        csv_path = self.tmp / "edge.csv"
        csv_path.write_text(
            'id,val,price_txt,cat\n'
            '1,10,"$1,200.50",A\n'
            '2,Inf,"1,50",B\n'
            '3,,20,A\n'
            '4,1000,30,C\n',
            encoding="utf-8",
        )
        sess = store.create_from_file(csv_path, display_name="edge.csv")
        try:
            sess.apply_action({"action": "cast-type", "columns": ["val"], "target_type": "float"})
            m_res = sess.apply_action({"action": "impute-mean", "columns": ["val"]})
            self.assertGreater(m_res["affected"], 0)
            s_res = sess.apply_action({"action": "minmax", "columns": ["val"]})
            self.assertEqual(s_res["affected"], 1)

            sess.apply_action({"action": "fix-numeric-text", "columns": ["price_txt"]})
            page = sess.fetch_rows_page()
            prices = [r["price_txt"] for r in page["rows"]]
            self.assertEqual(prices, ["1200.50", "1,50", "20", "30"])

            p1 = sess.get_profile(iqr_factor=1.5, z_threshold=3.0)
            p2 = sess.get_profile(iqr_factor=0.5, z_threshold=1.0)
            self.assertNotEqual(p1["outliers"]["iqr_factor"], p2["outliers"]["iqr_factor"])
        finally:
            store.delete(sess.dataset_id)

    def test_rowwise_conflicts_validation_column_rules_compare_and_exports(self) -> None:
        csv_path = self.tmp / "studio.csv"
        csv_path.write_text(
            "OrderID,Status,DeliveryDate,Amount\n"
            "001,Delivered,,100\n"
            "001,Delivered,2026-01-02,150\n"
            "002,Pending,,$50\n"
            "003,Delivered,2026-01-03,9999\n",
            encoding="utf-8",
        )
        other_path = self.tmp / "other.csv"
        other_path.write_text(
            "OrderID,Status,DeliveryDate,Amount\n"
            "001,Delivered,2026-01-02,150\n"
            "002,Pending,,75\n",
            encoding="utf-8",
        )
        with csv_path.open("rb") as f:
            res = self.client.post("/api/upload", headers=HEADERS, files={"file": ("studio.csv", f, "text/csv")})
        sid = res.json()["dataset_id"]
        try:
            conf = self.client.post(f"/api/conflicts/{sid}", headers=HEADERS, json={"key_columns": ["OrderID"]}).json()
            self.assertEqual(conf["total_conflict_groups"], 1)
            keep_id = conf["groups"][0]["records"][1]["__row_num__"]
            gk = conf["groups"][0]["group_key"]
            self.client.post(
                f"/api/clean/{sid}",
                headers=HEADERS,
                json={"action": "resolve-conflicts", "conflict_reason": "verified", "key_columns": ["OrderID"], "choices": {gk: keep_id}},
            )

            v_res = self.client.post(
                f"/api/clean/{sid}",
                headers=HEADERS,
                json={
                    "action": "validate-rules",
                    "rules": [{"kind": "requires", "when_col": "Status", "when_op": "equals", "when_val": "Delivered", "then_col": "DeliveryDate", "mode": "flag"}],
                },
            ).json()
            self.assertEqual(v_res["profile"]["validation_findings"][0]["violations"], 0)

            self.client.post(
                f"/api/clean/{sid}",
                headers=HEADERS,
                json={"action": "column-rules", "column_rules": {"Amount": {"strip_currency": True}}},
            )
            self.client.post(
                f"/api/clean/{sid}",
                headers=HEADERS,
                json={"action": "remove", "method": "range", "columns": ["Amount"], "range_min": 0, "range_max": 500},
            )
            rows_after = self.client.get(f"/api/rows/{sid}", headers=HEADERS).json()["total_rows"]
            self.assertEqual(rows_after, 2)

            with other_path.open("rb") as f2:
                cmp_res = self.client.post(
                    f"/api/compare/{sid}",
                    headers=HEADERS,
                    files={"file": ("other.csv", f2, "text/csv")},
                    data={"key_columns": "OrderID"},
                )
            self.assertEqual(cmp_res.status_code, 200)
            self.assertEqual(cmp_res.json()["changed_rows"], 1)

            wf = self.client.get(f"/api/workflow/{sid}", headers=HEADERS).json()
            self.assertEqual(wf["format"], "dataclean-workflow-v1")
            self.assertGreaterEqual(len(wf["steps"]), 3)

            recipe = self.client.get(f"/api/recipe/{sid}", headers=HEADERS).text
            self.assertIn("pd.read_csv", recipe)

            audit = self.client.get(f"/api/audit/{sid}", headers=HEADERS).json()
            self.assertTrue(audit["redacted"])
            self.assertNotIn("sample_rows", audit)
        finally:
            self.client.delete(f"/api/session/{sid}", headers=HEADERS)

    def test_100k_row_noop_drop_and_profile_performance(self) -> None:
        csv_path = self.tmp / "bench_100k.csv"
        lines = ["id,a,b,c,cat\n"] + [f"{i:06d},{i % 500},{(i * 3) % 100},{i * 0.5},G{i % 8}\n" for i in range(100_000)]
        csv_path.write_text("".join(lines), encoding="utf-8")

        t0 = time.perf_counter()
        sess = store.create_from_file(csv_path, display_name="bench_100k.csv")
        load_ms = (time.perf_counter() - t0) * 1000
        try:
            t1 = time.perf_counter()
            meta = sess.apply_action({"action": "drop-null-rows"})
            noop_ms = (time.perf_counter() - t1) * 1000
            self.assertEqual(meta["affected"], 0)
            self.assertEqual(len(sess.undo_stack), 0)
            self.assertLess(noop_ms, 2000.0)
            self.assertLess(load_ms, 5000.0)
        finally:
            store.delete(sess.dataset_id)

    def test_security_edge_cases_and_batch_undo_atomicity(self) -> None:
        # 1. Empty ticket= query param must NOT bypass token/ticket checks
        r_empty_ticket = self.client.get("/api/export/ds_demo_orders?format=csv&ticket=")
        self.assertEqual(r_empty_ticket.status_code, 403)
        r_empty_with_hdr = self.client.get("/api/export/ds_demo_orders?format=csv&ticket=", headers=HEADERS)
        self.assertEqual(r_empty_with_hdr.status_code, 403)

        # 2. System directory block happens before file existence check (403 even for nonexistent file under C:\Windows)
        r_win = self.client.post("/api/load-path", headers=HEADERS, json={"path": r"C:\Windows\nonexistent_12345.csv"})
        self.assertEqual(r_win.status_code, 403)

        # 3. RE2-incompatible regex returns 400 (not 500)
        csv_path = self.tmp / "batch.csv"
        csv_path.write_text(
            "id,name,amt,num_col,date_col\n"
            "001,  Alice  ,10,1,2026-01-01\n"
            "001,  Alice  ,10,1,2026-01-01\n"
            "002,Bob,N/A,2,2026-01-02\n"
            "003,-inf,,3,2026-01-03\n",
            encoding="utf-8",
        )
        with csv_path.open("rb") as f:
            res = self.client.post("/api/upload", headers=HEADERS, files={"file": ("batch.csv", f, "text/csv")})
        self.assertEqual(res.status_code, 200)
        sid = res.json()["dataset_id"]
        try:
            r_re2 = self.client.post(
                f"/api/preview/{sid}",
                headers=HEADERS,
                json={"action": "regex", "columns": ["name"], "regex_pattern": "(?=Alice)"},
            )
            self.assertEqual(r_re2.status_code, 400)

            # 4. Type-only cast preview sets has_changes=True and types_changed > 0
            r_dt = self.client.post(f"/api/preview/{sid}", headers=HEADERS, json={"action": "detect-types"})
            self.assertEqual(r_dt.status_code, 200)
            self.assertTrue(r_dt.json()["has_changes"])
            self.assertGreater(r_dt.json()["impacts"]["types_changed"], 0)

            # 5. Batch apply-suggestions stays atomic even when undo_stack is already full (12 snapshots)
            sess = store.get(sid)
            for _ in range(12):
                sess.push_snapshot()
            self.assertEqual(len(sess.undo_stack), 12)
            rows_before_batch = sess.row_count()

            r_batch = self.client.post(f"/api/apply-suggestions/{sid}", headers=HEADERS)
            self.assertEqual(r_batch.status_code, 200)
            self.assertEqual(len(sess.undo_stack), 12)

            # Single undo restores the pre-batch row count atomically
            r_undo = self.client.post(f"/api/undo/{sid}", headers=HEADERS)
            self.assertEqual(r_undo.status_code, 200)
            self.assertEqual(r_undo.json()["profile"]["shape"]["rows"], rows_before_batch)

            # 6. Multi-step workflow including detect-types stays single-undo atomic at max_snapshots=12
            wf_payload = {
                "format": "dataclean-workflow-v1",
                "expected_columns": ["id", "name", "amt", "num_col", "date_col"],
                "steps": [
                    {"action": "deduplicate"},
                    {"action": "detect-types"},
                    {"action": "trim", "columns": ["name"]},
                ],
            }
            r_wf = self.client.post(f"/api/workflow/{sid}/apply", headers=HEADERS, json=wf_payload)
            self.assertEqual(r_wf.status_code, 200)
            self.assertEqual(len(sess.undo_stack), 12)
            dtypes_after_wf = {c["name"]: c["dtype"] for c in r_wf.json()["profile"]["columns"]}
            self.assertEqual(dtypes_after_wf["num_col"], "BIGINT")
            self.assertEqual(r_wf.json()["profile"]["shape"]["rows"], rows_before_batch - 1)

            r_wf_undo = self.client.post(f"/api/undo/{sid}", headers=HEADERS)
            self.assertEqual(r_wf_undo.status_code, 200)
            dtypes_after_undo = {c["name"]: c["dtype"] for c in r_wf_undo.json()["profile"]["columns"]}
            self.assertEqual(dtypes_after_undo["num_col"], "VARCHAR")
            self.assertEqual(r_wf_undo.json()["profile"]["shape"]["rows"], rows_before_batch)
        finally:
            self.client.delete(f"/api/session/{sid}", headers=HEADERS)


if __name__ == "__main__":
    unittest.main(verbosity=2)
