"""FastAPI server for Prep2Predict — local-only loopback edition.

Note: Uses a per-launch random X-DataClean-Token for local cross-tab CSRF protection.
Before any online or multi-user deployment, add real user authentication and per-user session isolation.
"""

from __future__ import annotations

import os
import secrets
import threading
import time
import uuid
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

from fastapi import FastAPI, File, Form, HTTPException, Query, Request, UploadFile
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse, PlainTextResponse
from fastapi.staticfiles import StaticFiles
from starlette.background import BackgroundTask
from starlette.middleware.trustedhost import TrustedHostMiddleware
from pydantic import BaseModel, Field

from backend.pipelines.cleaning import SUPPORTED_ENCODINGS, build_sample_dataset
from backend.pipelines.large_engine import DuckDBSessionStore, UPLOAD_TMP


BASE_DIR = Path(__file__).resolve().parent.parent
INDEX_HTML = BASE_DIR / "index.html"
STATIC_DIR = BASE_DIR / "static"

ALLOWED_EXTS = {"csv", "json", "jsonl", "ndjson", "xlsx", "parquet"}
MAX_UPLOAD_BYTES = int(os.environ.get("DATACLEAN_MAX_UPLOAD_BYTES", str(2 * 1024 * 1024 * 1024)))

# Local CSRF token (protects 127.0.0.1 API against cross-origin browser requests; NOT multi-user auth)
APP_TOKEN = secrets.token_urlsafe(32)
TOKEN_META_PLACEHOLDER = '<meta name="dataclean-token" content="" />'

_ALLOWED_PICKED_PATHS: set[str] = set()
_EXPORT_TICKETS: dict[str, dict[str, Any]] = {}
_TICKETS_LOCK = threading.Lock()

store = DuckDBSessionStore(max_sessions=4, idle_ttl_seconds=3600)
# Keep expensive concurrent operations bounded on a single-user laptop.
_HEAVY_JOBS = threading.BoundedSemaphore(2)
_MAX_JSON = 5 * 1024 * 1024
_MAX_TICKETS = 32


def _sweep(stop):
    while not stop.wait(60):
        store.expire_idle()
        with _TICKETS_LOCK:
            for ticket, info in list(_EXPORT_TICKETS.items()):
                if time.time() - info["created_at"] > 60:
                    del _EXPORT_TICKETS[ticket]


@asynccontextmanager
async def lifespan(_app: FastAPI):
    stop = threading.Event()
    worker = threading.Thread(target=_sweep, args=(stop,), daemon=True)
    worker.start()
    try:
        yield
    finally:
        stop.set()
        worker.join()
        store.close_all()
        with _TICKETS_LOCK:
            _EXPORT_TICKETS.clear()
        _ALLOWED_PICKED_PATHS.clear()


app = FastAPI(
    title="Prep2Predict API",
    version="4.1.0",
    description="Local, disk-backed DuckDB cleaning with reviewed conflicts and reversible edits.",
    lifespan=lifespan,
)

app.add_middleware(TrustedHostMiddleware, allowed_hosts=["localhost", "127.0.0.1", "testserver"])

if STATIC_DIR.exists():
    app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")


# ---------------------------------------------------------------------------
# Security Middleware: Local Token Verification + Strict CSP Headers
# ---------------------------------------------------------------------------

@app.middleware("http")
async def security_middleware(request: Request, call_next):
    path = request.url.path
    if request.method == "POST" and path.startswith("/api/"):
        # Bound requests before the framework spools multipart uploads to disk.
        upload = path == "/api/upload" or path.startswith("/api/compare/")
        limit = MAX_UPLOAD_BYTES + 1024 * 1024 if upload else _MAX_JSON
        length = request.headers.get("content-length")
        if length is None and (upload or request.headers.get("transfer-encoding")):
            return JSONResponse(status_code=411, content={"detail": "Send a request with a known length."})
        if length is not None and (len(length) > 20 or not length.isdecimal() or int(length) > limit):
            return JSONResponse(status_code=413, content={"detail": "Request exceeds configured limit."})
    # Require X-DataClean-Token on API endpoints (except /api/health and non-empty ticket-validated /api/export/*)
    if path.startswith("/api/") and path != "/api/health":
        ticket_val = request.query_params.get("ticket")
        is_export_get = path.startswith("/api/export/") and request.method == "GET" and bool(ticket_val and ticket_val.strip())
        if not is_export_get:
            tok = request.headers.get("X-DataClean-Token", "")
            if not tok.isascii() or not secrets.compare_digest(tok, APP_TOKEN):
                return JSONResponse(status_code=403, content={"detail": "Missing or invalid X-DataClean-Token."})

    heavy = path.startswith("/api/") and path != "/api/health" and not path.startswith("/api/export-ticket/")
    if heavy and not _HEAVY_JOBS.acquire(blocking=False):
        return JSONResponse(status_code=429, headers={"Retry-After": "1"},
                            content={"detail": "Two operations are running. Wait a moment and try again."})
    try:
        response = await call_next(request)
    finally:
        if heavy:
            _HEAVY_JOBS.release()
    response.headers["Content-Security-Policy"] = (
        "default-src 'self'; "
        "script-src 'self'; "
        "style-src 'self'; "
        "img-src 'self' data:; "
        "connect-src 'self'; "
        "frame-ancestors 'none'; "
        "object-src 'none'; "
        "base-uri 'none'; "
        "form-action 'none'"
    )
    response.headers["X-Content-Type-Options"] = "nosniff"
    response.headers["X-Frame-Options"] = "DENY"
    response.headers["Referrer-Policy"] = "no-referrer"
    response.headers["Permissions-Policy"] = "camera=(), microphone=(), geolocation=()"
    response.headers["Cache-Control"] = "no-store"
    return response


# ---------------------------------------------------------------------------
# Request Models
# ---------------------------------------------------------------------------

class CleanRequest(BaseModel):
    expected_revision: int | None = None
    action: str = Field(..., description="Cleaning or transformation action name")
    columns: list[str] | None = Field(default=None)
    constant_value: Any = Field(default=None)
    method: str = Field(default="iqr")
    iqr_factor: float = Field(default=1.5, ge=0.5, le=10.0)
    z_threshold: float = Field(default=3.0, ge=0.5, le=10.0)
    range_min: float | None = Field(default=None)
    range_max: float | None = Field(default=None)
    null_threshold: float = Field(default=40.0, ge=5.0, le=100.0)
    include_nulls: bool = Field(default=True)
    case_mode: str = Field(default="lower")
    regex_pattern: str | None = Field(default=None)
    regex_replace: str = Field(default="")
    target_type: str = Field(default="string")
    key_columns: list[str] | None = Field(default=None)
    choices: dict[str, Any] | None = Field(default=None)
    conflict_reason: str | None = Field(default=None)
    group_fingerprints: dict[str, str] | None = Field(default=None)
    column_rules: dict[str, dict[str, Any]] | None = Field(default=None)
    rules: list[dict[str, Any]] | None = Field(default=None)
    toggle: bool = Field(default=False)


class LoadPathRequest(BaseModel):
    path: str = Field(..., description="Absolute local path to a .csv, .parquet, .json, or .xlsx file")
    encoding: str = Field(default="auto")
    raw_text: bool = Field(default=True)


class RedecodeRequest(BaseModel):
    expected_revision: int | None = None
    encoding: str = Field(default="auto")
    raw_text: bool | None = Field(default=None)


class ConflictsRequest(BaseModel):
    key_columns: list[str]


class ExportTicketRequest(BaseModel):
    expected_revision: int | None = None
    format: str = Field(default="csv", pattern="^(csv|json|xlsx|parquet)$")
    neutralize_formulas: bool = Field(default=False)
    preview_params: dict[str, Any] | None = Field(default=None)


class WorkflowPayload(BaseModel):
    expected_revision: int | None = None
    format: str = Field(default="dataclean-workflow-v1")
    expected_columns: list[str] = Field(default_factory=list)
    steps: list[dict[str, Any]] = Field(default_factory=list)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _get_session_or_404(dataset_id: str):
    session = store.get(dataset_id)
    if session is None:
        raise HTTPException(status_code=404, detail=f"Session '{dataset_id}' not found. Upload or load a file first.")
    return session


def _acquire_session_lock_or_409(session):
    if not session._lock.acquire(timeout=0.35):
        raise HTTPException(status_code=409, detail="Another operation is currently running on this dataset. Please wait.")


def _check_revision(session, expected):
    if expected is not None and session.revision != expected:
        raise HTTPException(status_code=409, detail="The dataset changed. Refresh it and preview again.")


def _validate_local_file_path(raw_path: str) -> Path:
    cleaned = raw_path.strip().strip('"').strip("'")
    if not cleaned:
        raise HTTPException(status_code=400, detail="File path is empty.")
    fp = Path(cleaned)
    if not fp.is_absolute() or fp.drive.startswith(chr(92) * 2):
        raise HTTPException(status_code=403, detail="Choose a local absolute file path.")
    if any(p.is_symlink() or getattr(p, "is_junction", lambda: False)() for p in (fp, *fp.parents)):
        raise HTTPException(status_code=403, detail="Symlink file paths are not allowed.")
    resolved = fp.resolve()

    # Enforce directory allowlist / system-directory block BEFORE existence or extension checks
    env_dirs = [p.strip() for p in os.environ.get("DATACLEAN_ALLOWED_DIRS", "").split(os.pathsep) if p.strip()]
    win_root = os.environ.get("SystemRoot", r"C:\Windows")
    if resolved.is_relative_to(Path(win_root).resolve()):
        raise HTTPException(status_code=403, detail="Access to system directories is blocked.")
    if env_dirs:
        in_allowed = any(
            resolved.is_relative_to(Path(d).resolve()) for d in env_dirs
        ) or str(resolved) in _ALLOWED_PICKED_PATHS
        if not in_allowed:
            raise HTTPException(status_code=403, detail="Path is outside configured DATACLEAN_ALLOWED_DIRS.")
    elif str(resolved) not in _ALLOWED_PICKED_PATHS and not resolved.is_relative_to(Path.home().resolve()):
        raise HTTPException(status_code=403, detail="Use Browse to approve a file outside your home directory.")

    if not resolved.exists() or not resolved.is_file():
        raise HTTPException(status_code=400, detail=f"File not found: {cleaned}")

    ext = resolved.suffix.lower().lstrip(".")
    if ext not in ALLOWED_EXTS:
        raise HTTPException(status_code=400, detail=f"Unsupported format '.{ext}'.")

    return resolved


# ---------------------------------------------------------------------------
# Routes
# ---------------------------------------------------------------------------

@app.get("/api/health")
def health() -> dict[str, Any]:
    return {
        "status": "ok",
        "service": "Prep2Predict API",
        "engine": "duckdb-disk",
        "version": app.version,
        "encodings": SUPPORTED_ENCODINGS,
    }


@app.get("/api/sample")
def get_sample(reset: bool = Query(default=False)) -> dict[str, Any]:
    if reset:
        session = store.create_from_dataframe(build_sample_dataset(), "order_dataset_v2.csv", dataset_id="ds_demo_orders")
    else:
        session = store.ensure_sample()
    return session.build_response_payload(message="Sample dataset ready")


@app.post("/api/pick-file")
def pick_local_file() -> dict[str, Any]:
    """Open a native OS file dialog locally so users can pick multi-GB files without manual path typing."""
    try:
        import tkinter as tk
        from tkinter import filedialog

        root = tk.Tk()
        root.withdraw()
        root.attributes("-topmost", True)
        selected = filedialog.askopenfilename(
            title="Select dataset for Prep2Predict",
            filetypes=[
                ("Datasets", "*.csv *.parquet *.json *.jsonl *.ndjson *.xlsx"),
                ("All files", "*.*"),
            ],
        )
        root.destroy()
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Native file picker unavailable: {exc}") from exc

    if not selected:
        return {"cancelled": True, "path": None}

    resolved = Path(selected).resolve()
    _ALLOWED_PICKED_PATHS.add(str(resolved))
    return {"cancelled": False, "path": str(resolved), "name": resolved.name}


@app.post("/api/upload")
def upload_dataset(
    file: UploadFile = File(...),
    encoding: str = Form(default="auto"),
    raw_text: bool = Form(default=True),
) -> dict[str, Any]:
    """Stream uploaded file to disk in 4 MB chunks with upload cap."""
    filename = file.filename or "dataset.csv"
    ext = filename.lower().rsplit(".", 1)[-1] if "." in filename else ""
    if ext not in ALLOWED_EXTS:
        raise HTTPException(
            status_code=400,
            detail=f"Unsupported format '.{ext}'. Supported: .csv, .parquet, .json, .jsonl, .ndjson, .xlsx",
        )
    if encoding not in SUPPORTED_ENCODINGS:
        raise HTTPException(status_code=400, detail=f"Unsupported encoding '{encoding}'.")

    tmp_path = UPLOAD_TMP / f"{uuid.uuid4().hex}_{Path(filename).name}"
    bytes_written = 0
    try:
        with tmp_path.open("wb") as out:
            while True:
                chunk = file.file.read(4 * 1024 * 1024)
                if not chunk:
                    break
                bytes_written += len(chunk)
                if bytes_written > MAX_UPLOAD_BYTES:
                    raise HTTPException(
                        status_code=413,
                        detail="Upload exceeds limit. Use 'Open local path' for larger files.",
                    )
                out.write(chunk)

        if bytes_written == 0:
            raise HTTPException(status_code=400, detail="Uploaded file is empty.")

        session = store.create_from_file(
            tmp_path,
            display_name=filename,
            encoding=encoding,
            raw_text=raw_text,
            copy_to_work_dir=(ext == "csv"),
            move_upload=True,
        )
        return session.build_response_payload(message=f"Loaded {filename} ({session.row_count():,} rows)")
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=400, detail=f"Failed to load '{filename}': {exc}") from exc
    finally:
        file.file.close()
        try:
            tmp_path.unlink(missing_ok=True)
        except Exception:
            pass


@app.post("/api/load-path")
def load_local_path(req: LoadPathRequest) -> dict[str, Any]:
    """Load a permitted local file without a multipart upload."""
    if req.encoding not in SUPPORTED_ENCODINGS:
        raise HTTPException(status_code=400, detail=f"Unsupported encoding '{req.encoding}'.")
    fp = _validate_local_file_path(req.path)

    try:
        session = store.create_from_file(
            fp,
            display_name=fp.name,
            encoding=req.encoding,
            raw_text=req.raw_text,
            copy_to_work_dir=False,
        )
        return session.build_response_payload(message=f"Loaded {fp.name} ({session.row_count():,} rows) from disk")
    except Exception as exc:
        raise HTTPException(status_code=400, detail=f"Failed to load '{fp.name}': {exc}") from exc


@app.post("/api/redecode/{dataset_id}")
def redecode_csv(dataset_id: str, req: RedecodeRequest) -> dict[str, Any]:
    if req.encoding not in SUPPORTED_ENCODINGS:
        raise HTTPException(status_code=400, detail=f"Unsupported encoding '{req.encoding}'.")
    session = _get_session_or_404(dataset_id)
    _acquire_session_lock_or_409(session)
    try:
        with session.atomic():
            _check_revision(session, req.expected_revision)
            session.redecode(encoding=req.encoding, raw_text=req.raw_text)
            return session.build_response_payload(
                message=f"Re-decoded as {session.encoding_detected} ({'raw text' if session.raw_text_mode else 'auto-typed'})"
            )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    finally:
        session._lock.release()


@app.delete("/api/session/{dataset_id}")
def delete_session(dataset_id: str) -> dict[str, Any]:
    if dataset_id == "ds_demo_orders":
        raise HTTPException(status_code=400, detail="Default demo session cannot be deleted; use Reset sample.")
    removed = store.delete(dataset_id)
    if not removed:
        raise HTTPException(status_code=404, detail="Session not found.")
    with _TICKETS_LOCK:
        for ticket in [t for t, info in _EXPORT_TICKETS.items() if info["dataset_id"] == dataset_id]:
            del _EXPORT_TICKETS[ticket]
    return {"deleted": True, "dataset_id": dataset_id}


@app.get("/api/resume/{dataset_id}")
@app.get("/api/profile/{dataset_id}")
def get_profile(dataset_id: str) -> dict[str, Any]:
    session = _get_session_or_404(dataset_id)
    _acquire_session_lock_or_409(session)
    try:
        return session.build_response_payload()
    finally:
        session._lock.release()


@app.get("/api/rows/{dataset_id}")
def get_rows_page(
    dataset_id: str,
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=100, ge=10, le=1000),
    search: str = Query(default=""),
    filter_mode: str = Query(default="all"),
    sort_col: str | None = Query(default=None),
    for_copy: bool = False,
    sort_dir: str = Query(default="asc", pattern="^(asc|desc)$"),
) -> dict[str, Any]:
    session = _get_session_or_404(dataset_id)
    _acquire_session_lock_or_409(session)
    try:
        return session.fetch_rows_page(
            page=page,
            page_size=page_size,
            search=search,
            filter_mode=filter_mode,
            sort_col=sort_col,
            for_copy=for_copy,
            sort_dir=sort_dir,
        )
    except Exception as exc:
        raise HTTPException(status_code=400, detail=f"Row query failed: {exc}") from exc
    finally:
        session._lock.release()


@app.get("/api/suggestions/{dataset_id}")
def get_suggestions(dataset_id: str) -> dict[str, Any]:
    session = _get_session_or_404(dataset_id)
    _acquire_session_lock_or_409(session)
    try:
        return session.get_profile()["suggestions"]
    finally:
        session._lock.release()


@app.post("/api/preview/{dataset_id}")
def preview_clean_action(dataset_id: str, req: CleanRequest) -> dict[str, Any]:
    """Dry-run any cleaning rule or batch without mutating the active table."""
    session = _get_session_or_404(dataset_id)
    _acquire_session_lock_or_409(session)
    try:
        _check_revision(session, req.expected_revision)
        return dict(session.preview_action(req.model_dump()), revision=session.revision)
    except HTTPException:
        raise
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Preview error: {exc}") from exc
    finally:
        session._lock.release()


@app.post("/api/clean/{dataset_id}")
def clean_dataset(dataset_id: str, req: CleanRequest) -> dict[str, Any]:
    session = _get_session_or_404(dataset_id)
    _acquire_session_lock_or_409(session)
    action = req.action.strip().lower()
    try:
        _check_revision(session, req.expected_revision)
        with session.atomic():
            meta = session.apply_action(req.model_dump())
            if meta.get("journaled") or (action not in ("toggle-highlight", "highlight", "outlier-highlight") and meta.get("affected", 0) > 0):
                session.resolved_issues += int(meta.get("resolved_delta", 0))
                session.history_log.append(meta["summary"])
            return session.build_response_payload(message=meta.get("summary"))
    except HTTPException:
        raise
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Cleaning error: {exc}") from exc
    finally:
        session._lock.release()


@app.post("/api/apply-suggestions/{dataset_id}")
def apply_all_safe_suggestions(dataset_id: str, expected_revision: int | None = None) -> dict[str, Any]:
    return clean_dataset(dataset_id, CleanRequest(action="apply-suggestions", expected_revision=expected_revision))


@app.post("/api/conflicts/{dataset_id}")
def inspect_key_conflicts(dataset_id: str, req: ConflictsRequest) -> dict[str, Any]:
    session = _get_session_or_404(dataset_id)
    _acquire_session_lock_or_409(session)
    try:
        return session.inspect_conflicts(req.key_columns)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    finally:
        session._lock.release()


@app.post("/api/compare/{dataset_id}")
def compare_dataset(
    dataset_id: str,
    file: UploadFile = File(...),
    key_columns: str = Form(default=""),
) -> dict[str, Any]:
    _get_session_or_404(dataset_id)
    filename = file.filename or "compare.csv"
    ext = filename.lower().rsplit(".", 1)[-1] if "." in filename else ""
    if ext not in ALLOWED_EXTS:
        raise HTTPException(status_code=400, detail=f"Unsupported format '.{ext}'.")

    tmp_path = UPLOAD_TMP / f"{uuid.uuid4().hex}_{Path(filename).name}"
    bytes_written = 0
    locked = False
    session = None
    try:
        with tmp_path.open("wb") as out:
            while True:
                chunk = file.file.read(4 * 1024 * 1024)
                if not chunk:
                    break
                bytes_written += len(chunk)
                if bytes_written > MAX_UPLOAD_BYTES:
                    raise HTTPException(status_code=413, detail="Comparison file exceeds upload limit.")
                out.write(chunk)
        session = _get_session_or_404(dataset_id)
        _acquire_session_lock_or_409(session)
        locked = True
        keys = [k.strip() for k in key_columns.split(",") if k.strip()] if key_columns else []
        return session.compare_with_file(tmp_path, key_columns=keys)
    except HTTPException:
        raise
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Compare failed: {exc}") from exc
    finally:
        if locked and session is not None:
            session._lock.release()
        file.file.close()
        tmp_path.unlink(missing_ok=True)


@app.post("/api/undo/{dataset_id}")
def undo_action(dataset_id: str, expected_revision: int | None = None) -> dict[str, Any]:
    session = _get_session_or_404(dataset_id)
    _acquire_session_lock_or_409(session)
    try:
        with session.atomic():
            _check_revision(session, expected_revision)
            ok = session.undo()
            return session.build_response_payload(message="Undid last transformation" if ok else "Nothing left to undo")
    finally:
        session._lock.release()


@app.post("/api/redo/{dataset_id}")
def redo_action(dataset_id: str, expected_revision: int | None = None) -> dict[str, Any]:
    session = _get_session_or_404(dataset_id)
    _acquire_session_lock_or_409(session)
    try:
        with session.atomic():
            _check_revision(session, expected_revision)
            ok = session.redo()
            return session.build_response_payload(message="Redid transformation" if ok else "Nothing left to redo")
    finally:
        session._lock.release()


@app.post("/api/restore/{dataset_id}")
def restore_original(dataset_id: str, expected_revision: int | None = None) -> dict[str, Any]:
    session = _get_session_or_404(dataset_id)
    _acquire_session_lock_or_409(session)
    try:
        with session.atomic():
            _check_revision(session, expected_revision)
            ok = session.restore_original()
            return session.build_response_payload(
                message="Restored original dataset" if ok else "Dataset is already at original state"
            )
    finally:
        session._lock.release()


# ---------------------------------------------------------------------------
# Reproducibility Exports (Workflow JSON, Python Recipe, Redacted Audit)
# ---------------------------------------------------------------------------

@app.get("/api/workflow/{dataset_id}")
def export_workflow(dataset_id: str) -> dict[str, Any]:
    session = _get_session_or_404(dataset_id)
    _acquire_session_lock_or_409(session)
    try:
        return session.build_workflow_json()
    finally:
        session._lock.release()


@app.post("/api/workflow/{dataset_id}/apply")
def apply_workflow(dataset_id: str, wf: WorkflowPayload) -> dict[str, Any]:
    session = _get_session_or_404(dataset_id)
    _acquire_session_lock_or_409(session)
    try:
        _check_revision(session, wf.expected_revision)
        if wf.format != "dataclean-workflow-v1" or len(wf.steps) > 100:
            raise ValueError("Invalid workflow format or more than 100 steps.")
        if wf.expected_columns != [c for c, _ in session._fetch_schema()]:
            raise ValueError("Workflow schema mismatch. Use the same original columns in the same order.")
        if not wf.steps:
            return session.build_response_payload(message="Workflow has no steps.")
        with session.atomic():
            applied = 0
            for raw in wf.steps:
                step = CleanRequest.model_validate(raw).model_dump(exclude_unset=True)
                name = step["action"].strip().lower()
                if name == "resolve-conflicts":
                    if not raw.get("group_fingerprints"):
                        raise ValueError("Review conflict choices again before replay.")
                    step["group_fingerprints"] = raw["group_fingerprints"]
                if name == "apply-suggestions" and "trim_columns" in raw:
                    step["trim_columns"] = raw["trim_columns"]
                if name in {"toggle-highlight","highlight","outlier-highlight"}:
                    raise ValueError("Display settings cannot change in a workflow.")
                meta = session.apply_action(step, push_snap=applied == 0)
                if meta.get("journaled") or (meta.get("mutates_table", True) and meta.get("affected", 0)):
                    applied += 1
                    session.resolved_issues += int(meta.get("resolved_delta", 0))
            summary = f"Replayed workflow ({applied} effective steps)" if applied else "Workflow made no changes."
            if applied:
                session.history_log.append(summary)
            return session.build_response_payload(message=summary)
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=400, detail=f"Workflow rejected. No changes saved. {exc}") from exc
    finally:
        session._lock.release()


@app.get("/api/recipe/{dataset_id}")
def export_python_recipe(dataset_id: str):
    session = _get_session_or_404(dataset_id)
    _acquire_session_lock_or_409(session)
    try:
        code = session.build_python_recipe()
        return PlainTextResponse(content=code, media_type="text/x-python; charset=utf-8")
    finally:
        session._lock.release()


@app.get("/api/audit/{dataset_id}")
def export_audit_report(dataset_id: str, include_samples: bool = Query(default=False)) -> dict[str, Any]:
    session = _get_session_or_404(dataset_id)
    _acquire_session_lock_or_409(session)
    try:
        return session.build_audit_report(include_samples=include_samples)
    finally:
        session._lock.release()


# ---------------------------------------------------------------------------
# Ticket-Authenticated Streaming Exports (works with <a download>!)
# ---------------------------------------------------------------------------

@app.post("/api/export-ticket/{dataset_id}")
def create_export_ticket(dataset_id: str, req: ExportTicketRequest) -> dict[str, Any]:
    session = _get_session_or_404(dataset_id)
    _acquire_session_lock_or_409(session)
    try:
        _check_revision(session, req.expected_revision)
        if req.preview_params is not None:
            _check_revision(session, req.preview_params.get("expected_revision"))
            try:
                preview = CleanRequest.model_validate(req.preview_params).model_dump()
            except ValueError as exc:
                raise HTTPException(status_code=400, detail="Invalid preview settings.") from exc
        else:
            preview = None
        revision = session.revision
    finally:
        session._lock.release()
    ticket = secrets.token_urlsafe(24)
    now = time.time()
    with _TICKETS_LOCK:
        stale = [k for k, v in _EXPORT_TICKETS.items() if now - v["created_at"] > 60.0]
        for k in stale:
            _EXPORT_TICKETS.pop(k, None)
        if len(_EXPORT_TICKETS) >= _MAX_TICKETS:
            raise HTTPException(status_code=429, detail="Too many pending downloads. Retry in one minute.")
        _EXPORT_TICKETS[ticket] = {
            "dataset_id": dataset_id,
            "format": req.format.lower(),
            "neutralize_formulas": bool(req.neutralize_formulas),
            "preview_params": preview,
            "revision": revision,
            "created_at": now,
        }
    return {"ticket": ticket, "expires_in": 60}


@app.get("/api/export/{dataset_id}")
def export_dataset(
    dataset_id: str,
    format: str = Query(default="csv", pattern="^(csv|json|xlsx|parquet)$"),
    ticket: str | None = Query(default=None),
    neutralize_formulas: bool = Query(default=False),
):
    preview_params = None
    if ticket is not None:
        if not ticket.strip():
            raise HTTPException(status_code=403, detail="Invalid or expired export ticket.")
        with _TICKETS_LOCK:
            info = _EXPORT_TICKETS.pop(ticket, None)
        if not info or (time.time() - info["created_at"]) > 60.0 or info["dataset_id"] != dataset_id:
            raise HTTPException(status_code=403, detail="Invalid or expired export ticket.")
        format = info["format"]
        neutralize_formulas = info["neutralize_formulas"]
        preview_params = info.get("preview_params")

    session = _get_session_or_404(dataset_id)
    _acquire_session_lock_or_409(session)
    try:
        if ticket:
            _check_revision(session, info["revision"])
        out_path, download_name, media_type = session.export_to_file(
            format.lower(),
            neutralize_formulas=neutralize_formulas,
            preview_params=preview_params,
        )
        return FileResponse(path=out_path, filename=download_name, media_type=media_type,
                            background=BackgroundTask(out_path.unlink, missing_ok=True))
    except HTTPException:
        raise
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Export failed: {exc}") from exc
    finally:
        session._lock.release()


@app.get("/", include_in_schema=False)
def serve_index():
    if not INDEX_HTML.exists():
        raise HTTPException(status_code=404, detail="index.html not found in project root.")
    html = INDEX_HTML.read_text(encoding="utf-8")
    if TOKEN_META_PLACEHOLDER in html:
        html = html.replace(TOKEN_META_PLACEHOLDER, f'<meta name="dataclean-token" content="{APP_TOKEN}" />', 1)
    return HTMLResponse(content=html)
