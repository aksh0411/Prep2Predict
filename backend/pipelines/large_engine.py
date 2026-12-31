"""Out-of-core DuckDB + Parquet snapshot engine for DataClean Studio."""

from __future__ import annotations

import copy
from contextlib import nullcontext
from backend.pipelines import conflicts
from backend.pipelines.transactions import AtomicSession
import json
import math
import os
import re
import shutil
import tempfile
import threading
import time
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import duckdb
import pandas as pd

from backend.pipelines.cleaning import (
    BOOL_TEXT_VALUES,
    DATE_RE,
    LEADING_ZERO_INT_RE,
    POSITIVE_COL_KEYWORDS,
    ROWWISE_PLACEHOLDERS,
    SENTINEL_STRINGS,
    _format_bytes,
    build_sample_dataset,
    detect_csv_encoding,
    generate_pandas_recipe,
    is_finite_number_text,
    neutralize_formula_text,
    to_py_scalar,
    transcode_csv_to_utf8,
    validate_csv_header,
)


# ---------------------------------------------------------------------------
# Constants & SQL helpers
# ---------------------------------------------------------------------------

TEMP_ROOT = Path(tempfile.gettempdir()) / "dataclean_studio_sessions"
TEMP_ROOT.mkdir(parents=True, exist_ok=True)
UPLOAD_TMP = Path(tempfile.gettempdir()) / "dataclean_studio_uploads"
UPLOAD_TMP.mkdir(parents=True, exist_ok=True)

ROW_ID_COL = "__rowwise_id__"
_SENTINEL_SQL_LIST = ", ".join("'" + s.replace("'", "''") + "'" for s in sorted(SENTINEL_STRINGS))
_PLACEHOLDER_SQL_LIST = ", ".join("'" + s.replace("'", "''") + "'" for s in sorted(ROWWISE_PLACEHOLDERS))


def q(ident: str) -> str:
    """Safely quote a SQL identifier."""
    return '"' + str(ident).replace('"', '""') + '"'


def lit(val: str) -> str:
    """Safely quote a SQL string literal."""
    return "'" + str(val).replace("'", "''") + "'"


def _is_numeric_dtype_str(dtype: str) -> bool:
    d = dtype.upper()
    return any(
        tok in d
        for tok in ("INT", "BIGINT", "SMALLINT", "TINYINT", "HUGEINT", "DOUBLE", "FLOAT", "DECIMAL", "NUMERIC", "REAL")
    ) and "BOOL" not in d


def _is_date_dtype_str(dtype: str) -> bool:
    d = dtype.upper()
    return any(tok in d for tok in ("DATE", "TIME", "TIMESTAMP"))


def _is_bool_dtype_str(dtype: str) -> bool:
    return "BOOL" in dtype.upper()


def _is_text_dtype_str(dtype: str) -> bool:
    d = dtype.upper()
    return any(tok in d for tok in ("CHAR", "VARCHAR", "TEXT", "STRING", "ENUM"))


def _safe_float(v: Any) -> float | None:
    if v is None:
        return None
    try:
        f = float(v)
        if math.isnan(f) or math.isinf(f):
            return None
        return f
    except (TypeError, ValueError):
        return None


def _truncate_preview_val(val: Any, max_len: int = 240) -> Any:
    v = to_py_scalar(val)
    if isinstance(v, str) and len(v) > max_len:
        return v[:max_len] + "…"
    return v


def _blank_cond(col: str, dtype: str) -> str:
    qc = q(col)
    if _is_text_dtype_str(dtype):
        # A constant RE2 pattern avoids character-set trimming every nonblank string.
        return rf"({qc} IS NULL OR regexp_full_match({qc}, '[\s\v]*'))"
    return f"({qc} IS NULL)"


def _nonblank_cond(col: str, dtype: str) -> str:
    return f"NOT {_blank_cond(col, dtype)}"


def _num_expr(col: str, dtype: str) -> str:
    """Expression evaluating finite/castable numeric values for native or numeric-hinted VARCHAR columns."""
    qc = q(col)
    if _is_numeric_dtype_str(dtype):
        return f"CAST({qc} AS DOUBLE)"
    return f"TRY_CAST({qc} AS DOUBLE)"


def _trim_sql(qc):
    condition = lit(r"^ | $|  |[\t\r\n\f]")
    return (f"CASE WHEN regexp_matches({qc}, {condition}) "
            f"THEN trim(regexp_replace({qc}, '\\s+', ' ', 'g')) ELSE {qc} END")


def _formula_condition(qc):
    numeric = f"TRY_CAST(TRIM({qc}) AS DOUBLE)"
    pattern = lit(r"^\s*[=+@\t\r-]")
    # Avoid parsing every long ordinary text cell as a floating-point number.
    return f"(CASE WHEN regexp_matches({qc}, {pattern}) THEN ({numeric} IS NULL OR NOT isfinite({numeric})) ELSE FALSE END)"


def _tokens(name):
    return set(re.findall("[a-z]+", re.sub(r"([a-z])([A-Z])", r"\1_\2", name).lower()))


def _build_invalid_expr(
    col: str,
    dtype: str,
    discount_max: float = 100.0,
    inferred_type: str | None = None,
) -> tuple[str | None, str]:
    """Return (SQL boolean predicate matching invalid NON-BLANK values, short reason label)."""
    qc = q(col)
    cl = _tokens(col)
    is_num = _is_numeric_dtype_str(dtype) or inferred_type == "NUMBER"

    if is_num:
        nx = _num_expr(col, dtype)
        parts: list[str] = []
        reason = "Invalid numeric value"
        if _is_numeric_dtype_str(dtype):
            parts.append(f"NOT isfinite({nx})")
            reason = "Non-finite value"
        else:
            # All sentinel strings fail finite conversion.
            parts.append(f"({nx} IS NULL OR NOT isfinite({nx}))")
            reason = "Non-numeric / sentinel value"

        if "age" in cl:
            parts.append(f"({nx} IS NOT NULL AND isfinite({nx}) AND ({nx} < 0 OR {nx} > 120))")
            reason = "Age out of [0,120]"
        elif any(k in cl for k in ("discount", "percent", "percentage", "pct")):
            parts.append(f"({nx} IS NOT NULL AND isfinite({nx}) AND ({nx} < 0 OR {nx} > {discount_max}))")
            reason = f"Out of [0,{int(discount_max)}]"
        elif any(k in cl for k in POSITIVE_COL_KEYWORDS):
            parts.append(f"({nx} IS NOT NULL AND isfinite({nx}) AND {nx} < 0)")
            reason = "Negative value"

        nonblank = _nonblank_cond(col, dtype)
        return f"({nonblank} AND ({' OR '.join(parts)}))", reason

    if _is_text_dtype_str(dtype):
        expr = f"({qc} IS NOT NULL AND TRIM(CAST({qc} AS VARCHAR)) != '' AND LOWER(TRIM(CAST({qc} AS VARCHAR))) IN ({_SENTINEL_SQL_LIST}))"
        return expr, "Placeholder/Invalid"

    return None, ""


def _unambiguous_currency_sql(col: str) -> str:
    """Strip currency/percent symbols and thousand-separator commas while keeping European decimal commas like '1,50' intact."""
    qc = q(col)
    s = f"TRIM(CAST({qc} AS VARCHAR))"
    # Matches optional sign, optional currency symbol, integer with valid thousands commas OR plain digits, optional decimals, optional %
    pat = r"^\s*[-+]?(?:[$€£¥₹]\s*)?(?:\d{1,3}(?:,\d{3})+|\d+)(?:\.\d+)?\s*%?\s*$"
    cleaned = f"REGEXP_REPLACE(REGEXP_REPLACE({s}, '[$€£¥₹,%\\s]', '', 'g'), '^\\+', '')"
    return f"CASE WHEN {qc} IS NULL THEN NULL WHEN REGEXP_MATCHES({s}, {lit(pat)}) THEN {cleaned} ELSE {qc} END"


_RE2_CON = duckdb.connect(":memory:")
_RE2_LOCK = threading.Lock()


def _validate_regex(pattern: str | None) -> str:
    pat = str(pattern or r"[^\w\s.\-@]")
    if len(pat) > 256:
        raise ValueError("Regex pattern exceeds 256 characters.")
    try:
        re.compile(pat)
    except re.error as exc:
        raise ValueError(f"Invalid regex pattern: {exc}") from exc
    with _RE2_LOCK:
        try:
            _RE2_CON.execute(f"SELECT REGEXP_REPLACE('sample', {lit(pat)}, '', 'g')").fetchone()
        except Exception as exc:
            raise ValueError(f"Unsupported regex pattern for DuckDB RE2 engine: {exc}") from exc
    return pat


# ---------------------------------------------------------------------------
# DuckDB Session with disk-backed Parquet Undo/Redo snapshots
# ---------------------------------------------------------------------------

@dataclass
class _SnapshotMeta:
    parquet_path: Path
    history_log: list[str]
    action_journal: list[dict[str, Any]]
    audit_steps: list[dict[str, Any]]
    resolved_issues: int
    highlight_outliers: bool
    outlier_method: str
    highlight_options: dict
    validation_findings: list


class DuckDBSession(AtomicSession):
    def __init__(
        self,
        dataset_id: str,
        filename: str,
        source_size_bytes: int = 0,
        max_snapshots: int = 12,
        allowed_dirs: list[Path] | None = None,
    ) -> None:
        self.revision = uuid.uuid4().int % (1 << 48)
        self._formula_cache = None
        self.highlight_options = {}
        self.dataset_id = dataset_id
        self.filename = filename
        self.source_size_bytes = source_size_bytes
        self.max_snapshots = max_snapshots
        self._lock = threading.RLock()

        self.work_dir = (TEMP_ROOT / f"{dataset_id}_{uuid.uuid4().hex[:6]}").resolve()
        self.work_dir.mkdir(parents=True, exist_ok=True)
        self.spill_dir = self.work_dir / "spill"
        self.spill_dir.mkdir(parents=True, exist_ok=True)
        self.export_dir = self.work_dir / "exports"
        self.export_dir.mkdir(parents=True, exist_ok=True)
        self.db_path = self.work_dir / "session.duckdb"

        self.con = duckdb.connect(str(self.db_path))
        self.con.execute("SET enable_progress_bar = false")
        self.con.execute("SET preserve_insertion_order = true")
        self.con.execute("SET threads = 2")
        self.con.execute("SET memory_limit = '768MB'")
        self.con.execute(f"SET temp_directory = {lit(self.spill_dir.as_posix())}")

        # Configure allowed_directories BEFORE disabling external access & locking
        dirs: list[str] = [self.work_dir.as_posix(), UPLOAD_TMP.resolve().as_posix()]
        for d in allowed_dirs or []:
            dp = Path(d).resolve().as_posix()
            if dp not in dirs:
                dirs.append(dp)
        dir_sql = ", ".join(lit(x) for x in dirs)
        self.con.execute(f"SET allowed_directories = [{dir_sql}]")
        self.con.execute("SET enable_external_access = false")
        self.con.execute("SET lock_configuration = true")

        self.history_log: list[str] = []
        self.action_journal: list[dict[str, Any]] = []
        self._audit_steps: list[dict[str, Any]] = []
        self._original_rows = 0
        self.resolved_issues: int = 0
        self.highlight_outliers: bool = True
        self.outlier_method: str = "iqr"
        self.initial_quality_score: float | None = None
        self.initial_issues_count: int | None = None
        self.undo_stack: list[_SnapshotMeta] = []
        self.redo_stack: list[_SnapshotMeta] = []
        self._snap_seq = 0
        self._original_parquet: Path | None = None
        self._original_saved: bool = False

        self.source_path: Path | None = None
        self.source_ext: str = ""
        self.raw_text_mode: bool = True
        self.encoding_requested: str = "auto"
        self.encoding_detected: str = "utf-8"
        self.rejects_count: int = 0
        self.rejects_sample: list[dict[str, Any]] = []
        self.validation_findings: list[dict[str, Any]] = []

        self._original_columns: list[str] = []
        self._cached_profile_key: tuple[float, float] | None = None
        self._cached_profile: dict[str, Any] | None = None
        self._cached_bounds: dict[str, dict[str, Any]] = {}
        self._cached_discount_max: dict[str, float] = {}
        self._cached_z_threshold: float = 3.0
        self._cached_schema: list[tuple[str, str]] = []
        self._inferred_hints: dict[str, dict[str, Any]] = {}
        self.created_at = time.time()
        self.last_accessed = time.time()

    def touch(self) -> None:
        self.last_accessed = time.time()

    def close(self) -> None:
        with self._lock:
            try:
                self.con.close()
            except Exception:
                pass
            shutil.rmtree(self.work_dir, ignore_errors=True)

    # -----------------------------------------------------------------------
    # Ingestion (Raw-text-first for CSV, encoding detection, reject logging)
    # -----------------------------------------------------------------------

    def load_file(
        self,
        file_path: Path,
        display_name: str | None = None,
        encoding: str = "auto",
        raw_text: bool = True,
        copy_to_work_dir: bool = False,
        move_upload: bool = False,
    ) -> None:
        with self._lock:
            self.touch()
            if display_name:
                self.filename = display_name
            src = file_path.resolve()
            self.source_size_bytes = src.stat().st_size if src.exists() else 0
            ext = (display_name or src.name).lower().rsplit(".", 1)[-1]
            self.source_ext = ext
            self.raw_text_mode = bool(raw_text) and ext in ("csv", "xlsx")
            self.encoding_requested = encoding

            if copy_to_work_dir and ext == "csv":
                kept = self.work_dir / "source_raw.csv"
                if move_upload:
                    if src.parent != UPLOAD_TMP.resolve():
                        raise ValueError("Only disposable CSV uploads can be moved.")
                    shutil.move(src, kept)
                elif src != kept:
                    shutil.copy2(src, kept)
                self.source_path = kept
            else:
                self.source_path = src

            self._ingest_from_source(self.source_path, ext=ext, encoding=encoding, raw_text=raw_text)
            self._reset_session_baselines(
                f"Loaded {self.filename} ({self.row_count():,} rows × {len(self._fetch_schema())} cols, {_format_bytes(self.source_size_bytes)})"
            )

    def _ingest_from_source(self, src: Path, ext: str, encoding: str, raw_text: bool) -> None:
        self.rejects_count = 0
        self.rejects_sample = []
        self.validation_findings = []
        self.con.execute("DROP TABLE IF EXISTS data")
        self.con.execute("DROP TABLE IF EXISTS _ingest_rejects")

        read_target = src
        if ext == "csv":
            detected = detect_csv_encoding(src) if encoding == "auto" else encoding
            self.encoding_detected = detected
            if detected.lower() not in ("utf-8", "utf8"):
                decoded_path = self.work_dir / "_decoded_utf8.csv"
                transcode_csv_to_utf8(src, decoded_path, detected)
                read_target = decoded_path

            validate_csv_header(self.con, read_target)
            fp_lit = lit(read_target.as_posix())
            all_v = "true" if raw_text else "false"
            self.con.execute(
                f"""
                CREATE TABLE data AS
                SELECT ROW_NUMBER() OVER () AS {q(ROW_ID_COL)}, *
                FROM read_csv(
                    {fp_lit},
                    header = true,
                    all_varchar = {all_v},
                    ignore_errors = true,
                    store_rejects = true,
                    rejects_table = '_ingest_rejects',
                    parallel = true
                )
                """
            )
            try:
                cnt_row = self.con.execute("SELECT COUNT(*) FROM _ingest_rejects").fetchone()
                self.rejects_count = int(cnt_row[0] or 0) if cnt_row else 0
                if self.rejects_count > 0:
                    rej_rows = self.con.execute(
                        "SELECT line, error_type, csv_line, error_message FROM _ingest_rejects LIMIT 20"
                    ).fetchall()
                    self.rejects_sample = [
                        {
                            "line": int(r[0]) if r[0] is not None else None,
                            "error_type": str(r[1] or ""),
                            "csv_line": str(r[2] or "")[:180],
                            "message": str(r[3] or "")[:180],
                        }
                        for r in rej_rows
                    ]
            except Exception as exc:
                raise ValueError("Cannot verify rejected CSV records.") from exc
            finally:
                self.con.execute("DROP TABLE IF EXISTS _ingest_rejects")
        elif ext == "parquet":
            self.encoding_detected = "binary"
            fp_lit = lit(src.as_posix())
            self.con.execute(
                f"CREATE TABLE data AS SELECT ROW_NUMBER() OVER () AS {q(ROW_ID_COL)}, * FROM read_parquet({fp_lit})"
            )
        elif ext in ("json", "ndjson", "jsonl"):
            self.encoding_detected = "utf-8"
            fp_lit = lit(src.as_posix())
            try:
                self.con.execute(
                    f"CREATE TABLE data AS SELECT ROW_NUMBER() OVER () AS {q(ROW_ID_COL)}, * FROM read_json_auto({fp_lit}, sample_size=20000)"
                )
            except Exception:
                df = pd.read_json(str(src))
                self.con.register("_tmp_json_df", df)
                self.con.execute(
                    f"CREATE TABLE data AS SELECT ROW_NUMBER() OVER () AS {q(ROW_ID_COL)}, * FROM _tmp_json_df"
                )
                self.con.unregister("_tmp_json_df")
        elif ext == "xls":
            raise ValueError("Legacy .xls is unsupported. Save a copy as .xlsx or CSV.")
        elif ext == "xlsx":
            self.encoding_detected = "binary"
            df = pd.read_excel(str(src), engine="openpyxl", dtype=str if raw_text else None, keep_default_na=not raw_text)
            df.columns = [str(c).strip() for c in df.columns]
            self.con.register("_tmp_xlsx_df", df)
            self.con.execute(
                f"CREATE TABLE data AS SELECT ROW_NUMBER() OVER () AS {q(ROW_ID_COL)}, * FROM _tmp_xlsx_df"
            )
            self.con.unregister("_tmp_xlsx_df")
        else:
            raise ValueError(f"Unsupported format '.{ext}'. Use .csv, .parquet, .json, or .xlsx.")

        # Reloading an existing session can change the schema entirely.
        self._cached_schema = []
        schema = self._fetch_schema()
        for col_name, _ in schema:
            clean = str(col_name).strip()
            if clean and clean != col_name:
                try:
                    self.con.execute(f"ALTER TABLE data RENAME COLUMN {q(col_name)} TO {q(clean)}")
                except Exception:
                    pass
        self._cached_schema = []

    def redecode(self, encoding: str = "auto", raw_text: bool | None = None) -> None:
        with self.atomic():
            self.touch()
            if self.source_ext != "csv" or not self.source_path or not self.source_path.exists():
                raise ValueError("Encoding re-read is only available for loaded CSV files.")
            rt = self.raw_text_mode if raw_text is None else bool(raw_text)
            self._clear_snapshots()
            self.raw_text_mode = rt
            self.encoding_requested = encoding
            self._ingest_from_source(self.source_path, ext="csv", encoding=encoding, raw_text=rt)
            if not self.row_count() or self.rejects_count:
                raise ValueError("Re-read failed or skipped records. Original session preserved.")
            self._reset_session_baselines(
                f"Re-decoded {self.filename} as {self.encoding_detected} ({'raw text' if rt else 'auto-typed'})"
            )

    def load_dataframe(self, df: pd.DataFrame, display_name: str) -> None:
        with self._lock:
            self.touch()
            self.filename = display_name
            self.source_ext = "csv"
            self.encoding_detected = "utf-8"
            self.raw_text_mode = False
            self.rejects_count = 0
            self.rejects_sample = []
            self.validation_findings = []
            self.con.execute("DROP TABLE IF EXISTS data")
            df = df.copy()
            df.columns = [str(c).strip() for c in df.columns]
            self.con.register("_tmp_init_df", df)
            self.con.execute(
                f"CREATE TABLE data AS SELECT ROW_NUMBER() OVER () AS {q(ROW_ID_COL)}, * FROM _tmp_init_df"
            )
            self.con.unregister("_tmp_init_df")
            self.source_size_bytes = int(df.memory_usage(deep=True).sum())
            self._reset_session_baselines(
                f"Loaded {self.filename} ({len(df):,} rows × {len(df.columns)} cols)"
            )

    def _reset_session_baselines(self, initial_log: str) -> None:
        self._clear_snapshots()
        self._invalidate_cache()
        self.action_journal = []
        self._audit_steps = []
        self._original_rows = self.row_count()
        self.resolved_issues = 0
        self.initial_quality_score = None
        self.initial_issues_count = None
        self._original_columns = [c for c, _ in self._fetch_schema()]
        if not self._original_columns or "__row_num__" in self._original_columns:
            raise ValueError("Missing columns or reserved column __row_num__. Rename it before import.")
        prof = self.get_profile()
        self.initial_quality_score = prof["quality_score"]
        self.initial_issues_count = prof["issues_remaining"]
        self.history_log = [initial_log]

    def _clear_snapshots(self) -> None:
        for s in self.undo_stack + self.redo_stack:
            try:
                self._discard(s.parquet_path)
            except Exception:
                pass
        self.undo_stack.clear()
        self.redo_stack.clear()
        if self._original_parquet:
            try:
                self._discard(self._original_parquet)
            except Exception:
                pass
        self._original_parquet = None
        self._original_saved = False

    # -----------------------------------------------------------------------
    # Schema, Snapshots & Restore Original
    # -----------------------------------------------------------------------

    def _fetch_schema(self) -> list[tuple[str, str]]:
        if self._cached_schema:
            return self._cached_schema
        rows = self.con.execute("DESCRIBE data").fetchall()
        self._cached_schema = [(str(r[0]), str(r[1])) for r in rows if str(r[0]) != ROW_ID_COL]
        return self._cached_schema

    def _invalidate_cache(self) -> None:
        self.revision += 1
        self._formula_cache = None
        self._cached_profile = None
        self._cached_profile_key = None
        self._cached_bounds = {}
        self._cached_discount_max = {}
        self._cached_schema = []
        self._inferred_hints = {}

    def row_count(self, table_name: str = "data") -> int:
        res = self.con.execute(f"SELECT COUNT(*) FROM {table_name}").fetchone()
        return int(res[0]) if res else 0

    def _ensure_original_saved(self) -> None:
        if not self._original_saved:
            orig_path = self.work_dir / "snap_0_original.parquet"
            self.con.execute(
                f"COPY data TO {lit(orig_path.as_posix())} (FORMAT PARQUET, COMPRESSION ZSTD)"
            )
            self._original_parquet = orig_path
            self._original_saved = True
            self._original_revision = self.revision

    def _write_snapshot_parquet(self) -> Path:
        self._snap_seq += 1
        snap_path = self.work_dir / f"snap_{self._snap_seq}.parquet"
        if not self.action_journal and self._original_saved and self._original_parquet and self._original_revision == self.revision:
            try:
                os.link(self._original_parquet, snap_path)
                return snap_path
            except OSError:
                pass
        self.con.execute(
            f"COPY data TO {lit(snap_path.as_posix())} (FORMAT PARQUET, COMPRESSION ZSTD)"
        )
        return snap_path

    def _save_snapshot(self) -> _SnapshotMeta:
        return _SnapshotMeta(
            parquet_path=self._write_snapshot_parquet(),
            history_log=list(self.history_log),
            action_journal=copy.deepcopy(self.action_journal),
            audit_steps=list(self._audit_steps),
            resolved_issues=self.resolved_issues,
            highlight_outliers=self.highlight_outliers,
            outlier_method=self.outlier_method,
            highlight_options=dict(self.highlight_options),
            validation_findings=list(self.validation_findings),
        )

    def _restore_snapshot(self, snap: _SnapshotMeta) -> None:
        self.con.execute("DROP TABLE IF EXISTS data")
        self.con.execute(
            f"CREATE TABLE data AS SELECT * FROM read_parquet({lit(snap.parquet_path.as_posix())})"
        )
        self.history_log = list(snap.history_log)
        self.action_journal = copy.deepcopy(snap.action_journal)
        self._audit_steps = list(snap.audit_steps)
        self.resolved_issues = snap.resolved_issues
        self.highlight_outliers = snap.highlight_outliers
        self.outlier_method = snap.outlier_method
        self.highlight_options = dict(snap.highlight_options)
        self.validation_findings = list(snap.validation_findings)
        self._invalidate_cache()

    def push_snapshot(self) -> None:
        with self._lock:
            self._ensure_original_saved()
            self.undo_stack.append(self._save_snapshot())
            while len(self.undo_stack) > self.max_snapshots:
                old = self.undo_stack.pop(0)
                try:
                    self._discard(old.parquet_path)
                except Exception:
                    pass
            for redo_snap in self.redo_stack:
                try:
                    self._discard(redo_snap.parquet_path)
                except Exception:
                    pass
            self.redo_stack.clear()

    def undo(self) -> bool:
        with self.atomic():
            self.touch()
            if not self.undo_stack:
                return False
            self.redo_stack.append(self._save_snapshot())
            snap = self.undo_stack.pop()
            self._restore_snapshot(snap)
            try:
                self._discard(snap.parquet_path)
            except Exception:
                pass
            return True

    def redo(self) -> bool:
        with self.atomic():
            self.touch()
            if not self.redo_stack:
                return False
            self.undo_stack.append(self._save_snapshot())
            snap = self.redo_stack.pop()
            self._restore_snapshot(snap)
            try:
                self._discard(snap.parquet_path)
            except Exception:
                pass
            return True

    def restore_original(self) -> bool:
        with self.atomic():
            self.touch()
            if not self._original_saved or not self._original_parquet or not self._original_parquet.exists():
                return False
            self.push_snapshot()
            self.con.execute("DROP TABLE IF EXISTS data")
            self.con.execute(
                f"CREATE TABLE data AS SELECT * FROM read_parquet({lit(self._original_parquet.as_posix())})"
            )
            self.action_journal = []
            self._audit_steps = []
            self.resolved_issues = 0
            self.validation_findings = []
            self.history_log.append("Restored original imported table")
            self._invalidate_cache()
            return True

    def _rollback_last_snapshot(self) -> None:
        if self.undo_stack:
            snap = self.undo_stack.pop()
            self._restore_snapshot(snap)
            try:
                self._discard(snap.parquet_path)
            except Exception:
                pass

    def _capture_changes(self, next_table: str) -> None:
        """Compare stable import IDs before swapping tables, without storing cell values."""
        before, after = self.row_count(), self.row_count(next_table)
        if not after:
            raise ValueError("This operation would remove every row. Select fewer columns or change the rule.")
        schema = self._fetch_schema()
        new_schema = [(r[0], r[1]) for r in self.con.execute(f"DESCRIBE {next_table}").fetchall()
                      if r[0] != ROW_ID_COL]
        # Bound comparison work on wide/large tables. Only row counts are exhaustive
        # in this mode. All retained identifiers refer to the original parsed table.
        limited = before > 250_000 or before * len(schema) > 5_000_000
        rid = q(ROW_ID_COL)
        source, target = "data", next_table
        if limited:
            bound = max(1, min(5000, 100_000 // len(schema)))
            # IDs never get reassigned. The first N survivors on the right must
            # include all retained IDs from the first N records on the left.
            source = f"(SELECT * FROM data ORDER BY {rid} LIMIT {bound})"
            target = f"(SELECT * FROM {next_table} ORDER BY {rid} LIMIT {bound})"
        if schema != new_schema:
            changed = "TRUE"
        elif before > after and self._current_action in {
            "deduplicate", "drop-duplicates", "resolve-conflicts", "drop-null-rows",
            "drop", "drop-invalid", "drop-invalid-rows", "remove", "outlier-remove"
        }:
            changed = "FALSE"
        else:
            changed = " OR ".join(f"d.{q(c)} IS DISTINCT FROM n.{q(c)}" for c, _ in schema)
        rows = self.con.execute(
            f"SELECT d.{rid}, n.{rid} IS NULL FROM {source} d "
            f"LEFT JOIN {target} n ON d.{rid}=n.{rid} "
            f"WHERE n.{rid} IS NULL OR ({changed}) ORDER BY d.{rid} LIMIT 501"
        ).fetchall()
        self.validation_findings = []
        self._pending_audit = {
            "rows_before": before, "rows_after": after,
            "truncated": limited or len(rows) > 500,
            "row_changes": [{"original_row": i, "removed": removed, "reason": self._current_action}
                            for i, removed in rows[:500]],
        }

    def _replace_table_with_query(self, select_sql: str, target_table: str = "data") -> None:
        if target_table == "data":
            self.con.execute("DROP TABLE IF EXISTS _data_next")
            self.con.execute(f"CREATE TABLE _data_next AS {select_sql}")
            self._capture_changes("_data_next")
            self.con.execute("DROP TABLE data")
            self.con.execute("ALTER TABLE _data_next RENAME TO data")
            self._invalidate_cache()
        else:
            self.con.execute(f"DROP TABLE IF EXISTS {target_table}")
            self.con.execute(f"CREATE TEMP TABLE {target_table} AS {select_sql}")

    # -----------------------------------------------------------------------
    # Non-destructive Type Inference Hints (for raw-text VARCHAR columns)
    # -----------------------------------------------------------------------

    def _infer_column_hints(self, schema: list[tuple[str, str]]) -> dict[str, dict[str, Any]]:
        """Sample up to 1,500 non-blank non-sentinel strings per VARCHAR column to infer safe type hints."""
        hints: dict[str, dict[str, Any]] = {}
        for col, dtype in schema:
            if not _is_text_dtype_str(dtype):
                hints[col] = {
                    "inferred_type": "BOOL" if _is_bool_dtype_str(dtype) else "DATE" if _is_date_dtype_str(dtype) else "NUMBER" if _is_numeric_dtype_str(dtype) else "TEXT",
                    "suggested_cast": None,
                    "has_leading_zeros": False,
                    "leading_zero_example": None,
                    "skip_reason": None,
                }
                continue

            qc = q(col)
            rows = self.con.execute(
                f"""
                SELECT TRIM(CAST({qc} AS VARCHAR)) AS v
                FROM data
                WHERE {qc} IS NOT NULL
                  AND TRIM(CAST({qc} AS VARCHAR)) != ''
                  AND LOWER(TRIM(CAST({qc} AS VARCHAR))) NOT IN ({_SENTINEL_SQL_LIST})
                LIMIT 1500
                """
            ).fetchall()
            vals = [str(r[0]) for r in rows if r and r[0] is not None]
            if not vals:
                hints[col] = {"inferred_type": "TEXT", "suggested_cast": None, "has_leading_zeros": False, "leading_zero_example": None, "skip_reason": None}
                continue

            lead_zero_ex = next((v for v in vals if LEADING_ZERO_INT_RE.match(v)), None)
            n = len(vals)
            num_matches = 0
            all_int = True
            date_matches = 0
            bool_matches = 0
            for v in vals:
                if is_finite_number_text(v):
                    num_matches += 1
                    try:
                        fv = float(v)
                        if not fv.is_integer() or "." in v or "e" in v.lower():
                            all_int = False
                    except Exception:
                        all_int = False
                if DATE_RE.match(v):
                    date_matches += 1
                if v.lower() in BOOL_TEXT_VALUES:
                    bool_matches += 1

            if lead_zero_ex is not None:
                hints[col] = {
                    "inferred_type": "TEXT",
                    "suggested_cast": None,
                    "has_leading_zeros": True,
                    "leading_zero_example": lead_zero_ex,
                    "skip_reason": f"Leading zeros preserved (e.g. '{lead_zero_ex}')",
                }
            elif num_matches / n >= 0.85:
                hints[col] = {
                    "inferred_type": "NUMBER",
                    "suggested_cast": "int" if all_int else "float",
                    "has_leading_zeros": False,
                    "leading_zero_example": None,
                    "skip_reason": None,
                }
            elif date_matches / n >= 0.85:
                hints[col] = {
                    "inferred_type": "DATE",
                    "suggested_cast": "date",
                    "has_leading_zeros": False,
                    "leading_zero_example": None,
                    "skip_reason": None,
                }
            elif bool_matches / n >= 0.95 and n >= 2:
                hints[col] = {
                    "inferred_type": "BOOL",
                    "suggested_cast": "bool",
                    "has_leading_zeros": False,
                    "leading_zero_example": None,
                    "skip_reason": None,
                }
            else:
                hints[col] = {
                    "inferred_type": "TEXT",
                    "suggested_cast": None,
                    "has_leading_zeros": False,
                    "leading_zero_example": None,
                    "skip_reason": None,
                }
        self._inferred_hints = hints
        return hints

    def _is_effective_numeric(self, col: str, dtype: str) -> bool:
        if _is_numeric_dtype_str(dtype):
            return True
        return self._inferred_hints.get(col, {}).get("inferred_type") == "NUMBER"

    def _discount_max(self, col: str, dtype: str) -> float:
        try:
            nx = _num_expr(col, dtype)
            row = self.con.execute(
                f"SELECT APPROX_QUANTILE({nx}, 0.5), APPROX_QUANTILE({nx}, 0.9) FROM data WHERE {nx} IS NOT NULL AND isfinite({nx})"
            ).fetchone()
            if row and row[0] is not None and row[1] is not None and float(row[0]) <= 1.0 and float(row[1]) <= 1.0:
                return 1.0
        except Exception:
            pass
        return 100.0

    def _display_type(self, col: str, dtype: str, n_unique: int, non_blank: int) -> str:
        if _is_bool_dtype_str(dtype):
            return "BOOL"
        if _is_numeric_dtype_str(dtype):
            return "NUMBER"
        if _is_date_dtype_str(dtype):
            return "DATE"
        hint = self._inferred_hints.get(col, {}).get("inferred_type")
        if hint in ("NUMBER", "DATE", "BOOL"):
            return hint
        cl = str(col).lower()
        if self._inferred_hints.get(col, {}).get("has_leading_zeros"):
            return "TEXT"
        if any(k in cl for k in ("id", "name", "customer", "email", "address", "note", "url", "program", "source")):
            return "TEXT"
        if 1 <= n_unique <= min(15, max(4, int(max(non_blank, 1) * 0.25))):
            return "CATEGORY"
        return "TEXT"

    # -----------------------------------------------------------------------
    # Fast Batched Profiling (eliminates 30+ full-table scan storm!)
    # -----------------------------------------------------------------------

    def get_profile(self, iqr_factor: float = 1.5, z_threshold: float = 3.0) -> dict[str, Any]:
        with self._lock:
            self.touch()
            cache_key = (round(float(iqr_factor), 4), round(float(z_threshold), 4))
            if self._cached_profile is not None and self._cached_profile_key == cache_key:
                p = copy.deepcopy(self._cached_profile)
                p["outliers"]["highlight_enabled"] = self.highlight_outliers
                p["outliers"]["method"] = self.outlier_method
                p["validation_findings"] = list(self.validation_findings)
                p["issues_resolved"] = self.resolved_issues
                p["can_restore_original"] = self._original_saved and bool(self.action_journal)
                return p

            schema = self._fetch_schema()
            rows = self.row_count()
            cols = len(schema)
            total_cells = max(rows * cols, 1)
            use_approx = rows > 250_000

            hints = self._infer_column_hints(schema) if rows > 0 and cols > 0 else {}

            # 1. Single-pass missing (NULL or whitespace-only) + unique counts
            missing_total = missing_rows = 0
            col_missing: dict[str, int] = {}
            col_unique: dict[str, int] = {}
            if rows > 0 and cols > 0:
                aggs = []
                for col, dtype in schema:
                    qc = q(col)
                    aggs.append(f"count(*) FILTER (WHERE {_blank_cond(col, dtype)})")
                    if use_approx:
                        aggs.append(f"APPROX_COUNT_DISTINCT({qc})")
                    else:
                        aggs.append(f"COUNT(DISTINCT {qc})")
                blank_row = " OR ".join(_blank_cond(c, dt) for c, dt in schema)
                aggs.append(f"count(*) FILTER (WHERE {blank_row})")
                res = self.con.execute(f"SELECT {', '.join(aggs)} FROM data").fetchone()
                missing_rows = int(res[-1] or 0)
                for i, (col, _) in enumerate(schema):
                    col_missing[col] = int(res[2 * i] or 0)
                    col_unique[col] = int(res[2 * i + 1] or 0)
                    missing_total += col_missing[col]
            else:
                for col, _ in schema:
                    col_missing[col] = 0
                    col_unique[col] = 0

            # 2. Exact duplicate row count (excluding ROW_ID_COL)
            duplicate_rows = 0
            if rows and cols:
                # A unique input column proves row uniqueness. Approximate counts cannot.
                if use_approx or rows not in col_unique.values():
                    # First isolate hash collisions, then compare complete values only for candidates.
                    fields = ", ".join(q(c) for c, _ in schema)
                    if use_approx:
                        duplicate_rows = int(self.con.execute(f"""
                            WITH candidates AS (
                                SELECT hash({fields}) AS h FROM data GROUP BY 1 HAVING count(*) > 1
                            )
                            SELECT coalesce(sum(n - 1), 0) FROM (
                                SELECT count(*) AS n FROM data WHERE hash({fields}) IN (SELECT h FROM candidates)
                                GROUP BY {fields}
                            )
                        """).fetchone()[0])
                    else:
                        duplicate_rows = rows - self.con.execute(f"SELECT count(*) FROM (SELECT DISTINCT {fields} FROM data)").fetchone()[0]

            # 3. Single-pass invalid value detection across ALL columns
            invalid_cells = 0
            invalid_rows = 0
            col_invalid: dict[str, int] = {}
            col_invalid_exprs: dict[str, str] = {}
            col_invalid_reasons: dict[str, str] = {}
            col_discount_max: dict[str, float] = {}
            col_sentinels: dict[str, int] = {}
            sentinel_total = 0
            if rows > 0 and cols > 0:
                inv_aggs = []
                row_conds = []
                sent_aggs: list[tuple[str, int]] = []
                for col, dtype in schema:
                    eff_num = self._is_effective_numeric(col, dtype)
                    dmax = 100.0
                    if eff_num and any(k in _tokens(col) for k in ("discount", "percent", "percentage", "pct")):
                        dmax = self._discount_max(col, dtype)
                    col_discount_max[col] = dmax
                    expr, reason = _build_invalid_expr(
                        col, dtype, dmax, inferred_type=hints.get(col, {}).get("inferred_type")
                    )
                    if expr:
                        col_invalid_exprs[col] = expr
                        col_invalid_reasons[col] = reason
                        inv_aggs.append(f"SUM(CASE WHEN {expr} THEN 1 ELSE 0 END)")
                        row_conds.append(expr)
                    else:
                        col_invalid[col] = 0
                    if _is_text_dtype_str(dtype):
                        qc = q(col)
                        s_expr = f"SUM(CASE WHEN {qc} IS NOT NULL AND TRIM(CAST({qc} AS VARCHAR)) != '' AND LOWER(TRIM(CAST({qc} AS VARCHAR))) IN ({_SENTINEL_SQL_LIST}) THEN 1 ELSE 0 END)"
                        sent_aggs.append((col, len(inv_aggs)))
                        inv_aggs.append(s_expr)

                if inv_aggs:
                    row_cond_sql = f", SUM(CASE WHEN ({' OR '.join(row_conds)}) THEN 1 ELSE 0 END)" if row_conds else ""
                    res = self.con.execute(f"SELECT {', '.join(inv_aggs)}{row_cond_sql} FROM data").fetchone()
                    idx = 0
                    sent_idx_lookup = dict(sent_aggs)
                    for col, dtype in schema:
                        if col in col_invalid_exprs:
                            c = int(res[idx] or 0)
                            col_invalid[col] = c
                            invalid_cells += c
                            idx += 1
                        if col in sent_idx_lookup:
                            sc = int(res[idx] or 0)
                            col_sentinels[col] = sc
                            sentinel_total += sc
                            idx += 1
                    if row_conds:
                        invalid_rows = int(res[idx] or 0)

            # 4. Classify display types & batch numeric stats into ONE single-pass SQL query!
            numeric_cols: list[str] = []
            categorical_cols: list[str] = []
            disp_map: dict[str, str] = {}
            dtype_map = dict(schema)

            for col, dtype in schema:
                non_blank = max(0, rows - col_missing[col])
                disp = self._display_type(col, dtype, col_unique[col], non_blank)
                disp_map[col] = disp
                if disp == "NUMBER":
                    numeric_cols.append(col)
                else:
                    categorical_cols.append(col)

            raw_stats: dict[str, dict[str, float]] = {}
            bounds_map: dict[str, dict[str, Any]] = {}
            iqr_total = 0
            z_total = 0
            combined_outliers = 0

            if numeric_cols and rows > 0:
                q_fn = "QUANTILE_CONT"
                stat_exprs: list[str] = []
                for nc in numeric_cols:
                    nx = _num_expr(nc, dtype_map[nc])
                    ok = f"({nx} IS NOT NULL AND isfinite({nx}))"
                    vx = f"CASE WHEN {ok} THEN {nx} ELSE NULL END"
                    stat_exprs.extend([
                        f"MIN({vx})",
                        f"MAX({vx})",
                        f"AVG({vx})",
                        f"STDDEV_POP({vx})",
                        f"{q_fn}({vx}, [0.25, 0.50, 0.75])",
                    ])
                s_res = self.con.execute(f"SELECT {', '.join(stat_exprs)} FROM data").fetchone()

                # Compute skewness & outlier counts in ONE second pass across all numeric columns!
                out_exprs: list[str] = []
                out_cols: list[str] = []
                for i, nc in enumerate(numeric_cols):
                    quantiles = s_res[i * 5 + 4] or [None] * 3
                    vals = [_safe_float(v) for v in (*s_res[i*5:i*5+4], *quantiles)]
                    vmin, vmax, mean, std, q1, med, q3 = vals
                    if vmin is None or vmax is None or mean is None:
                        continue
                    std = std or 0.0
                    q1 = q1 if q1 is not None else vmin
                    med = med if med is not None else mean
                    q3 = q3 if q3 is not None else vmax
                    iqr = q3 - q1
                    low = q1 - iqr_factor * iqr
                    high = q3 + iqr_factor * iqr
                    raw_stats[nc] = {
                        "vmin": vmin, "vmax": vmax, "mean": mean, "std": std,
                        "q1": q1, "med": med, "q3": q3, "iqr": iqr, "low": low, "high": high,
                    }
                    nx = _num_expr(nc, dtype_map[nc])
                    ok = f"({nx} IS NOT NULL AND isfinite({nx}))"
                    iqr_cond = f"({nx} < {low} OR {nx} > {high})" if iqr > 0 else "FALSE"
                    z_cond = f"(ABS({nx} - {mean}) / {std} > {z_threshold})" if std > 0 else "FALSE"
                    skew_expr = f"AVG(CASE WHEN {ok} THEN POW(({nx} - {mean}) / {std}, 3) ELSE NULL END)" if std > 0 else "0.0"
                    w_min_expr = f"MIN(CASE WHEN {ok} AND {nx} >= {low} AND {nx} <= {high} THEN {nx} ELSE NULL END)"
                    w_max_expr = f"MAX(CASE WHEN {ok} AND {nx} >= {low} AND {nx} <= {high} THEN {nx} ELSE NULL END)"
                    out_exprs.extend([
                        skew_expr,
                        f"SUM(CASE WHEN {ok} AND {iqr_cond} THEN 1 ELSE 0 END)",
                        f"SUM(CASE WHEN {ok} AND {z_cond} THEN 1 ELSE 0 END)",
                        f"SUM(CASE WHEN {ok} AND ({iqr_cond} OR {z_cond}) THEN 1 ELSE 0 END)",
                        w_min_expr,
                        w_max_expr,
                    ])
                    out_cols.append(nc)

                if out_exprs:
                    o_res = self.con.execute(f"SELECT {', '.join(out_exprs)} FROM data").fetchone()
                    for i, nc in enumerate(out_cols):
                        st = raw_stats[nc]
                        skew = _safe_float(o_res[i * 6 + 0]) or 0.0
                        iqr_c = int(o_res[i * 6 + 1] or 0)
                        z_c = int(o_res[i * 6 + 2] or 0)
                        comb_c = int(o_res[i * 6 + 3] or 0)
                        w_lo = _safe_float(o_res[i * 6 + 4])
                        w_hi = _safe_float(o_res[i * 6 + 5])
                        st["skew"] = skew
                        st["iqr_c"] = iqr_c
                        st["z_c"] = z_c
                        st["comb_c"] = comb_c
                        st["w_lo"] = w_lo if w_lo is not None else st["vmin"]
                        st["w_hi"] = w_hi if w_hi is not None else st["vmax"]
                        iqr_total += iqr_c
                        z_total += z_c
                        combined_outliers += comb_c
                        bounds_map[nc] = {
                            "low": round(st["low"], 4),
                            "high": round(st["high"], 4),
                            "q1": round(st["q1"], 4),
                            "q3": round(st["q3"], 4),
                            "median": round(st["med"], 4),
                            "mean": round(st["mean"], 4),
                            "std": round(st["std"], 4),
                            "iqr": round(st["iqr"], 4),
                            "iqr_count": iqr_c,
                            "zscore_count": z_c,
                            "combined_count": comb_c,
                            "min": round(st["vmin"], 4),
                            "max": round(st["vmax"], 4),
                            "skew": round(skew, 2),
                        }

            # 5. Build distributions & boxplots (sampled on >250k rows to keep UI snappy!)
            sample_table = "data"
            if rows > 250_000:
                self.con.execute("CREATE OR REPLACE TEMP TABLE _chart_sample AS SELECT * FROM data USING SAMPLE 10000 ROWS (reservoir, 42)")
                sample_table = "_chart_sample"
            columns_profile: list[dict[str, Any]] = []
            distributions: dict[str, list[dict[str, Any]]] = {}
            column_quality: list[dict[str, Any]] = []

            for col, dtype in schema:
                miss = col_missing[col]
                uniq = col_unique[col]
                non_blank = max(0, rows - miss)
                inv_c = col_invalid.get(col, 0)
                disp = disp_map[col]
                miss_pct = round((miss / max(rows, 1)) * 100.0, 1)

                stats: dict[str, Any] = {}
                boxplot = None
                bins: list[dict[str, Any]] = []
                outlier_cnt = 0

                if disp == "NUMBER" and col in raw_stats:
                    st = raw_stats[col]
                    outlier_cnt = int(st.get("comb_c", 0))
                    stats = {
                        "min": round(st["vmin"], 4),
                        "max": round(st["vmax"], 4),
                        "mean": round(st["mean"], 2),
                        "median": round(st["med"], 2),
                        "std": round(st["std"], 2),
                        "skew": round(st.get("skew", 0.0), 2),
                    }
                    nx = _num_expr(col, dtype)
                    ok = f"({nx} IS NOT NULL AND isfinite({nx}))"
                    if math.isclose(st["vmin"], st["vmax"]):
                        bins = [{"label": f"{st['vmin']:.2g}", "count": non_blank}]
                    else:
                        n_bins = 12
                        step = (st["vmax"] - st["vmin"]) / n_bins
                        h_rows = self.con.execute(
                            f"""
                            SELECT
                                LEAST({n_bins - 1}, GREATEST(0, CAST(FLOOR(({nx} - {st['vmin']}) / {step}) AS INT))) AS b,
                                COUNT(*) AS cnt
                            FROM {sample_table}
                            WHERE {ok}
                            GROUP BY 1 ORDER BY 1
                            """
                        ).fetchall()
                        counts_dict = {int(r[0]): int(r[1]) for r in h_rows}
                        bins = [
                            {"label": f"{st['vmin'] + i * step:.1f}–{st['vmin'] + (i + 1) * step:.1f}", "count": counts_dict.get(i, 0)}
                            for i in range(n_bins)
                        ]

                    out_pts = []
                    if st["iqr"] > 0 and st.get("iqr_c", 0) > 0:
                        pts_res = self.con.execute(
                            f"SELECT {nx} FROM data WHERE {ok} AND ({nx} < {st['low']} OR {nx} > {st['high']}) LIMIT 40"
                        ).fetchall()
                        out_pts = [round(float(x[0]), 4) for x in pts_res if x[0] is not None]
                    boxplot = {
                        "min": round(st["vmin"], 4),
                        "max": round(st["vmax"], 4),
                        "whisker_low": round(st["w_lo"], 4),
                        "whisker_high": round(st["w_hi"], 4),
                        "q1": round(st["q1"], 4),
                        "median": round(st["med"], 4),
                        "q3": round(st["q3"], 4),
                        "mean": round(st["mean"], 4),
                        "low_fence": round(st["low"], 4),
                        "high_fence": round(st["high"], 4),
                        "outliers": out_pts,
                    }
                elif non_blank > 0:
                    qc = q(col)
                    vc_rows = self.con.execute(
                        f"""
                        SELECT CAST({qc} AS VARCHAR) AS val, COUNT(*) AS cnt
                        FROM {sample_table}
                        WHERE {_nonblank_cond(col, dtype)}
                        GROUP BY 1 ORDER BY 2 DESC LIMIT 12
                        """
                    ).fetchall()
                    bins = [{"label": str(r[0])[:22], "count": int(r[1])} for r in vc_rows]
                    stats = {"top_values": [{"value": str(r[0])[:40], "count": int(r[1])} for r in vc_rows[:5]]}

                distributions[col] = bins
                h_info = hints.get(col, {})
                columns_profile.append({
                    "name": col,
                    "dtype": dtype,
                    "display_type": disp,
                    "inferred_type": h_info.get("inferred_type", disp),
                    "suggested_cast": h_info.get("suggested_cast"),
                    "has_leading_zeros": bool(h_info.get("has_leading_zeros", False)),
                    "leading_zero_example": h_info.get("leading_zero_example"),
                    "skip_reason": h_info.get("skip_reason"),
                    "missing_count": miss,
                    "missing_pct": miss_pct,
                    "invalid_count": inv_c,
                    "unique_count": uniq,
                    "outlier_count": outlier_cnt,
                    "stats": stats,
                    "distribution": bins,
                    "boxplot": boxplot,
                })
                column_quality.append({
                    "name": col,
                    "completeness_pct": round(max(0.0, 100.0 - miss_pct), 1),
                    "missing_count": miss,
                    "invalid_count": inv_c,
                    "outlier_count": outlier_cnt,
                })

            self._cached_bounds = bounds_map
            self._cached_discount_max = col_discount_max
            self._cached_z_threshold = float(z_threshold)

            # 6. Correlation matrix (sampled above 250k rows)
            corr_cols = numeric_cols[:10]
            corr_matrix: list[list[float | None]] = []
            if len(corr_cols) >= 2 and rows >= 2:
                exprs = []
                for r_c in corr_cols:
                    for c_c in corr_cols:
                        if r_c == c_c:
                            exprs.append("1.0")
                        else:
                            nx1 = _num_expr(r_c, dtype_map[r_c])
                            nx2 = _num_expr(c_c, dtype_map[c_c])
                            exprs.append(f"CORR({nx1}, {nx2})")
                c_res = self.con.execute(f"SELECT {', '.join(exprs)} FROM {sample_table}").fetchone()
                k = len(corr_cols)
                for i in range(k):
                    corr_matrix.append([
                        None if (fv := _safe_float(c_res[i * k + j])) is None else round(fv, 2)
                        for j in range(k)
                    ])
            elif len(corr_cols) == 1:
                corr_matrix = [[1.0]]

            if sample_table != "data":
                self.con.execute("DROP TABLE _chart_sample")

            # 7. Scatter sample (220 rows)
            scatter_sample: list[dict[str, Any]] = []
            if len(numeric_cols) >= 2 and rows > 0:
                sel = ", ".join(_num_expr(c, dtype_map[c]) for c in numeric_cols)
                s_rows = self.con.execute(
                    f"SELECT {sel} FROM data" if rows <= 220 else f"SELECT {sel} FROM data USING SAMPLE 220 ROWS (reservoir)"
                ).fetchall()
                for tup in s_rows:
                    rec: dict[str, Any] = {"__outlier__": False}
                    for ci, nc in enumerate(numeric_cols):
                        val = _safe_float(tup[ci])
                        rec[nc] = round(val, 4) if val is not None else None
                        b = bounds_map.get(nc)
                        if val is not None and b and b["iqr"] > 0 and (val < b["low"] or val > b["high"]):
                            rec["__outlier__"] = True
                    scatter_sample.append(rec)

            # 8. Scores & recommendations
            completeness = round((1.0 - missing_total / total_cells) * 100.0, 1) if cols > 0 else 100.0
            missing_penalty = (missing_total / total_cells) * 50.0
            invalid_penalty = min(25.0, (invalid_cells / total_cells) * 90.0)
            dup_penalty = (duplicate_rows / max(rows, 1)) * 20.0
            outlier_denom = max(rows * max(len(bounds_map), 1), 1)
            outlier_penalty = min(20.0, (combined_outliers / outlier_denom) * 140.0)
            quality_score = round(
                max(0.0, min(100.0, 100.0 - missing_penalty - invalid_penalty - dup_penalty - outlier_penalty)),
                1,
            )

            init_q = self.initial_quality_score if self.initial_quality_score is not None else quality_score
            score_delta = round(quality_score - init_q, 1)
            cols_with_missing = sum(1 for c, _ in schema if col_missing[c] > 0)
            issues_remaining = int(cols_with_missing + (1 if duplicate_rows > 0 else 0) + combined_outliers + invalid_cells)
            init_issues = self.initial_issues_count if self.initial_issues_count is not None else issues_remaining

            suggestions = self._build_recommendations(
                schema=schema,
                rows=rows,
                cols=cols,
                quality_score=quality_score,
                duplicate_rows=duplicate_rows,
                col_missing=col_missing,
                col_unique=col_unique,
                col_invalid=col_invalid,
                col_invalid_reasons=col_invalid_reasons,
                col_sentinels=col_sentinels,
                sentinel_total=sentinel_total,
                bounds_map=bounds_map,
                disp_map=disp_map,
                hints=hints,
            )

            mem_bytes = self.source_size_bytes
            try:
                if self.db_path.exists():
                    mem_bytes = max(mem_bytes, self.db_path.stat().st_size)
            except Exception:
                pass

            page_data = self._fetch_rows_page_unlocked(
                page=1,
                page_size=100,
                schema=schema,
                bounds_map=bounds_map,
                col_discount_max=col_discount_max,
                z_threshold=z_threshold,
            )

            text_cols = [c for c, dt in schema if _is_text_dtype_str(dt)]
            castable_cols = [c for c, h in hints.items() if h.get("suggested_cast")]

            profile = {
                "engine": "duckdb-disk",
                "shape": {"rows": rows, "cols": cols},
                "memory_bytes": mem_bytes,
                "memory_label": _format_bytes(mem_bytes),
                "quality_score": quality_score,
                "initial_quality_score": init_q,
                "score_delta": score_delta,
                "completeness": completeness,
                "missing_cells": missing_total,
                "missing_rows": missing_rows,
                "invalid_cells": invalid_cells,
                "invalid_rows": invalid_rows,
                "duplicate_rows": duplicate_rows,
                "issues_found": init_issues,
                "issues_remaining": issues_remaining,
                "issues_resolved": self.resolved_issues,
                "import_info": {
                    "raw_text_mode": self.raw_text_mode,
                    "encoding_requested": self.encoding_requested,
                    "encoding_detected": self.encoding_detected,
                    "rejects_count": self.rejects_count,
                    "rejects_sample": self.rejects_sample,
                    "can_redecode": self.source_ext == "csv" and bool(self.source_path and self.source_path.exists()),
                    "castable_count": len(castable_cols),
                    "leading_zero_columns": [c for c, h in hints.items() if h.get("has_leading_zeros")],
                },
                "outliers": {
                    "total": combined_outliers,
                    "iqr_count": iqr_total,
                    "zscore_count": z_total,
                    "method": self.outlier_method,
                    "highlight_enabled": self.highlight_outliers,
                    "iqr_factor": iqr_factor,
                    "z_threshold": z_threshold,
                    "bounds": bounds_map,
                },
                "columns": columns_profile,
                "numeric_columns": numeric_cols,
                "categorical_columns": categorical_cols,
                "text_columns": text_cols,
                "distributions": distributions,
                "column_quality": column_quality,
                "scatter_sample": scatter_sample,
                "correlation": {"columns": corr_cols, "matrix": corr_matrix},
                "suggestions": suggestions,
                "preview": page_data,
                "validation_findings": list(self.validation_findings),
                "can_restore_original": self._original_saved and len(self.action_journal) > 0,
            }
            self._cached_profile = profile
            self._cached_profile_key = cache_key
            return copy.deepcopy(profile)

    def _build_recommendations(
        self,
        schema: list[tuple[str, str]],
        rows: int,
        cols: int,
        quality_score: float,
        duplicate_rows: int,
        col_missing: dict[str, int],
        col_unique: dict[str, int],
        col_invalid: dict[str, int],
        col_invalid_reasons: dict[str, str],
        col_sentinels: dict[str, int],
        sentinel_total: int,
        bounds_map: dict[str, dict[str, Any]],
        disp_map: dict[str, str],
        hints: dict[str, dict[str, Any]],
    ) -> dict[str, Any]:
        if rows == 0 or cols == 0:
            return {
                "summary": "Upload a dataset to generate tailored data quality recommendations.",
                "current_score": quality_score,
                "target_score": 100.0,
                "counts": {"critical": 0, "high": 0, "medium": 0, "low": 0, "total": 0},
                "items": [],
            }

        items: list[dict[str, Any]] = []
        total_cells = max(rows * cols, 1)
        sev_order = {"CRITICAL": 0, "HIGH": 1, "MEDIUM": 2, "LOW": 3}

        if duplicate_rows > 0:
            dup_pct = round(duplicate_rows / rows * 100.0, 1)
            gain = round(min(20.0, dup_pct * 0.25 + 1.0), 1)
            items.append({
                "id": "dedup_exact",
                "severity": "HIGH" if dup_pct >= 2.0 else "MEDIUM",
                "category": "duplicate",
                "title": f"Remove {duplicate_rows:,} exact duplicate row{'s' if duplicate_rows != 1 else ''}",
                "reason": f"{dup_pct}% of your {rows:,} rows are exact duplicates.",
                "impact": f"+{gain}% quality",
                "affected": duplicate_rows,
                "safe_auto": False,
                "primary_label": "Drop Duplicates",
                "action_payload": {"action": "deduplicate"},
                "secondary_label": None,
                "secondary_payload": None,
            })

        if sentinel_total > 0:
            sent_cols = [c for c, cnt in col_sentinels.items() if cnt > 0]
            items.append({
                "id": "clean_sentinels",
                "severity": "CRITICAL",
                "category": "invalid",
                "title": f"Convert {sentinel_total:,} placeholder string(s) to NULL",
                "reason": f"Found sentinel strings ('N/A', 'null', '-', etc.) in {', '.join(repr(c) for c in sent_cols[:3])}.",
                "impact": f"+{round(min(10.0, sentinel_total / total_cells * 60 + 1.2), 1)}% quality",
                "affected": sentinel_total,
                "safe_auto": False,
                "primary_label": "Convert to NULL",
                "action_payload": {"action": "clean-sentinels", "columns": sent_cols},
                "secondary_label": "Drop Rows",
                "secondary_payload": {"action": "drop-invalid-rows", "columns": sent_cols, "include_nulls": False},
            })

        castable_cols = [c for c, h in hints.items() if h.get("suggested_cast")]
        if castable_cols:
            items.append({
                "id": "detect_types",
                "severity": "LOW",
                "category": "type",
                "title": f"Cast {len(castable_cols)} raw-text column(s) to detected types",
                "reason": f"Columns {', '.join(repr(c) for c in castable_cols[:3])} safely match numeric/date/bool types without leading zeros.",
                "impact": "Typed schema",
                "affected": len(castable_cols),
                "safe_auto": False,
                "primary_label": "Preview Types",
                "action_payload": {"action": "detect-types"},
                "secondary_label": None,
                "secondary_payload": None,
            })

        # Match exactly the values trim would change (including tabs/newlines).
        # A predicate is much cheaper than rebuilding every string with regexp_replace.
        ws_cols = [c for c, dt in schema if _is_text_dtype_str(dt)]
        ws_counts = {}
        for start in range(0, len(ws_cols), 32):
            chunk = ws_cols[start:start+32]
            condition = lit(r"^ | $|  |[\t\r\n\f]")
            exprs = [f"count(*) FILTER (WHERE regexp_matches({q(c)}, {condition}))" for c in chunk]
            ws_counts.update(zip(chunk, self.con.execute(f"SELECT {', '.join(exprs)} FROM data").fetchone()))

        for col, dtype in schema:
            miss = col_missing[col]
            miss_pct = miss / rows * 100.0
            uniq = col_unique[col]
            non_blank = rows - miss
            inv_c = max(0, col_invalid.get(col, 0) - col_sentinels.get(col, 0))
            is_num = disp_map.get(col) == "NUMBER"

            if miss_pct >= 45.0:
                items.append({
                    "id": f"high_null_{col}",
                    "severity": "CRITICAL",
                    "category": "missing",
                    "title": f"Drop high-null column '{col}' ({miss_pct:.1f}% missing)",
                    "reason": f"{miss:,} of {rows:,} rows are empty in '{col}'.",
                    "impact": f"+{round(min(18.0, miss / total_cells * 55 + 1.8), 1)}% quality",
                    "affected": miss,
                    "safe_auto": False,
                    "primary_label": "Drop Column",
                    "action_payload": {"action": "drop-column", "columns": [col]},
                    "secondary_label": "Drop Null Rows",
                    "secondary_payload": {"action": "drop-null-rows", "columns": [col]},
                })
                continue

            if uniq <= 1 and non_blank > 0:
                items.append({
                    "id": f"const_{col}",
                    "severity": "LOW",
                    "category": "schema",
                    "title": f"Drop constant column '{col}'",
                    "reason": f"'{col}' holds only 1 unique value across {non_blank:,} non-blank rows.",
                    "impact": "Cleaner schema",
                    "affected": rows,
                    "safe_auto": False,
                    "primary_label": "Drop Column",
                    "action_payload": {"action": "drop-column", "columns": [col]},
                    "secondary_label": None,
                    "secondary_payload": None,
                })

            if inv_c > 0 and is_num:
                reason_tag = col_invalid_reasons.get(col, "Invalid value")
                items.append({
                    "id": f"invalid_{col}",
                    "severity": "CRITICAL",
                    "category": "invalid",
                    "title": f"Remove {inv_c:,} invalid value(s) in '{col}' ({reason_tag})",
                    "reason": f"Detected domain/numeric violations in '{col}'.",
                    "impact": f"+{round(min(14.0, inv_c / total_cells * 90 + 1.5), 1)}% quality",
                    "affected": inv_c,
                    "safe_auto": False,
                    "primary_label": "Drop Invalid Rows",
                    "action_payload": {"action": "drop-invalid-rows", "columns": [col], "include_nulls": False},
                    "secondary_label": "Drop Column",
                    "secondary_payload": {"action": "drop-column", "columns": [col]},
                })

            if miss > 0:
                if is_num:
                    b = bounds_map.get(col)
                    if b:
                        use_med = abs(b["skew"]) >= 0.75 or b["combined_count"] > 0
                        strat = "impute-median" if use_med else "impute-mean"
                        lbl = "Median" if use_med else "Mean"
                        reason = (
                            f"Skewness is {b['skew']:+.2f} with {b['combined_count']:,} outlier(s); Median ({b['median']}) resists distortion."
                            if use_med
                            else f"Distribution is symmetric (skew {b['skew']:+.2f}); Mean ({round(b['mean'], 2)}) preserves average."
                        )
                    else:
                        strat, lbl, reason = "impute-median", "Median", f"{miss:,} missing cells in '{col}'."
                    items.append({
                        "id": f"miss_{col}",
                        "severity": "HIGH" if miss_pct >= 5.0 else "MEDIUM",
                        "category": "missing",
                        "title": f"Impute {miss:,} missing value(s) in '{col}' via {lbl}",
                        "reason": reason,
                        "impact": f"+{round(min(15.0, miss / total_cells * 55 + 0.6), 1)}% quality",
                        "affected": miss,
                        "safe_auto": False,
                        "primary_label": f"Impute {lbl}",
                        "action_payload": {"action": strat, "columns": [col]},
                        "secondary_label": "Drop Rows",
                        "secondary_payload": {"action": "drop-null-rows", "columns": [col]},
                    })
                else:
                    items.append({
                        "id": f"miss_{col}",
                        "severity": "HIGH" if miss_pct >= 5.0 else "MEDIUM",
                        "category": "missing",
                        "title": f"Impute {miss:,} missing value(s) in '{col}' via Mode",
                        "reason": f"{miss_pct:.1f}% of '{col}' is empty; Mode fills gaps without dropping rows.",
                        "impact": f"+{round(min(12.0, miss / total_cells * 55 + 0.5), 1)}% quality",
                        "affected": miss,
                        "safe_auto": False,
                        "primary_label": "Impute Mode",
                        "action_payload": {"action": "impute-mode", "columns": [col]},
                        "secondary_label": "Drop Rows",
                        "secondary_payload": {"action": "drop-null-rows", "columns": [col]},
                    })

            if is_num:
                b = bounds_map.get(col)
                if b and b["combined_count"] > 0:
                    items.append({
                        "id": f"outlier_{col}",
                        "severity": "HIGH" if b["zscore_count"] > 0 else "MEDIUM",
                        "category": "outlier",
                        "title": f"Winsorize {b['combined_count']:,} outlier(s) in '{col}'",
                        "reason": f"IQR flagged {b['iqr_count']:,} & Z-score flagged {b['zscore_count']:,} extreme values.",
                        "impact": f"+{round(min(12.0, (b['combined_count'] / max(rows * max(len(bounds_map), 1), 1)) * 140 + 0.6), 1)}% quality",
                        "affected": b["combined_count"],
                        "safe_auto": False,
                        "primary_label": "Winsorize (IQR)",
                        "action_payload": {"action": "winsorize", "method": "iqr", "columns": [col]},
                        "secondary_label": "Remove Rows",
                        "secondary_payload": {"action": "remove", "method": "iqr", "columns": [col]},
                    })

            ws_bad = ws_counts.get(col, 0)
            if ws_bad > 0:
                items.append({
                    "id": f"ws_{col}",
                    "severity": "LOW",
                    "category": "text",
                    "title": f"Trim whitespace in '{col}' ({ws_bad:,} cells)",
                    "reason": f"Leading, trailing, or repeated spaces found in '{col}'.",
                    "impact": "Consistent values",
                    "affected": ws_bad,
                    "safe_auto": False,
                    "primary_label": "Trim Spaces",
                    "action_payload": {"action": "trim", "columns": [col]},
                    "secondary_label": None,
                    "secondary_payload": None,
                })

        # Semantic changes (including fills and clipping) require explicit intent.
        for item in items:
            item["safe_auto"] = item["category"] in ("duplicate", "text")
        items.sort(key=lambda x: (sev_order.get(x["severity"], 9), -int(x.get("affected", 0))))
        counts = {
            "critical": sum(1 for x in items if x["severity"] == "CRITICAL"),
            "high": sum(1 for x in items if x["severity"] == "HIGH"),
            "medium": sum(1 for x in items if x["severity"] == "MEDIUM"),
            "low": sum(1 for x in items if x["severity"] == "LOW"),
            "total": len(items),
        }
        summary = (
            f"Your dataset is {quality_score:.1f}% clean — no remaining quality issues detected."
            if not items
            else f"Found {counts['total']} recommendation{'s' if counts['total'] != 1 else ''} across all {rows:,} rows (current quality: {quality_score:.1f}%)."
        )
        return {
            "summary": summary,
            "current_score": quality_score,
            "target_score": 100.0,
            "counts": counts,
            "items": items,
        }

    # -----------------------------------------------------------------------
    # Deterministic Server-Side Pagination, Search, Filter & Sort
    # -----------------------------------------------------------------------

    def _fetch_rows_page_unlocked(
        self,
        page: int = 1,
        page_size: int = 100,
        search: str = "",
        filter_mode: str = "all",
        sort_col: str | None = None,
        sort_dir: str = "asc",
        schema: list[tuple[str, str]] | None = None,
        bounds_map: dict[str, dict[str, Any]] | None = None,
        col_discount_max: dict[str, float] | None = None,
        z_threshold: float = 3.0,
        for_copy: bool = False,
    ) -> dict[str, Any]:
        schema = schema or self._cached_schema or self._fetch_schema()
        bounds_map = bounds_map if bounds_map is not None else self._cached_bounds
        col_names = [c for c, _ in schema]
        hints = self._inferred_hints

        page_size = max(10, min(int(page_size), 1000))
        page = max(1, int(page))

        where_clauses: list[str] = []
        if search and search.strip():
            pat = "%" + search.strip().replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%"
            concat_expr = " || ' ' || ".join(f"COALESCE(CAST({q(c)} AS VARCHAR), '')" for c in col_names)
            where_clauses.append(f"({concat_expr}) ILIKE {lit(pat)} ESCAPE '\\'")

        if filter_mode == "missing" and col_names:
            where_clauses.append("(" + " OR ".join(_blank_cond(c, dt) for c, dt in schema) + ")")
        elif filter_mode == "invalid":
            inv_conds = []
            for c, dt in schema:
                dmax = (col_discount_max or {}).get(c, 100.0)
                expr, _ = _build_invalid_expr(c, dt, dmax, inferred_type=hints.get(c, {}).get("inferred_type"))
                if expr:
                    inv_conds.append(expr)
            where_clauses.append("(" + " OR ".join(inv_conds) + ")" if inv_conds else "FALSE")
        elif filter_mode == "outliers":
            out_conds = []
            dtype_map = dict(schema)
            for c, b in bounds_map.items():
                if c not in dtype_map:
                    continue
                nx = _num_expr(c, dtype_map[c])
                ok = f"({nx} IS NOT NULL AND isfinite({nx}))"
                opts = self.highlight_options
                if opts.get("columns") and c not in opts["columns"]:
                    continue
                method = self.outlier_method if opts else "both"
                if method == "range":
                    for relation, limit in (("<", opts.get("range_min")), (">", opts.get("range_max"))):
                        if limit is not None:
                            out_conds.append(f"({ok} AND {nx} {relation} {float(limit)})")
                if method in ("iqr", "both") and b["iqr"] > 0:
                    factor = opts.get("iqr_factor") or (self._cached_profile_key or (1.5, 3))[0]
                    low, high = b["q1"] - factor*b["iqr"], b["q3"] + factor*b["iqr"]
                    out_conds.append(f"({ok} AND ({nx} < {low} OR {nx} > {high}))")
                if method in ("zscore", "both") and b["std"] > 0:
                    threshold = opts.get("z_threshold") or z_threshold
                    out_conds.append(f"({ok} AND ABS({nx} - {b['mean']}) / {b['std']} > {threshold})")
            where_clauses.append("(" + " OR ".join(out_conds) + ")" if out_conds else "FALSE")

        where_sql = f"WHERE {' AND '.join(where_clauses)}" if where_clauses else ""
        total_rows = self.row_count()
        total_matching = int(self.con.execute(f"SELECT COUNT(*) FROM data {where_sql}").fetchone()[0]) if where_clauses else total_rows
        total_pages = max(1, math.ceil(total_matching / page_size))
        page = min(page, total_pages)
        offset = (page - 1) * page_size

        rid = q(ROW_ID_COL)
        if sort_col and sort_col in col_names:
            direction = "DESC" if sort_dir.lower() == "desc" else "ASC"
            order_sql = f"ORDER BY {q(sort_col)} {direction} NULLS LAST, {rid} ASC"
        else:
            order_sql = f"ORDER BY {rid} ASC"

        sel_cols = ", ".join(f"CAST({q(c)} AS VARCHAR)" if for_copy else q(c) for c in col_names)
        raw_rows = self.con.execute(
            f"SELECT {rid}, {sel_cols} FROM data {where_sql} {order_sql} LIMIT {page_size} OFFSET {offset}"
        ).fetchall()

        inv_reasons_map: dict[str, tuple[str, str, float]] = {}
        for c, dt in schema:
            dmax = (col_discount_max or {}).get(c, 100.0)
            _, rsn = _build_invalid_expr(c, dt, dmax, inferred_type=hints.get(c, {}).get("inferred_type"))
            if rsn:
                inv_reasons_map[c] = (dt, rsn, dmax)

        preview_rows: list[dict[str, Any]] = []
        outlier_cells: dict[str, dict[str, dict[str, Any]]] = {}
        invalid_cells_map: dict[str, dict[str, str]] = {}

        for tup in raw_rows:
            rn = str(int(tup[0]))
            rec: dict[str, Any] = {"__row_num__": int(tup[0])}
            o_flags: dict[str, dict[str, Any]] = {}
            i_flags: dict[str, str] = {}

            for idx, (col, dtype) in enumerate(schema):
                raw_val = tup[idx + 1]
                rec[col] = raw_val if for_copy else _truncate_preview_val(raw_val)

                is_blank = raw_val is None or (isinstance(raw_val, str) and raw_val.strip() == "")
                if not is_blank and col in inv_reasons_map:
                    dt_s, rsn, dmax = inv_reasons_map[col]
                    is_eff_num = _is_numeric_dtype_str(dt_s) or hints.get(col, {}).get("inferred_type") == "NUMBER"
                    if is_eff_num:
                        fv = _safe_float(str(raw_val).strip() if isinstance(raw_val, str) else raw_val)
                        cl = _tokens(col)
                        if fv is None:
                            i_flags[col] = "Non-numeric / invalid"
                        elif "age" in cl and (fv < 0 or fv > 120):
                            i_flags[col] = "Age out of [0,120]"
                        elif any(k in cl for k in ("discount", "percent", "percentage", "pct")) and (fv < 0 or fv > dmax):
                            i_flags[col] = rsn
                        elif any(k in cl for k in POSITIVE_COL_KEYWORDS) and fv < 0:
                            i_flags[col] = "Negative value"
                    elif _is_text_dtype_str(dt_s):
                        if str(raw_val).strip().lower() in SENTINEL_STRINGS:
                            i_flags[col] = rsn

                opts = self.highlight_options
                selected = opts.get("columns")
                if self.highlight_outliers and not is_blank and col in bounds_map and (not selected or col in selected):
                    fv = _safe_float(str(raw_val).strip() if isinstance(raw_val, str) else raw_val)
                    b = bounds_map[col]
                    if fv is not None:
                        factor = opts.get("iqr_factor") or (self._cached_profile_key or (1.5, 3))[0]
                        is_iqr = b["iqr"] > 0 and (fv < b["q1"] - factor*b["iqr"] or fv > b["q3"] + factor*b["iqr"])
                        z_val = abs(fv - b["mean"]) / b["std"] if b["std"] > 0 else 0.0
                        is_z = bool(z_val > (opts.get("z_threshold") or z_threshold))
                        flagged = is_iqr if self.outlier_method == "iqr" else is_z if self.outlier_method == "zscore" else (is_iqr or is_z)
                        if self.outlier_method == "range":
                            lo, hi = opts.get("range_min"), opts.get("range_max")
                            flagged = (lo is not None and fv < lo) or (hi is not None and fv > hi)
                        if flagged:
                            o_flags[col] = {
                                "iqr": is_iqr,
                                "zscore": is_z,
                                "z_val": round(z_val, 2),
                                "label": "Range" if self.outlier_method == "range" else f"Z>{z_val:.1f}" if is_z else "IQR",
                            }

            preview_rows.append(rec)
            if o_flags:
                outlier_cells[rn] = o_flags
            if i_flags:
                invalid_cells_map[rn] = i_flags

        return {
            "columns": col_names,
            "revision": self.revision,
            "rows": preview_rows,
            "page": page,
            "page_size": page_size,
            "total_pages": total_pages,
            "total_matching": total_matching,
            "total_rows": total_rows,
            "shown_rows": len(preview_rows),
            "start_row": offset + 1 if preview_rows else 0,
            "end_row": offset + len(preview_rows),
            "sort_col": sort_col,
            "sort_dir": sort_dir,
            "outlier_cells": outlier_cells,
            "invalid_cells": invalid_cells_map,
        }

    def fetch_rows_page(
        self,
        page: int = 1,
        page_size: int = 100,
        search: str = "",
        filter_mode: str = "all",
        sort_col: str | None = None,
        sort_dir: str = "asc",
        for_copy: bool = False,
    ) -> dict[str, Any]:
        with self._lock:
            self.touch()
            if self._cached_profile is None:
                self.get_profile()
            return self._fetch_rows_page_unlocked(
                page=page,
                page_size=page_size,
                search=search,
                filter_mode=filter_mode,
                sort_col=sort_col,
                sort_dir=sort_dir,
                col_discount_max=self._cached_discount_max,
                z_threshold=self._cached_z_threshold,
                for_copy=for_copy,
            )

    # -----------------------------------------------------------------------
    # Key Conflict Review (Rowwise port)
    # -----------------------------------------------------------------------

    def inspect_conflicts(self, key_columns: list[str], limit_groups: int = 40) -> dict[str, Any]:
        with self._lock:
            self.touch()
            return conflicts.inspect(self, key_columns, limit_groups)

    # -----------------------------------------------------------------------
    # Core Action Planner & Executor (supports Dry-Run Preview & Commit!)
    # -----------------------------------------------------------------------

    def _compute_detect_types_map(self) -> tuple[dict[str, str], list[str]]:
        schema = self._fetch_schema()
        hints = self._inferred_hints or self._infer_column_hints(schema)
        cast_map: dict[str, str] = {}
        notes: list[str] = []
        for col, dt in schema:
            h = hints.get(col, {})
            if h.get("has_leading_zeros"):
                notes.append(f"Skipped '{col}': preserved leading zeros (e.g. '{h.get('leading_zero_example')}').")
            elif _is_text_dtype_str(dt) and h.get("suggested_cast"):
                cast_map[col] = str(h["suggested_cast"])
        dates = [col for col, kind in cast_map.items() if kind == "date"]
        if dates:
            checks = ", ".join(f"bool_or(contains({q(c)}, ':'))" for c in dates)
            for col, timed in zip(dates, self.con.execute(f"SELECT {checks} FROM data").fetchone()):
                if timed:
                    cast_map[col] = "timestamp"
        return cast_map, notes

    def _execute_action(
        self,
        params: dict[str, Any],
        target_table: str = "data",
        dry_run: bool = False,
        push_snap: bool = True,
    ) -> dict[str, Any]:
        action = str(params.get("action", "")).strip().lower()
        columns = params.get("columns") or None
        schema = self._fetch_schema()
        col_types = dict(schema)
        all_cols = [c for c, _ in schema]
        rid = q(ROW_ID_COL)
        hints = self._inferred_hints or (self._infer_column_hints(schema) if all_cols else {})

        def resolve(predicate=None) -> list[str]:
            sel = [c for c in columns if c in col_types] if columns else list(all_cols)
            if predicate:
                sel = [c for c in sel if predicate(c, col_types[c])]
            return sel

        def is_num_pred(c: str, dt: str) -> bool:
            return _is_numeric_dtype_str(dt) or hints.get(c, {}).get("inferred_type") == "NUMBER"

        def is_text_pred(_c: str, dt: str) -> bool:
            return _is_text_dtype_str(dt)

        def is_cat_or_text_pred(c: str, dt: str) -> bool:
            return _is_text_dtype_str(dt) and hints.get(c, {}).get("inferred_type") not in ("NUMBER", "DATE")

        if action == "apply-suggestions":
            # One plan for preview, commit, workflow replay and preview downloads.
            # Deduplicate original tuples first. Never merge records after trimming.
            profile = self.get_profile()
            dup = profile["duplicate_rows"]
            trim = set(params["trim_columns"]) if "trim_columns" in params else {
                c for item in profile["suggestions"]["items"]
                if item["safe_auto"] and item["action_payload"]["action"] == "trim"
                for c in item["action_payload"]["columns"]
            }
            if not trim <= set(all_cols):
                raise ValueError("Missing columns for whitespace cleanup.")
            params["trim_columns"] = sorted(trim)
            if not dup and not trim:
                return {"affected": 0, "summary": "No automatic safe fixes remaining."}
            selection = [rid]
            for c in all_cols:
                qc = q(c)
                if c in trim and _is_text_dtype_str(col_types[c]):
                    selection.append(f"{_trim_sql(qc)} AS {qc}")
                else:
                    selection.append(qc)
            sql = f"SELECT {', '.join(selection)} FROM data"
            if dup:
                sql += f" QUALIFY row_number() OVER (PARTITION BY {', '.join(map(q, all_cols))} ORDER BY {rid}) = 1"
            if not dry_run and push_snap:
                self.push_snapshot()
            self._replace_table_with_query(sql, target_table=target_table)
            return {"affected": dup + len(trim), "resolved_delta": dup + len(trim),
                    "summary": f"Remove {dup} exact duplicate(s) and normalize whitespace in {len(trim)} column(s)"}

        if action == "toggle-highlight":
            new_state = not self.highlight_outliers
            method = params.get("method", "iqr")
            if method == "range" and params.get("range_min") is None and params.get("range_max") is None:
                raise ValueError("Provide minimum or maximum for range highlighting.")
            if not dry_run:
                opts = {k: params.get(k) for k in ("columns","method","iqr_factor","z_threshold","range_min","range_max")}
                if method == "range" and opts["range_min"] is not None and opts["range_max"] is not None and opts["range_min"] > opts["range_max"]:
                    raise ValueError("Range min cannot exceed range max.")
                if opts != self.highlight_options and (self.highlight_options or columns or method != "iqr" or opts["iqr_factor"] not in (None, 1.5)):
                    new_state = True
                self.highlight_options = opts
                self.highlight_outliers = new_state
                if self._cached_profile is not None:
                    self._cached_profile = dict(self._cached_profile)
                m = str(params.get("method", "")).lower()
                if m in ("iqr", "zscore", "both", "range"):
                    self.outlier_method = m
                if self._cached_profile is not None:
                    self._cached_profile["preview"] = self._fetch_rows_page_unlocked(
                        col_discount_max=self._cached_discount_max, z_threshold=self._cached_z_threshold)
            return {"affected": 0, "summary": f"Outlier highlighting {'enabled' if new_state else 'disabled'}", "resolved_delta": 0, "mutates_table": False}

        if action in ("highlight", "outlier-highlight"):
            if not dry_run:
                self.highlight_outliers = not self.highlight_outliers if params.get("toggle") else True
                m = str(params.get("method", self.outlier_method or "iqr")).lower()
                self.outlier_method = m if m in ("iqr", "zscore", "both") else "iqr"
            return {"affected": 0, "summary": f"Outlier highlighting {'enabled' if self.highlight_outliers else 'disabled'}", "resolved_delta": 0, "mutates_table": False}

        # 1. Deduplicate (exact or key-based with blank-key skip)
        if action in ("deduplicate", "drop-duplicates"):
            before = self.row_count()
            sub = resolve()
            if not sub or (columns and len(sub) != len(columns)):
                raise ValueError("Select valid key columns.")
            part = ", ".join(q(c) for c in sub)
            skip = ""
            if columns:
                if len(set(sub)) != len(sub):
                    raise ValueError("Select each key column only once.")
                # Workflows and scripts must not use keep-first to resolve conflicts.
                others = [q(c) for c in all_cols if c not in sub]
                valid = " AND ".join(_nonblank_cond(c, col_types[c]) for c in sub)
                if others and self.con.execute(
                    f"SELECT 1 FROM data WHERE {valid} GROUP BY {part} "
                    f"HAVING count(DISTINCT row({', '.join(others)})) > 1 LIMIT 1"
                ).fetchone():
                    raise ValueError("Conflicting records share this key. Review conflicts before deduplicating.")
                skip = " OR ".join(_blank_cond(c, col_types[c]) for c in sub) + " OR "
            sql = f"SELECT * FROM data QUALIFY {skip}ROW_NUMBER() OVER (PARTITION BY {part} ORDER BY {rid}) = 1"

            if dry_run:
                self._replace_table_with_query(sql, target_table=target_table)
                after = self.row_count(target_table)
                removed = before - after
                return {"affected": removed, "summary": f"Would remove {removed:,} duplicate row(s)" if removed else "No duplicate rows found", "resolved_delta": 1 if removed else 0}

            self.con.execute(f"CREATE TEMP TABLE _dedup_chk AS {sql}")
            after = self.row_count("_dedup_chk")
            removed = before - after
            if removed <= 0:
                self.con.execute("DROP TABLE IF EXISTS _dedup_chk")
                return {"affected": 0, "summary": "No duplicate rows found", "resolved_delta": 0}
            if push_snap:
                self.push_snapshot()
            self._capture_changes("_dedup_chk")
            self.con.execute("DROP TABLE data")
            self.con.execute("CREATE TABLE data AS SELECT * FROM _dedup_chk")
            self.con.execute("DROP TABLE IF EXISTS _dedup_chk")
            self._invalidate_cache()
            return {"affected": removed, "summary": f"Removed {removed:,} duplicate row(s)", "resolved_delta": 1, "already_pushed": push_snap}

        # 2. Resolve Key Conflicts
        if action == "resolve-conflicts":
            keys = params.get("key_columns") or columns or []
            drop_ids = conflicts.resolve(self, params, keys)
            if not drop_ids:
                return {"affected": 0, "summary": "No conflicting rows to remove", "resolved_delta": 0}
            id_list = ", ".join(str(x) for x in drop_ids)
            sql = f"SELECT * FROM data WHERE {rid} NOT IN ({id_list})"
            if not dry_run and push_snap:
                self.push_snapshot()
            self._replace_table_with_query(sql, target_table=target_table)
            return {"affected": len(drop_ids), "summary": f"Resolved {len(params['choices'])} conflict group(s), removed {len(drop_ids):,} row(s)", "resolved_delta": len(drop_ids), "already_pushed": not dry_run}

        # 3. Drop column(s)
        if action in ("drop-column", "drop-columns"):
            target = resolve()
            if not target:
                return {"affected": 0, "summary": "No matching column selected", "resolved_delta": 0}
            if len(target) >= len(all_cols):
                raise ValueError("Cannot drop every column in the dataset.")
            keep = [rid] + [q(c) for c in all_cols if c not in target]
            if not dry_run and push_snap:
                self.push_snapshot()
            self._replace_table_with_query(f"SELECT {', '.join(keep)} FROM data", target_table=target_table)
            return {"affected": len(target), "summary": f"Dropped column(s): {', '.join(repr(c) for c in target[:3])}", "resolved_delta": len(target), "already_pushed": not dry_run}

        # 4. Drop high-null columns
        if action in ("drop-null-columns", "drop-high-null-columns"):
            thr = float(params.get("null_threshold", 40.0))
            rows = self.row_count()
            if rows == 0:
                return {"affected": 0, "summary": "Dataset is empty", "resolved_delta": 0}
            prof = self.get_profile()
            to_drop = [c["name"] for c in prof["columns"] if c["missing_pct"] >= thr]
            if not to_drop:
                return {"affected": 0, "summary": f"No columns have ≥{thr:.0f}% missing values", "resolved_delta": 0}
            if len(to_drop) >= len(all_cols):
                raise ValueError("All columns exceed the threshold — aborting drop.")
            keep = [rid] + [q(c) for c in all_cols if c not in to_drop]
            if not dry_run and push_snap:
                self.push_snapshot()
            self._replace_table_with_query(f"SELECT {', '.join(keep)} FROM data", target_table=target_table)
            return {"affected": len(to_drop), "summary": f"Dropped {len(to_drop)} high-null column(s)", "resolved_delta": len(to_drop), "already_pushed": not dry_run}

        # 5. Drop null rows (with pre-check!)
        if action in ("drop", "drop-null-rows"):
            target = resolve()
            if not target:
                return {"affected": 0, "summary": "No matching columns selected", "resolved_delta": 0}
            cond = " OR ".join(_blank_cond(c, col_types[c]) for c in target)
            if self._cached_profile is not None and not columns:
                matched = self._cached_profile["missing_rows"]
            else:
                matched = int(self.con.execute(f"SELECT COUNT(*) FROM data WHERE ({cond})").fetchone()[0] or 0)
            if matched == 0:
                return {"affected": 0, "summary": "No rows with missing values found", "resolved_delta": 0}
            if not dry_run and push_snap:
                self.push_snapshot()
            self._replace_table_with_query(f"SELECT * FROM data WHERE NOT ({cond})", target_table=target_table)
            return {"affected": matched, "summary": f"Dropped {matched:,} row(s) with missing values", "resolved_delta": matched, "already_pushed": not dry_run}

        # 6. Drop invalid rows (with pre-check!)
        if action in ("drop-invalid-rows", "drop-invalid"):
            target = resolve()
            if not target:
                return {"affected": 0, "summary": "No matching columns selected", "resolved_delta": 0}
            include_nulls = bool(params.get("include_nulls", True))
            conds = []
            for c in target:
                dt = col_types[c]
                eff_num = is_num_pred(c, dt)
                dmax = self._discount_max(c, dt) if eff_num and any(k in _tokens(c) for k in ("discount", "percent", "percentage", "pct")) else 100.0
                expr, _ = _build_invalid_expr(c, dt, dmax, inferred_type=hints.get(c, {}).get("inferred_type"))
                if expr:
                    conds.append(expr)
                if include_nulls:
                    conds.append(_blank_cond(c, dt))
            if not conds:
                return {"affected": 0, "summary": "No invalid rows found", "resolved_delta": 0}
            full_cond = " OR ".join(conds)
            matched = int(self.con.execute(f"SELECT COUNT(*) FROM data WHERE ({full_cond})").fetchone()[0] or 0)
            if matched == 0:
                return {"affected": 0, "summary": "No invalid rows found", "resolved_delta": 0}
            if not dry_run and push_snap:
                self.push_snapshot()
            self._replace_table_with_query(f"SELECT * FROM data WHERE NOT ({full_cond})", target_table=target_table)
            lbl = "null or invalid" if include_nulls else "invalid"
            return {"affected": matched, "summary": f"Dropped {matched:,} row(s) with {lbl} values", "resolved_delta": matched, "already_pushed": not dry_run}

        # 7. Clean placeholder sentinels -> NULL
        if action == "clean-sentinels":
            target = resolve(is_text_pred)
            if not target:
                return {"affected": 0, "summary": "No text columns to clean", "resolved_delta": 0}
            cnt_exprs = [
                f"SUM(CASE WHEN {q(c)} IS NOT NULL AND TRIM(CAST({q(c)} AS VARCHAR)) != '' AND LOWER(TRIM(CAST({q(c)} AS VARCHAR))) IN ({_SENTINEL_SQL_LIST}) THEN 1 ELSE 0 END)"
                for c in target
            ]
            res = self.con.execute(f"SELECT {', '.join(cnt_exprs)} FROM data").fetchone()
            affected = sum(int(x or 0) for x in res)
            if affected == 0:
                return {"affected": 0, "summary": "No placeholder strings found", "resolved_delta": 0}
            sel_parts = [rid]
            for c in all_cols:
                qc = q(c)
                if c in target:
                    sel_parts.append(
                        f"CASE WHEN {qc} IS NOT NULL AND TRIM(CAST({qc} AS VARCHAR)) != '' AND LOWER(TRIM(CAST({qc} AS VARCHAR))) IN ({_SENTINEL_SQL_LIST}) THEN NULL ELSE {qc} END AS {qc}"
                    )
                else:
                    sel_parts.append(qc)
            if not dry_run and push_snap:
                self.push_snapshot()
            self._replace_table_with_query(f"SELECT {', '.join(sel_parts)} FROM data", target_table=target_table)
            return {"affected": affected, "summary": f"Converted {affected:,} placeholder string(s) to NULL", "resolved_delta": affected, "already_pushed": not dry_run}

        # 8. Share fill and survivor semantics with the per-column editor.
        if action in ("impute-mean", "impute-median", "impute-mode", "impute-constant", "column-rules"):
            from .column_rules import plan_columns

            if action == "column-rules":
                rules_map = params.get("column_rules") or {}
            else:
                mode = action.removeprefix("impute-")
                target = resolve(is_num_pred if mode in ("mean", "median") else None)
                rules_map = {
                    c: {"missing": "custom" if mode == "constant" else mode,
                        "custom_value": params.get("constant_value")}
                    for c in target
                }
            if not rules_map:
                return {"affected": 0, "summary": "No column rules to apply", "resolved_delta": 0}
            sql, filled = plan_columns(self.con, schema, rules_map)
            if action == "column-rules":
                summary = f"Applied per-column rules across {len(rules_map)} column(s)"
                affected = max(1, filled)
            else:
                if not filled:
                    return {"affected": 0, "summary": "No missing cells matched the selected method/columns", "resolved_delta": 0}
                summary = f"Imputed {filled:,} missing cell(s) via {mode.title()}"
                affected = filled
            if not dry_run and push_snap:
                self.push_snapshot()
            self._replace_table_with_query(sql, target_table=target_table)
            return {"affected": affected, "summary": summary, "resolved_delta": filled}

        # 9. Outlier remove / winsorize (IQR, Z-score, Both, Range)
        if action in ("remove", "winsorize", "outlier-remove", "outlier-winsorize"):
            o_act = action.replace("outlier-", "")
            method = str(params.get("method", "iqr")).lower()
            iqr_f = float(params.get("iqr_factor", 1.5))
            z_t = float(params.get("z_threshold", 3.0))
            r_min = _safe_float(params.get("range_min"))
            r_max = _safe_float(params.get("range_max"))
            if method not in ("range", "both", "iqr", "zscore"):
                raise ValueError("Unknown outlier method.")
            if not (math.isfinite(iqr_f) and math.isfinite(z_t) and iqr_f > 0 and z_t > 0):
                raise ValueError("Outlier thresholds must be positive and finite.")
            if method == "range" and any(params.get(k) is not None and v is None
                                         for k, v in (("range_min", r_min), ("range_max", r_max))):
                raise ValueError("Range limits must be finite numbers.")
            target = resolve(is_num_pred)
            if not target:
                return {"affected": 0, "summary": "No numeric columns available", "resolved_delta": 0}
            if method == "range" and r_min is None and r_max is None:
                raise ValueError("Provide a minimum and/or maximum value for Range outlier handling.")
            if method == "range" and r_min is not None and r_max is not None and r_min > r_max:
                raise ValueError("Range min cannot exceed range max.")

            bounds = {} if method == "range" else self.get_profile(iqr_factor=iqr_f, z_threshold=z_t)["outliers"]["bounds"]

            if o_act == "remove":
                conds = []
                for c in target:
                    nx = _num_expr(c, col_types[c])
                    ok = f"({nx} IS NOT NULL AND isfinite({nx}))"
                    if method == "range":
                        rparts = []
                        if r_min is not None:
                            rparts.append(f"{nx} < {r_min}")
                        if r_max is not None:
                            rparts.append(f"{nx} > {r_max}")
                        if rparts:
                            conds.append(f"({ok} AND ({' OR '.join(rparts)}))")
                    else:
                        b = bounds.get(c)
                        if not b:
                            continue
                        sub = []
                        if method in ("iqr", "both") and b["iqr"] > 0:
                            sub.append(f"({nx} < {b['low']} OR {nx} > {b['high']})")
                        if method in ("zscore", "both") and b["std"] > 0:
                            sub.append(f"(ABS({nx} - {b['mean']}) / {b['std']} > {z_t})")
                        if sub:
                            conds.append(f"({ok} AND ({' OR '.join(sub)}))")
                if not conds:
                    return {"affected": 0, "summary": f"No {method.upper()} outliers found", "resolved_delta": 0}
                full_cond = " OR ".join(conds)
                matched = int(self.con.execute(f"SELECT COUNT(*) FROM data WHERE ({full_cond})").fetchone()[0] or 0)
                if matched == 0:
                    return {"affected": 0, "summary": f"No {method.upper()} outliers found", "resolved_delta": 0}
                if not dry_run and push_snap:
                    self.push_snapshot()
                self._replace_table_with_query(f"SELECT * FROM data WHERE NOT ({full_cond})", target_table=target_table)
                return {"affected": matched, "summary": f"Removed {matched:,} outlier row(s) via {method.upper()}", "resolved_delta": matched, "already_pushed": not dry_run}

            # Winsorize
            affected = 0
            sel_parts = [rid]
            for c in all_cols:
                qc = q(c)
                dt = col_types[c]
                if c not in target:
                    sel_parts.append(qc)
                    continue
                nx = _num_expr(c, dt)
                ok = f"({nx} IS NOT NULL AND isfinite({nx}))"
                lo, hi = None, None
                if method == "range":
                    lo, hi = r_min, r_max
                else:
                    b = bounds.get(c)
                    if b:
                        if method in ("iqr", "both") and b["iqr"] > 0:
                            lo, hi = b["low"], b["high"]
                        if method in ("zscore", "both") and b["std"] > 0:
                            z_lo, z_hi = b["mean"] - z_t * b["std"], b["mean"] + z_t * b["std"]
                            lo = max(lo, z_lo) if lo is not None else z_lo
                            hi = min(hi, z_hi) if hi is not None else z_hi
                            if lo > hi:
                                raise ValueError(f"IQR and Z-score bounds for '{c}' do not overlap.")
                if lo is None and hi is None:
                    sel_parts.append(qc)
                    continue

                clamp_parts = []
                if lo is not None:
                    clamp_parts.append(f"{nx} < {lo}")
                if hi is not None:
                    clamp_parts.append(f"{nx} > {hi}")
                cnt = int(self.con.execute(f"SELECT COUNT(*) FROM data WHERE {ok} AND ({' OR '.join(clamp_parts)})").fetchone()[0] or 0)
                if cnt > 0:
                    affected += cnt
                    cases = []
                    if lo is not None:
                        cases.append(f"WHEN {ok} AND {nx} < {lo} THEN {lit(str(lo)) if _is_text_dtype_str(dt) else lo}")
                    if hi is not None:
                        cases.append(f"WHEN {ok} AND {nx} > {hi} THEN {lit(str(hi)) if _is_text_dtype_str(dt) else hi}")
                    sel_parts.append(f"CASE {' '.join(cases)} ELSE {qc} END AS {qc}")
                else:
                    sel_parts.append(qc)

            if affected == 0:
                return {"affected": 0, "summary": f"No {method.upper()} outliers to winsorize", "resolved_delta": 0}
            if not dry_run and push_snap:
                self.push_snapshot()
            self._replace_table_with_query(f"SELECT {', '.join(sel_parts)} FROM data", target_table=target_table)
            return {"affected": affected, "summary": f"Winsorized {affected:,} outlier value(s) via {method.upper()}", "resolved_delta": affected, "already_pushed": not dry_run}

        # 10. Feature scaling (finite-safe!)
        if action in ("minmax", "zscore", "scale-minmax", "scale-zscore"):
            s_method = action.replace("scale-", "")
            target = resolve(is_num_pred)
            if not target:
                return {"affected": 0, "summary": "No numeric columns selected", "resolved_delta": 0}
            sel_parts = [rid]
            scaled_cols = 0
            for c in all_cols:
                qc = q(c)
                dt = col_types[c]
                if c in target:
                    nx = _num_expr(c, dt)
                    ok = f"({nx} IS NOT NULL AND isfinite({nx}))"
                    r = self.con.execute(
                        f"SELECT MIN({nx}), MAX({nx}), AVG({nx}), STDDEV_POP({nx}) FROM data WHERE {ok}"
                    ).fetchone()
                    cmin, cmax, mean, std = [_safe_float(x) for x in r]
                    if cmin is None or cmax is None or mean is None:
                        sel_parts.append(qc)
                        continue
                    scaled_cols += 1
                    if s_method == "minmax":
                        denom = (cmax - cmin) if (cmax - cmin) != 0 else 1.0
                        expr = f"ROUND(({nx} - {cmin}) / {denom}, 4)"
                    else:
                        denom = std if (std and std != 0) else 1.0
                        expr = f"ROUND(({nx} - {mean}) / {denom}, 4)"
                    if _is_text_dtype_str(dt):
                        expr = f"CAST({expr} AS VARCHAR)"
                    sel_parts.append(f"CASE WHEN {ok} THEN {expr} ELSE {qc} END AS {qc}")
                else:
                    sel_parts.append(qc)
            if scaled_cols == 0:
                return {"affected": 0, "summary": "No finite numeric values to scale", "resolved_delta": 0}
            if not dry_run and push_snap:
                self.push_snapshot()
            self._replace_table_with_query(f"SELECT {', '.join(sel_parts)} FROM data", target_table=target_table)
            lbl = "Min-Max [0,1]" if s_method == "minmax" else "Z-Score"
            return {"affected": scaled_cols, "summary": f"Applied {lbl} scaling to {scaled_cols} column(s)", "resolved_delta": 0, "already_pushed": not dry_run}

        # 11. One-hot encoding (Rowwise <=15 guardrail + collision safety)
        if action in ("one-hot-encode", "onehot", "ohe"):
            target = resolve(is_cat_or_text_pred)
            if not columns:
                target = [
                    c for c in target
                    if 2 <= int(self.con.execute(f"SELECT COUNT(DISTINCT {q(c)}) FROM data WHERE {_nonblank_cond(c, col_types[c])}").fetchone()[0]) <= 15
                ][:2]
            else:
                for c in target:
                    u = int(self.con.execute(f"SELECT COUNT(DISTINCT {q(c)}) FROM data WHERE {_nonblank_cond(c, col_types[c])}").fetchone()[0])
                    if u > 15:
                        raise ValueError(f"Column '{c}' has {u:,} categories; One-Hot Encoding allows at most 15.")
            if not target:
                return {"affected": 0, "summary": "Select a categorical column (2–15 unique values)", "resolved_delta": 0}

            existing_names = {c.casefold() for c in all_cols if c not in target} | {ROW_ID_COL.casefold(), "__row_num__"}
            sel_parts = [rid]
            added = 0
            for c in all_cols:
                qc = q(c)
                if c in target:
                    cats = self.con.execute(
                        f"SELECT DISTINCT CAST({qc} AS VARCHAR) FROM data WHERE {_nonblank_cond(c, col_types[c])} ORDER BY 1 LIMIT 15"
                    ).fetchall()
                    if not cats:
                        sel_parts.append(qc)
                    for cat_row in cats:
                        cv = str(cat_row[0])
                        base = f"{c}_{cv}".replace('"', "")
                        new_col = base
                        suf = 2
                        while new_col.casefold() in existing_names:
                            new_col = f"{base}_{suf}"
                            suf += 1
                        existing_names.add(new_col.casefold())
                        sel_parts.append(f"CASE WHEN CAST({qc} AS VARCHAR) = {lit(cv)} THEN 1 ELSE 0 END AS {q(new_col)}")
                        added += 1
                else:
                    sel_parts.append(qc)
            if added == 0:
                return {"affected": 0, "summary": "No categories found to encode", "resolved_delta": 0}
            if not dry_run and push_snap:
                self.push_snapshot()
            self._replace_table_with_query(f"SELECT {', '.join(sel_parts)} FROM data", target_table=target_table)
            return {"affected": added, "summary": f"One-hot encoded {', '.join(repr(c) for c in target)} into {added} binary column(s)", "resolved_delta": 0, "already_pushed": not dry_run}

        # 12. Text standardization
        if action in ("trim", "text-trim", "case", "text-case", "regex", "text-regex"):
            op = action.replace("text-", "")
            target = resolve(is_text_pred)
            if not target:
                return {"affected": 0, "summary": "No text columns available", "resolved_delta": 0}
            case_mode = str(params.get("case_mode", "lower")).lower()
            pat = _validate_regex(params.get("regex_pattern")) if op == "regex" else ""
            rep = str(params.get("regex_replace") or "")
            sel_parts = [rid]
            edits = {}
            for c in all_cols:
                qc = q(c)
                if c in target:
                    if op == "trim":
                        expr = _trim_sql(qc)
                    elif op == "case":
                        if case_mode == "upper":
                            expr = f"UPPER(CAST({qc} AS VARCHAR))"
                        elif case_mode == "title":
                            expr = f"LIST_AGGREGATE(LIST_TRANSFORM(STRING_SPLIT(LOWER(CAST({qc} AS VARCHAR)), ' '), lambda w: CASE WHEN LENGTH(w) > 0 THEN UPPER(w[1]) || w[2:] ELSE '' END), 'string_agg', ' ')"
                        else:
                            expr = f"LOWER(CAST({qc} AS VARCHAR))"
                    else:
                        expr = f"REGEXP_REPLACE(CAST({qc} AS VARCHAR), {lit(pat)}, {lit(rep)}, 'g')"
                    edits[c] = expr
                    sel_parts.append(f"{expr} AS {qc}")
                else:
                    sel_parts.append(qc)
            checks = [f"count(*) FILTER (WHERE {q(c)} IS DISTINCT FROM {expr})" for c, expr in edits.items()]
            affected = sum(self.con.execute(f"SELECT {', '.join(checks)} FROM data").fetchone())
            if dry_run and target_table == "_preview_next" and affected:
                # A text-only edit preserves every row. Comparing expressions directly
                # avoids writing the whole table and joining it to itself twice.
                fields = ", ".join(f"{q(c)}, {expr}" for c, expr in edits.items())
                changed = " OR ".join(f"({q(c)} IS DISTINCT FROM {expr})" for c, expr in edits.items())
                samples = self.con.execute(
                    f"SELECT {rid}, {fields} FROM data WHERE {changed} ORDER BY {rid} LIMIT 25"
                ).fetchall()
                diffs = []
                for row in samples:
                    changes = {c: {"before": _truncate_preview_val(row[i*2+1], 120),
                                   "after": _truncate_preview_val(row[i*2+2], 120)}
                               for i, c in enumerate(edits) if row[i*2+1] != row[i*2+2]}
                    diffs.append({"__row_num__": row[0], "removed": False, "changes": changes})
                query = f"(SELECT {', '.join(sel_parts)} FROM data)"
                return {"affected": affected, "summary": f"Standardize text via {op} ({affected:,} cells)",
                        "inline_diffs": diffs, "warnings": self._scan_formula_risks(query, schema)}
            if affected == 0:
                return {"affected": 0, "summary": f"No text cells changed ({op})", "resolved_delta": 0}
            if not dry_run and push_snap:
                self.push_snapshot()
            self._replace_table_with_query(f"SELECT {', '.join(sel_parts)} FROM data", target_table=target_table)
            return {"affected": affected, "summary": f"Standardized text via {op} ({affected:,} cells updated)", "resolved_delta": affected, "already_pushed": not dry_run}

        # 13. Explicit casts, numeric cleanup and automatic detection share full-column checks.
        if action in ("fix-numeric-text", "cast-type", "cast", "detect-types"):
            from .column_rules import plan_casts

            detect = action == "detect-types"
            cleanup = action == "fix-numeric-text"
            if detect:
                cast_map, notes = self._compute_detect_types_map()
            else:
                target = resolve() if columns else []
                if not target:
                    raise ValueError("Select at least one column first.")
                kind = "float" if cleanup else str(params.get("target_type", "string")).lower()
                native = {"int": "BIGINT", "float": "DOUBLE", "string": "VARCHAR",
                          "category": "VARCHAR", "bool": "BOOLEAN", "date": "DATE", "timestamp": "TIMESTAMP"}
                cast_map = {c: kind for c in target if cleanup or col_types[c] != native.get(kind)}
                if not cast_map:
                    return {"affected": 0, "summary": "Selected columns already have the requested type.", "resolved_delta": 0}
                notes = [f"Casting '{c}' removes leading zeros." for c in target
                         if not cleanup and kind in ("int", "float") and hints.get(c, {}).get("has_leading_zeros")]
            casts, warnings = plan_casts(self.con, cast_map, detect=detect, cleanup=cleanup)
            notes.extend(warnings)
            if not casts:
                return {"affected": 0, "summary": "No raw-text columns ready to cast safely", "resolved_delta": 0, "type_warnings": notes}
            sel_parts = [rid] + [f"{casts[c]} AS {q(c)}" if c in casts else q(c) for c in all_cols]
            if not dry_run:
                if detect:
                    params["cast_map"] = {c: cast_map[c] for c in casts}
                if push_snap:
                    self.push_snapshot()
            self._replace_table_with_query(f"SELECT {', '.join(sel_parts)} FROM data", target_table=target_table)
            summary = "Cleaned numeric text" if cleanup else "Cast"
            return {
                "affected": len(casts),
                "summary": f"{summary} in {len(casts)} column(s): {', '.join(list(casts)[:4])}",
                "resolved_delta": len(casts) if detect else 0,
                "type_warnings": notes,
            }

        # 16. Conditional & Bounds Validation (Rowwise port)
        if action == "validate-rules":
            rules: list[dict[str, Any]] = params.get("rules") or []
            if not rules:
                return {"affected": 0, "summary": "No validation rules provided", "resolved_delta": 0}
            findings: list[dict[str, Any]] = []
            drop_conds: list[str] = []
            blank_map: dict[str, list[str]] = {}
            total_violations = 0
            flag_conds = []
            enforced = 0

            for idx, r in enumerate(rules):
                kind = str(r.get("kind", "bounds")).lower()
                mode = str(r.get("mode", "flag")).lower()
                if kind not in ("bounds", "requires") or mode not in ("flag", "drop", "blank"):
                    raise ValueError("Invalid validation rule or mode.")
                cond = None
                target_col = None
                desc = ""

                if kind == "requires":
                    if mode == "blank":
                        raise ValueError("Required fields are already missing. Choose Flag or Drop.")
                    wc = r.get("when_col")
                    tc = r.get("then_col")
                    wop = str(r.get("when_op", "nonblank")).lower()
                    wval = str(r.get("when_val", ""))
                    if wc not in col_types or tc not in col_types or wop not in ("nonblank", "equals"):
                        raise ValueError("Check conditional columns and comparison.")
                    target_col = tc
                    w_cond = (
                        f"LOWER(TRIM(CAST({q(wc)} AS VARCHAR))) = {lit(wval.strip().lower())}"
                        if wop == "equals"
                        else _nonblank_cond(wc, col_types[wc])
                    )
                    cond = f"(COALESCE({w_cond}, FALSE) AND {_blank_cond(tc, col_types[tc])})"
                    desc = f"IF {wc} {'=' + repr(wval) if wop == 'equals' else 'non-blank'} THEN {tc} required"
                elif kind == "bounds":
                    bc = r.get("col")
                    if bc not in col_types:
                        raise ValueError("Choose an existing column for bounds validation.")
                    target_col = bc
                    bmin = _safe_float(r.get("min_val"))
                    bmax = _safe_float(r.get("max_val"))
                    if any(r.get(k) not in (None, "") and v is None for k, v in (("min_val", bmin), ("max_val", bmax))):
                        raise ValueError("Validation bounds must be finite numbers.")
                    if bmin is not None and bmax is not None and bmin > bmax:
                        raise ValueError("Minimum cannot exceed maximum.")
                    nx = _num_expr(bc, col_types[bc])
                    bparts = []
                    if bmin is not None:
                        bparts.append(f"{nx} < {bmin}")
                    if bmax is not None:
                        bparts.append(f"{nx} > {bmax}")
                    if not bparts:
                        raise ValueError("Enter a minimum or a maximum.")
                    cond = f"({_nonblank_cond(bc, col_types[bc])} AND ({nx} IS NULL OR NOT isfinite({nx}) OR {' OR '.join(bparts)}))"
                    desc = f"{bc} within [{bmin if bmin is not None else '-∞'}, {bmax if bmax is not None else '+∞'}]"

                if not cond:
                    continue
                cnt = int(self.con.execute(f"SELECT COUNT(*) FROM data WHERE {cond}").fetchone()[0] or 0)
                total_violations += cnt
                findings.append({"rule_index": idx, "description": desc, "mode": mode, "violations": cnt})
                if cnt > 0:
                    if mode == "flag":
                        flag_conds.append(cond)
                    else:
                        enforced += cnt
                    if mode == "drop":
                        drop_conds.append(cond)
                    elif mode == "blank" and target_col:
                        blank_map.setdefault(target_col, []).append(cond)

            if not drop_conds and not blank_map:
                if not dry_run:
                    if push_snap:
                        self.push_snapshot()
                    self.validation_findings = findings
                    self.revision += 1
                    count = self.row_count()
                    ids = self.con.execute(
                        f"SELECT {rid} FROM data WHERE {' OR '.join(flag_conds)} ORDER BY {rid} LIMIT 501"
                    ).fetchall() if flag_conds else []
                    self._pending_audit = {
                        "rows_before": count, "rows_after": count, "truncated": len(ids) > 500,
                        "row_changes": [{"original_row": i, "reason": "flagged", "removed": False}
                                        for i, in ids[:500]],
                    }
                return {
                    "journaled": not dry_run,
                    "affected": total_violations,
                    "summary": f"Validation checked {len(rules)} rule(s): {total_violations:,} violation(s) flagged",
                    "resolved_delta": 0,
                    "findings": findings,
                    "mutates_table": False,
                }

            sel_parts = [rid]
            for c in all_cols:
                qc = q(c)
                if c in blank_map:
                    bcond = " OR ".join(blank_map[c])
                    sel_parts.append(f"CASE WHEN ({bcond}) THEN NULL ELSE {qc} END AS {qc}")
                else:
                    sel_parts.append(qc)
            where_sql = f" WHERE NOT ({' OR '.join(drop_conds)})" if drop_conds else ""
            if not dry_run and push_snap:
                self.push_snapshot()
            self._replace_table_with_query(f"SELECT {', '.join(sel_parts)} FROM data{where_sql}", target_table=target_table)
            if not dry_run:
                self.validation_findings = findings
            return {
                "affected": total_violations,
                "summary": f"Validated {len(rules)} rule(s), enforced {enforced:,} violation(s)",
                "resolved_delta": enforced,
                "findings": findings,
                "already_pushed": not dry_run,
            }

        raise ValueError(f"Unknown cleaning action: '{action}'")

    def apply_action(self, params: dict[str, Any], record_journal: bool = True, push_snap: bool = True) -> dict[str, Any]:
        with self._lock:
            self.touch()
            with self.atomic() if push_snap else nullcontext():
                self._pending_audit = None
                self._current_action = str(params.get("action", "")).strip().lower()
                before_cols = [name for name, _ in self._fetch_schema()]
                meta = self._execute_action(params, target_table="data", dry_run=False, push_snap=push_snap)
                if record_journal and (meta.get("journaled") or
                                       (meta.get("mutates_table", True) and meta.get("affected", 0) > 0)):
                    entry = copy.deepcopy(params)
                    entry.pop("expected_revision", None)
                    self.action_journal.append(entry)
                    audit = self._pending_audit or {}
                    affected_cols = entry.get("columns") or entry.get("key_columns") or []
                    audit["columns"] = [f"Column {i}" for i, c in enumerate(before_cols, 1) if c in affected_cols]
                    if self._current_action == "validate-rules":
                        audit["validation_counts"] = [
                            {"mode": f["mode"], "violations": f["violations"]} for f in meta["findings"]
                        ]
                    if self._current_action == "resolve-conflicts":
                        audit["conflict_reason"] = params["conflict_reason"]
                        audit["selected_rows"] = sorted(params["choices"].values())
                    self._audit_steps.append(audit)
                    self._pending_audit = None
            return meta

    def preview_action(self, params: dict[str, Any]) -> dict[str, Any]:
        """Execute any action in a temporary DuckDB table and return impact counts + row diffs without mutating data."""
        with self._lock:
            self.touch()
            schema_before = self._fetch_schema()
            cols_before = [c for c, _ in schema_before]
            rows_before = self.row_count("data")

            try:
                meta = self._execute_action(params, target_table="_preview_next", dry_run=True)
                if "inline_diffs" in meta:
                    return {
                        "summary": meta["summary"], "has_changes": True,
                        "impacts": {"rows_before": rows_before, "rows_after": rows_before, "rows_removed": 0,
                                    "cols_before": len(cols_before), "cols_after": len(cols_before),
                                    "cols_removed": 0, "cols_added": 0, "types_changed": 0,
                                    "cells_modified": meta["affected"]},
                        "diff_rows": meta["inline_diffs"], "formula_warnings": meta["warnings"],
                        "type_warnings": [], "findings": [], "payload": params,
                    }
                if meta.get("mutates_table", True) is False or meta.get("affected", 0) == 0:
                    return {
                        "summary": meta.get("summary", "No changes"),
                        "has_changes": False,
                        "impacts": {
                            "rows_before": rows_before,
                            "rows_after": rows_before,
                            "rows_removed": 0,
                            "cols_before": len(cols_before),
                            "cols_after": len(cols_before),
                            "cols_removed": 0,
                            "cols_added": 0,
                            "types_changed": 0,
                            "cells_modified": 0,
                        },
                        "diff_rows": [],
                        "formula_warnings": [],
                        "type_warnings": meta.get("type_warnings", []),
                        "findings": meta.get("findings", []),
                        "payload": params,
                    }

                desc_after = self.con.execute("DESCRIBE _preview_next").fetchall()
                schema_after = [(str(r[0]), str(r[1])) for r in desc_after if str(r[0]) != ROW_ID_COL]
                cols_after = [c for c, _ in schema_after]
                dtype_before = dict(schema_before)
                dtype_after = dict(schema_after)
                rows_after = self.row_count("_preview_next")
                rows_removed = max(0, rows_before - rows_after)
                cols_removed = len([c for c in cols_before if c not in cols_after])
                cols_added = len([c for c in cols_after if c not in cols_before])
                types_changed = sum(1 for c in cols_before if c in dtype_after and dtype_after[c] != dtype_before[c])
                shared_cols = [c for c in cols_before if c in cols_after]

                rid = q(ROW_ID_COL)
                diff_rows: list[dict[str, Any]] = []
                cells_modified = 0

                action = str(params.get("action", "")).strip().lower()
                if action in {"deduplicate", "drop-duplicates", "resolve-conflicts", "drop", "drop-null-rows",
                              "drop-invalid", "drop-invalid-rows", "drop-column", "drop-columns", "drop-null-columns",
                              "drop-high-null-columns", "remove", "outlier-remove", "one-hot-encode", "onehot", "ohe"}:
                    shared_cols = []
                elif action == "apply-suggestions":
                    shared_cols = [c for c in shared_cols if c in params.get("trim_columns", [])]
                elif params.get("columns") and action in {"trim", "case", "regex", "clean-sentinels", "cast-type",
                                                        "fix-numeric-text", "winsorize", "minmax", "zscore"}:
                    shared_cols = [c for c in shared_cols if c in params["columns"]]
                if shared_cols:
                    # Numeric widening changes formatting (1 -> 1.00), not values.
                    # Use the same predicates for totals and displayed changes.
                    diff_preds = [
                        f"(d.{q(c)} IS DISTINCT FROM p.{q(c)})"
                        if _is_numeric_dtype_str(dtype_before[c]) and _is_numeric_dtype_str(dtype_after[c])
                        else f"(CAST(d.{q(c)} AS VARCHAR) IS DISTINCT FROM CAST(p.{q(c)} AS VARCHAR))"
                        for c in shared_cols
                    ]
                    sum_exprs = [f"SUM(CASE WHEN {dp} THEN 1 ELSE 0 END)" for dp in diff_preds]
                    c_res = self.con.execute(
                        f"SELECT {', '.join(sum_exprs)} FROM data d JOIN _preview_next p ON d.{rid} = p.{rid}"
                    ).fetchone()
                    cells_modified = sum(int(x or 0) for x in c_res) if c_res else 0

                    any_diff = " OR ".join(diff_preds)
                    sel_before = ", ".join(f"d.{q(c)}" for c in shared_cols)
                    sel_after = ", ".join(f"p.{q(c)}" for c in shared_cols)
                    sample_mods = self.con.execute(
                        f"""
                        SELECT d.{rid}, {sel_before}, {sel_after}, {', '.join(diff_preds)}
                        FROM data d JOIN _preview_next p ON d.{rid} = p.{rid}
                        WHERE ({any_diff})
                        ORDER BY d.{rid} ASC
                        LIMIT 25
                        """
                    ).fetchall() if cells_modified else []
                    n_sc = len(shared_cols)
                    for row in sample_mods:
                        rn = int(row[0])
                        changes: dict[str, dict[str, Any]] = {}
                        for idx, c in enumerate(shared_cols):
                            bv = row[1 + idx]
                            av = row[1 + n_sc + idx]
                            if row[1 + 2 * n_sc + idx]:
                                changes[c] = {
                                    "before": _truncate_preview_val(bv, 120),
                                    "after": _truncate_preview_val(av, 120),
                                }
                        if changes:
                            diff_rows.append({"__row_num__": rn, "removed": False, "changes": changes})

                if rows_removed > 0 and len(diff_rows) < 25:
                    rem_limit = 25 - len(diff_rows)
                    sel_cols = ", ".join(f"d.{q(c)}" for c in cols_before[:6])
                    rem_rows = self.con.execute(
                        f"""
                        SELECT d.{rid}, {sel_cols}
                        FROM data d LEFT JOIN _preview_next p ON d.{rid} = p.{rid}
                        WHERE p.{rid} IS NULL
                        ORDER BY d.{rid} ASC
                        LIMIT {rem_limit}
                        """
                    ).fetchall()
                    for row in rem_rows:
                        changes = {
                            cols_before[idx]: {"before": _truncate_preview_val(row[1 + idx], 100), "after": "[REMOVED]"}
                            for idx in range(min(6, len(cols_before)))
                        }
                        diff_rows.append({"__row_num__": int(row[0]), "removed": True, "changes": changes})

                formula_warnings = self._scan_formula_risks(table_name="_preview_next", schema=schema_after)
                has_changes = bool(
                    rows_removed > 0
                    or cols_removed > 0
                    or cols_added > 0
                    or types_changed > 0
                    or cells_modified > 0
                    or meta.get("findings")
                )
                return {
                    "summary": meta.get("summary", "Preview ready"),
                    "has_changes": has_changes,
                    "impacts": {
                        "rows_before": rows_before,
                        "rows_after": rows_after,
                        "rows_removed": rows_removed,
                        "cols_before": len(cols_before),
                        "cols_after": len(cols_after),
                        "cols_removed": cols_removed,
                        "cols_added": cols_added,
                        "types_changed": types_changed,
                        "cells_modified": cells_modified,
                    },
                    "diff_rows": diff_rows,
                    "formula_warnings": formula_warnings,
                    "type_warnings": meta.get("type_warnings", []),
                    "findings": meta.get("findings", []),
                    "payload": params,
                }
            finally:
                self.con.execute("DROP TABLE IF EXISTS _preview_next")

    # -----------------------------------------------------------------------
    # Text-only Formula Protection & Streaming Exports
    # -----------------------------------------------------------------------

    def _scan_formula_risks(
        self,
        table_name: str = "data",
        schema: list[tuple[str, str]] | None = None,
    ) -> list[dict[str, Any]]:
        """Check VARCHAR/text columns for non-numeric formula-prefixed cells (never flagging '-5')."""
        if table_name == "data" and self._formula_cache is not None:
            return copy.deepcopy(self._formula_cache)
        columns = [c for c, dt in (schema or self._fetch_schema()) if _is_text_dtype_str(dt)]
        warnings = []
        for pos in range(0, len(columns), 32):
            chunk = columns[pos:pos+32]
            aggs = []
            for col in chunk:
                qc = q(col)
                check = _formula_condition(qc)
                aggs.extend([f"count(*) FILTER (WHERE {check})",
                             f"first(left({qc},80)) FILTER (WHERE {check})"])
            row = self.con.execute(f"SELECT {', '.join(aggs)} FROM {table_name}").fetchone()
            for idx, name in enumerate(chunk):
                hits, value = row[2*idx:2*idx+2]
                if hits:
                    warnings.append({"column": name, "sample_count": hits, "example": value})
        if table_name == "data":
            self._formula_cache = copy.deepcopy(warnings)
        return warnings

    def export_to_file(
        self,
        fmt: str,
        neutralize_formulas: bool = False,
        preview_params: dict[str, Any] | None = None,
    ) -> tuple[Path, str, str]:
        with self._lock:
            self.touch()
            source_tbl = "data"
            if preview_params is not None:
                meta = self._execute_action(preview_params, target_table="_preview_export", dry_run=True)
                if meta.get("mutates_table", True) and meta.get("affected", 0) > 0:
                    source_tbl = "_preview_export"

            try:
                desc = self.con.execute(f"DESCRIBE {source_tbl}").fetchall()
                schema = [(str(r[0]), str(r[1])) for r in desc if str(r[0]) != ROW_ID_COL]
                if not schema:
                    raise ValueError("Cannot export a dataset with no columns.")
                rows = self.row_count(source_tbl)
                if rows == 0:
                    raise ValueError("Cannot export an empty dataset (0 rows).")

                stem = Path(self.filename).stem or "cleaned_data"
                suffix = "_preview" if preview_params is not None else "_cleaned"
                rid = q(ROW_ID_COL)

                sel_exprs: list[str] = []
                for col, dtype in schema:
                    qc = q(col)
                    if neutralize_formulas and fmt in ("csv", "xlsx") and _is_text_dtype_str(dtype):
                        sel_exprs.append(
                            f"CASE WHEN {_formula_condition(qc)} THEN chr(39) || {qc} ELSE {qc} END AS {q(neutralize_formula_text(col))}"
                        )
                    else:
                        alias = neutralize_formula_text(col) if neutralize_formulas and fmt in ("csv","xlsx") else col
                        sel_exprs.append(f"{qc} AS {q(alias)}")
                select_ordered = f"SELECT {', '.join(sel_exprs)} FROM {source_tbl} ORDER BY {rid} ASC"

                if fmt == "csv":
                    out_path = self.export_dir / f"{uuid.uuid4().hex}.csv"
                    self.con.execute(f"COPY ({select_ordered}) TO {lit(out_path.as_posix())} (HEADER, DELIMITER ',')")
                    return out_path, f"{stem}{suffix}.csv", "text/csv; charset=utf-8"

                if fmt == "parquet":
                    out_path = self.export_dir / f"{uuid.uuid4().hex}.parquet"
                    self.con.execute(f"COPY ({select_ordered}) TO {lit(out_path.as_posix())} (FORMAT PARQUET, COMPRESSION ZSTD)")
                    return out_path, f"{stem}{suffix}.parquet", "application/octet-stream"

                if fmt == "json":
                    out_path = self.export_dir / f"{uuid.uuid4().hex}.json"
                    self.con.execute(f"COPY ({select_ordered}) TO {lit(out_path.as_posix())} (FORMAT JSON, ARRAY true)")
                    return out_path, f"{stem}{suffix}.json", "application/json; charset=utf-8"

                if fmt == "xlsx":
                    if rows >= 1_048_576 or len(schema) > 16_384:
                        raise ValueError(f"Excel (.xlsx) supports 16,384 columns and 1,048,575 data rows plus the header; this dataset has {rows:,}.")
                    # Check before opening the streaming writer: openpyxl silently
                    # truncates strings beyond Excel's per-cell capacity.
                    lengths = [f"length({q(neutralize_formula_text(c) if neutralize_formulas else c)}) > 32767" for c, dt in schema if _is_text_dtype_str(dt)]
                    if any(len(c) > 32767 for c, _ in schema) or (lengths and self.con.execute(
                        f"SELECT 1 FROM (SELECT {', '.join(sel_exprs)} FROM {source_tbl}) "
                        f"WHERE {' OR '.join(lengths)} LIMIT 1"
                    ).fetchone()):
                        raise ValueError("Excel limits cells to 32,767 characters. Export CSV or Parquet instead.")
                    out_path = self.export_dir / f"{uuid.uuid4().hex}.xlsx"
                    from openpyxl import Workbook
                    workbook = Workbook(write_only=True)
                    sheet = workbook.create_sheet("Cleaned")
                    cursor = self.con.execute(select_ordered)
                    sheet.append([entry[0] for entry in cursor.description])
                    while batch := cursor.fetchmany(1024):
                        for record in batch:
                            # Excel preserves at most 15 significant decimal digits.
                            sheet.append([str(v) if isinstance(v, int) and abs(v) >= 10**15
                                          else v.replace(tzinfo=None) if getattr(v, "tzinfo", None)
                                          else v for v in record])
                    workbook.save(out_path)
                    return out_path, f"{stem}{suffix}.xlsx", "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"

                raise ValueError(f"Unsupported export format: {fmt}")
            finally:
                self.con.execute("DROP TABLE IF EXISTS _preview_export")

    # -----------------------------------------------------------------------
    # Dataset Compare, Workflows, Audit Report & Python Recipe
    # -----------------------------------------------------------------------

    def compare_with_file(self, other_path: Path, key_columns: list[str] | None = None) -> dict[str, Any]:
        """Compare current dataset against another local file using an isolated read-only DuckDB connection."""
        with self._lock:
            self.touch()
            src = other_path.resolve()
            if not src.exists() or not src.is_file():
                raise ValueError(f"Comparison file not found: {other_path}")

            schema_a = self._fetch_schema()
            cols_a = [c for c, _ in schema_a]
            rid = q(ROW_ID_COL)

            # Materialize current user view to a temporary parquet inside work_dir, then compare in isolated connection
            cur_snap = self.work_dir / "_cmp_current.parquet"
            self.con.execute(
                f"COPY (SELECT * EXCLUDE ({rid}) FROM data ORDER BY {rid} ASC) TO {lit(cur_snap.as_posix())} (FORMAT PARQUET)"
            )

            cmp_con = duckdb.connect(":memory:")
            try:
                cmp_con.execute("SET enable_progress_bar = false")
                cmp_con.execute("SET threads = 2")
                cmp_con.execute("SET memory_limit = '512MB'")
                cmp_con.execute(f"SET temp_directory = {lit((self.spill_dir / 'compare').as_posix())}")
                cmp_con.execute(f"SET allowed_directories = [{lit(self.work_dir.as_posix())}, {lit(src.parent.as_posix())}]")
                cmp_con.execute("SET enable_external_access = false")
                cmp_con.execute("SET lock_configuration = true")

                cmp_con.execute(f"CREATE TABLE cur AS SELECT * FROM read_parquet({lit(cur_snap.as_posix())})")
                ext = src.suffix.lower().lstrip(".")
                if ext == "csv":
                    enc = detect_csv_encoding(src)
                    read_src = src
                    if enc.lower() not in ("utf-8", "utf8"):
                        dec = self.work_dir / "_cmp_other_utf8.csv"
                        transcode_csv_to_utf8(src, dec, enc)
                        read_src = dec
                    validate_csv_header(cmp_con, read_src)
                    cmp_con.execute(f"CREATE TABLE oth AS SELECT * FROM read_csv({lit(read_src.as_posix())}, header=true, all_varchar=true, ignore_errors=false)")
                elif ext == "parquet":
                    cmp_con.execute(f"CREATE TABLE oth AS SELECT * FROM read_parquet({lit(src.as_posix())})")
                elif ext in ("json", "ndjson", "jsonl"):
                    cmp_con.execute(f"CREATE TABLE oth AS SELECT * FROM read_json_auto({lit(src.as_posix())})")
                elif ext in ("xlsx",):
                    df_o = pd.read_excel(str(src), engine="openpyxl", dtype=str, keep_default_na=False)
                    cmp_con.register("_tmp_cmp_xlsx", df_o)
                    cmp_con.execute("CREATE TABLE oth AS SELECT * FROM _tmp_cmp_xlsx")
                    cmp_con.unregister("_tmp_cmp_xlsx")
                else:
                    raise ValueError(f"Unsupported compare format '.{ext}'")

                cols_b = [str(r[0]) for r in cmp_con.execute("DESCRIBE oth").fetchall()]
                rows_a = int(cmp_con.execute("SELECT COUNT(*) FROM cur").fetchone()[0])
                rows_b = int(cmp_con.execute("SELECT COUNT(*) FROM oth").fetchone()[0])
                shared = [c for c in cols_a if c in cols_b]
                only_cols_a = [c for c in cols_a if c not in cols_b]
                only_cols_b = [c for c in cols_b if c not in cols_a]

                keys = key_columns or []
                if not shared:
                    raise ValueError("No matching columns to compare.")
                if len(set(keys)) != len(keys) or not set(keys) <= set(shared):
                    raise ValueError("Comparison keys must be distinct and present in both tables.")
                diff_summary: dict[str, Any] = {
                    "current_file": self.filename,
                    "other_file": src.name,
                    "rows_current": rows_a,
                    "rows_other": rows_b,
                    "cols_only_current": only_cols_a,
                    "cols_only_other": only_cols_b,
                    "shared_columns": shared,
                    "key_columns": keys,
                    "sample_diffs": [],
                }

                if keys:
                    # Verify key uniqueness & non-null in both tables
                    key_sel = ", ".join(q(k) for k in keys)
                    blank = " OR ".join(_blank_cond(k, "VARCHAR") for k in keys)
                    for table in ("cur", "oth"):
                        if cmp_con.execute(f"SELECT 1 FROM {table} WHERE {blank} LIMIT 1").fetchone():
                            raise ValueError("Comparison keys cannot contain blanks.")
                    dup_a = int(cmp_con.execute(f"SELECT COUNT(*) FROM (SELECT {key_sel} FROM cur GROUP BY {key_sel} HAVING COUNT(*) > 1)").fetchone()[0])
                    dup_b = int(cmp_con.execute(f"SELECT COUNT(*) FROM (SELECT {key_sel} FROM oth GROUP BY {key_sel} HAVING COUNT(*) > 1)").fetchone()[0])
                    if dup_a > 0 or dup_b > 0:
                        raise ValueError("Keyed compare requires unique key values in both datasets.")

                    join_cond = " AND ".join(f"CAST(a.{q(k)} AS VARCHAR) = CAST(b.{q(k)} AS VARCHAR)" for k in keys)
                    only_a = int(cmp_con.execute(f"SELECT COUNT(*) FROM cur a LEFT JOIN oth b ON {join_cond} WHERE b.{q(keys[0])} IS NULL").fetchone()[0])
                    only_b = int(cmp_con.execute(f"SELECT COUNT(*) FROM oth b LEFT JOIN cur a ON {join_cond} WHERE a.{q(keys[0])} IS NULL").fetchone()[0])
                    val_cols = [c for c in shared if c not in keys]
                    changed = 0
                    sample_diffs: list[dict[str, Any]] = []
                    if val_cols:
                        chg_pred = " OR ".join(f"(CAST(a.{q(c)} AS VARCHAR) IS DISTINCT FROM CAST(b.{q(c)} AS VARCHAR))" for c in val_cols)
                        changed = int(cmp_con.execute(f"SELECT COUNT(*) FROM cur a JOIN oth b ON {join_cond} WHERE ({chg_pred})").fetchone()[0])
                        sel_k = ", ".join(f"a.{q(k)}" for k in keys)
                        sel_a = ", ".join(f"a.{q(c)}" for c in val_cols[:8])
                        sel_b = ", ".join(f"b.{q(c)}" for c in val_cols[:8])
                        d_rows = cmp_con.execute(
                            f"SELECT {sel_k}, {sel_a}, {sel_b} FROM cur a JOIN oth b ON {join_cond} WHERE ({chg_pred}) LIMIT 25"
                        ).fetchall()
                        nk = len(keys)
                        nv = min(8, len(val_cols))
                        for r in d_rows:
                            key_str = " | ".join(f"{keys[i]}={r[i]}" for i in range(nk))
                            diffs = {}
                            for j in range(nv):
                                av, bv = r[nk + j], r[nk + nv + j]
                                if (None if av is None else str(av)) != (None if bv is None else str(bv)):
                                    diffs[val_cols[j]] = {"current": _truncate_preview_val(av, 100), "other": _truncate_preview_val(bv, 100)}
                            sample_diffs.append({"key": key_str, "changes": diffs})
                    diff_summary.update({"only_in_current": only_a, "only_in_other": only_b, "changed_rows": changed, "sample_diffs": sample_diffs})
                elif shared:
                    sh_sel = ", ".join(f"CAST({q(c)} AS VARCHAR) AS {q(c)}" for c in shared)
                    only_a = int(cmp_con.execute(f"SELECT COUNT(*) FROM (SELECT {sh_sel} FROM cur EXCEPT ALL SELECT {sh_sel} FROM oth)").fetchone()[0])
                    only_b = int(cmp_con.execute(f"SELECT COUNT(*) FROM (SELECT {sh_sel} FROM oth EXCEPT ALL SELECT {sh_sel} FROM cur)").fetchone()[0])
                    diff_summary.update({"only_in_current": only_a, "only_in_other": only_b, "changed_rows": 0})

                return diff_summary
            finally:
                cmp_con.close()
                cur_snap.unlink(missing_ok=True)
                (self.work_dir / "_cmp_other_utf8.csv").unlink(missing_ok=True)

    def build_workflow_json(self) -> dict[str, Any]:
        with self._lock:
            return {
                "format": "dataclean-workflow-v1",
                "source_filename": self.filename,
                "expected_columns": list(self._original_columns),
                "steps": copy.deepcopy(self.action_journal),
            }

    def build_audit_report(self, include_samples: bool = False) -> dict[str, Any]:
        with self._lock:
            prof = self.get_profile()
            labels = {name: f"Column {i}" for i, (name, _) in enumerate(self._fetch_schema(), 1)}
            redacted_steps = []
            for idx, step in enumerate(self.action_journal, start=1):
                entry = {"step": idx, "action": step["action"].strip().lower(),
                         **copy.deepcopy(self._audit_steps[idx - 1])}
                if include_samples:
                    entry["columns"] = step.get("columns")
                if include_samples and "constant_value" in step:
                    entry["constant_value"] = step.get("constant_value")
                redacted_steps.append(entry)
            report = {
                "format": "dataclean-audit-v1",
                "filename": self.filename if include_samples else "[redacted]",
                "original_rows": self._original_rows,
                "rejects_count": self.rejects_count,
                "row_numbering": "One-based original imported records, excluding headers and rejects.",
                "row_limit_per_step": 500,
                "redacted": not include_samples,
                "initial_quality_score": self.initial_quality_score,
                "current_quality_score": prof["quality_score"],
                "shape": prof["shape"],
                "issues_resolved": self.resolved_issues,
                "history": list(self.history_log) if include_samples else [x["action"] for x in redacted_steps],
                "steps": redacted_steps,
                "formula_risks": [
                    {"column": x["column"] if include_samples else labels[x["column"]],
                     "sample_count": x["sample_count"]}
                    for x in self._scan_formula_risks()
                ],
            }
            if include_samples:
                report["sample_rows"] = prof["preview"]["rows"][:5]
            return report

    def build_python_recipe(self) -> str:
        with self._lock:
            return generate_pandas_recipe(
                self.filename, self.action_journal,
                expected_columns=self.build_workflow_json()["expected_columns"],
                encoding=self.encoding_detected if self.source_ext == "csv" else "auto",
                raw_text=self.raw_text_mode, sample=self.dataset_id == "ds_demo_orders",
                rejects_count=self.rejects_count,
            )

    def build_response_payload(self, message: str | None = None) -> dict[str, Any]:
        with self._lock:
            self.touch()
            profile = self.get_profile()
            return {
                "dataset_id": self.dataset_id,
                "revision": self.revision,
                "filename": self.filename,
                "message": message,
                "profile": profile,
                "preview": profile["preview"],
                "suggestions": profile["suggestions"],
                "history": list(self.history_log),
                "can_undo": len(self.undo_stack) > 0,
                "can_redo": len(self.redo_stack) > 0,
                "undo_count": len(self.undo_stack),
                "redo_count": len(self.redo_stack),
                "formula_warnings": self._scan_formula_risks(),
            }


# ---------------------------------------------------------------------------
# Thread-safe DuckDB session store with TTL & cleanup
# ---------------------------------------------------------------------------

class DuckDBSessionStore:
    def __init__(self, max_sessions: int = 8, idle_ttl_seconds: int = 3600) -> None:
        self._lock = threading.Lock()
        self._sessions: dict[str, DuckDBSession] = {}
        self.max_sessions = max_sessions
        self.idle_ttl_seconds = idle_ttl_seconds

    def expire_idle(self):
        with self._lock:
            self._evict_expired_unlocked(make_room=False)

    def _evict_expired_unlocked(self, make_room=True) -> None:
        now = time.time()
        expired = [
            sid for sid, s in self._sessions.items()
            if sid != "ds_demo_orders" and (now - s.last_accessed) > self.idle_ttl_seconds
        ]
        for sid in expired:
            s = self._sessions.pop(sid, None)
            if s:
                s.close()
        while make_room and len(self._sessions) >= self.max_sessions:
            candidates = [(s.last_accessed, sid) for sid, s in self._sessions.items() if sid != "ds_demo_orders"]
            if not candidates:
                break
            candidates.sort()
            _, oldest_sid = candidates[0]
            s = self._sessions.pop(oldest_sid, None)
            if s:
                s.close()

    def create_from_file(
        self,
        file_path: Path,
        display_name: str | None = None,
        dataset_id: str | None = None,
        encoding: str = "auto",
        raw_text: bool = True,
        copy_to_work_dir: bool = False,
        move_upload: bool = False,
    ) -> DuckDBSession:
        sid = dataset_id or f"ds_{uuid.uuid4().hex[:12]}"
        src = file_path.resolve()
        session = DuckDBSession(
            dataset_id=sid,
            filename=display_name or src.name,
            allowed_dirs=[src.parent],
        )
        try:
            session.load_file(
                src,
                display_name=display_name,
                encoding=encoding,
                raw_text=raw_text,
                copy_to_work_dir=copy_to_work_dir,
                move_upload=move_upload,
            )
        except Exception:
            session.close()
            raise

        with self._lock:
            self._evict_expired_unlocked()
            old = self._sessions.pop(sid, None)
            if old:
                old.close()
            self._sessions[sid] = session
        return session

    def create_from_dataframe(
        self,
        df: pd.DataFrame,
        display_name: str,
        dataset_id: str | None = None,
    ) -> DuckDBSession:
        sid = dataset_id or f"ds_{uuid.uuid4().hex[:12]}"
        session = DuckDBSession(dataset_id=sid, filename=display_name)
        try:
            session.load_dataframe(df, display_name)
        except Exception:
            session.close()
            raise

        with self._lock:
            self._evict_expired_unlocked()
            old = self._sessions.pop(sid, None)
            if old:
                old.close()
            self._sessions[sid] = session
        return session

    def get(self, dataset_id: str) -> DuckDBSession | None:
        with self._lock:
            s = self._sessions.get(dataset_id)
            if s and dataset_id != "ds_demo_orders" and time.time() - s.last_accessed > self.idle_ttl_seconds:
                self._sessions.pop(dataset_id)
                s.close()
                return None
            if s:
                s.touch()
            return s

    def delete(self, dataset_id: str) -> bool:
        with self._lock:
            s = self._sessions.pop(dataset_id, None)
        if s:
            s.close()
            return True
        return False

    def close_all(self) -> None:
        with self._lock:
            sessions = list(self._sessions.values())
            self._sessions.clear()
        for s in sessions:
            s.close()

    def ensure_sample(self) -> DuckDBSession:
        sample_id = "ds_demo_orders"
        existing = self.get(sample_id)
        if existing is not None:
            return existing
        return self.create_from_dataframe(build_sample_dataset(), "order_dataset_v2.csv", dataset_id=sample_id)
