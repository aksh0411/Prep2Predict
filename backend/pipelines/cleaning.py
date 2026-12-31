"""Shared constants, encoding detection, import helpers and demo dataset generator."""

from __future__ import annotations

import codecs
import csv
import math
import re
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from backend.pipelines.recipe import generate_pandas_recipe as generate_pandas_recipe


# ---------------------------------------------------------------------------
# Constants & heuristics
# ---------------------------------------------------------------------------

SENTINEL_STRINGS = {
    "", "na", "n/a", "null", "none", "nan", "nil", "-", "--",
    "?", "#n/a", "#value!", "#ref!", "#div/0!", "inf", "-inf", "error", "missing",
}

ROWWISE_PLACEHOLDERS = {"na", "n/a", "null", "nan"}

POSITIVE_COL_KEYWORDS = (
    "age", "revenue", "price", "cost", "salary", "amount", "qty",
    "quantity", "count", "sales", "income", "weight", "height",
    "distance", "duration", "population", "total", "budget",
)

LEADING_ZERO_INT_RE = re.compile(r"^\s*[-+]?0\d+\s*$")
DATE_RE = re.compile(r"^\d{4}[-/]\d{1,2}[-/]\d{1,2}(?:[ T]\d{2}:\d{2}(?::\d{2})?)?$")
BOOL_TEXT_VALUES = {"true", "false", "yes", "no", "y", "n", "0", "1"}
FORMULA_PREFIX_CHARS = ("=", "+", "-", "@", "\t", "\r")

SUPPORTED_ENCODINGS = [
    "auto",
    "utf-8",
    "utf-8-sig",
    "cp1252",
    "latin-1",
    "utf-16",
    "utf-16-le",
    "utf-16-be",
    "utf-32",
]


# ---------------------------------------------------------------------------
# Serialization, numeric & formula helpers
# ---------------------------------------------------------------------------

def _is_missing(val: Any) -> bool:
    if val is None:
        return True
    if isinstance(val, (float, np.floating)):
        return math.isnan(float(val)) or math.isinf(float(val))
    try:
        res = pd.isna(val)
        if isinstance(res, (bool, np.bool_)):
            return bool(res)
        return False
    except Exception:
        return False


def to_py_scalar(val: Any) -> Any:
    """Convert numpy/pandas scalars safely into JSON-serializable Python values."""
    if _is_missing(val):
        return None
    if isinstance(val, (np.bool_, bool)):
        return bool(val)
    if isinstance(val, (np.integer, int)):
        # JavaScript numbers cannot represent every 64-bit identifier.
        value = int(val)
        return str(value) if abs(value) > 2**53 - 1 else value
    if isinstance(val, (np.floating, float)):
        f = float(val)
        if math.isnan(f) or math.isinf(f):
            return None
        return f
    if isinstance(val, (pd.Timestamp, np.datetime64)):
        ts = pd.Timestamp(val)
        if pd.isna(ts):
            return None
        return ts.isoformat(sep=" ")
    return str(val)


def _format_bytes(num_bytes: int) -> str:
    if num_bytes < 1024:
        return f"{num_bytes} B"
    if num_bytes < 1024 * 1024:
        return f"{num_bytes / 1024:.1f} KB"
    if num_bytes < 1024 * 1024 * 1024:
        return f"{num_bytes / (1024 * 1024):.2f} MB"
    return f"{num_bytes / (1024 * 1024 * 1024):.2f} GB"


def is_finite_number_text(val: Any) -> bool:
    """Return True if val parses as a finite numeric literal (e.g. '-5', '+3.14')."""
    if val is None:
        return False
    s = str(val).strip()
    if not s:
        return False
    try:
        f = float(s)
        return math.isfinite(f)
    except (TypeError, ValueError):
        return False


def is_dangerous_formula_text(val: Any) -> bool:
    """Check if a text value starts with a spreadsheet formula prefix and is NOT a plain finite number."""
    if val is None or not isinstance(val, str):
        return False
    stripped = val.lstrip(" ")
    if not stripped:
        return False
    if stripped[0] not in FORMULA_PREFIX_CHARS:
        return False
    if stripped[0] in ("-", "+") and is_finite_number_text(stripped):
        return False
    return True


def neutralize_formula_text(val: Any) -> Any:
    """Prefix dangerous non-numeric text formula cells with a single quote."""
    if is_dangerous_formula_text(val):
        return "'" + str(val)
    return val


# ---------------------------------------------------------------------------
# Local CSV encoding detection & streaming transcoding
# ---------------------------------------------------------------------------

def validate_csv_header(con, source: Path) -> None:
    """Read the raw header before DuckDB silently invents or deduplicates names."""
    delimiter, quote, escape, skip = con.execute(
        "SELECT Delimiter, Quote, Escape, SkipRows FROM sniff_csv(?, header=true, "
        "ignore_errors=true, sample_size=2048)", [source.as_posix()]
    ).fetchone()
    if skip:
        raise ValueError("Unexpected rows before the header. Put column names on the first line.")
    if len(delimiter) != 1:
        raise ValueError("Choose a CSV with a single-character delimiter.")
    try:
        with source.open(encoding="utf-8-sig", newline="") as stream:
            parser = csv.reader(stream, delimiter=delimiter,
                                quotechar=quote if len(quote) == 1 else None,
                                escapechar=escape if len(escape) == 1 and escape != quote else None,
                                strict=True)
            header = next(parser, [])
    except csv.Error as exc:
        raise ValueError("Invalid CSV header. Check its quoting and field lengths.") from exc
    names = [field.strip().casefold() for field in header]
    if not names or not all(names) or len(names) != len(set(names)):
        raise ValueError("Give each CSV column a unique, nonempty header.")
    if {"__rowwise_id__", "__row_num__"}.intersection(names):
        raise ValueError("Rename reserved row identifier columns before import.")


def detect_csv_encoding(file_path: Path, sample_bytes: int = 65536) -> str:
    """Detect UTF-8/16/32 BOMs, wide-char patterns, strict UTF-8, or fall back to cp1252."""
    with file_path.open("rb") as fh:
        raw = fh.read(sample_bytes)
        at_eof = not fh.read(1)
    if not raw:
        return "utf-8"

    if raw.startswith(codecs.BOM_UTF32_LE) or raw.startswith(codecs.BOM_UTF32_BE):
        return "utf-32"
    if raw.startswith(codecs.BOM_UTF8):
        return "utf-8-sig"
    if raw.startswith(codecs.BOM_UTF16_LE) or raw.startswith(codecs.BOM_UTF16_BE):
        return "utf-16"

    # Wide UTF-16 heuristic without BOM
    even_nulls = raw[::2].count(0)
    odd_nulls = raw[1::2].count(0)
    half = max(len(raw) // 2, 1)
    if odd_nulls / half > 0.35 and even_nulls / half < 0.05:
        return "utf-16-le"
    if even_nulls / half > 0.35 and odd_nulls / half < 0.05:
        return "utf-16-be"

    # Only a valid, incomplete multibyte sequence may straddle the sample
    # boundary. Blindly trimming trailing bytes can hide a final CP1252 letter.
    try:
        codecs.getincrementaldecoder("utf-8")().decode(raw, final=at_eof)
        return "utf-8"
    except UnicodeDecodeError:
        return "cp1252"


def transcode_csv_to_utf8(src_path: Path, dst_path: Path, encoding: str) -> None:
    """Stream-transcode a potentially multi-GB CSV file into UTF-8 using 4 MB chunks."""
    enc = encoding.lower().strip()
    decoder_factory = codecs.getincrementaldecoder(enc)
    decoder = decoder_factory(errors="strict")
    with src_path.open("rb") as fin, dst_path.open("w", encoding="utf-8", newline="") as fout:
        while True:
            chunk = fin.read(4 * 1024 * 1024)
            if not chunk:
                break
            fout.write(decoder.decode(chunk, final=False))
        tail = decoder.decode(b"", final=True)
        if tail:
            fout.write(tail)


# ---------------------------------------------------------------------------
# Sample dataset generator
# ---------------------------------------------------------------------------

def build_sample_dataset() -> pd.DataFrame:
    """Create a realistic order dataset with nulls, invalid entries, duplicates, casing bugs, and outliers."""
    rng = np.random.default_rng(42)
    n = 180

    first_names = [
        "Aarav", "Jessica", "Mayra", "Lucas", "Andrea", "Steven", "Andrew",
        "John", "Penny", "Priya", "Elena", "Marcus", "Sonia", "Daniel", "Rohan",
    ]
    last_names = [
        "Patel", "Serrano", "Smith", "Galvani", "Sarly", "Kumar", "Johnson",
        "Koek", "Chase", "Nair", "Reyes", "Chen", "Kapoor", "Brooks", "Mehta",
    ]
    departments = ["Electronics", "Supplies", "Apparel", "Home Office", "Logistics", "Retail"]
    statuses = ["Completed", "Completed", "Completed", "Pending", "Shipped", "Returned"]

    ages = rng.normal(loc=32, scale=8.5, size=n).round().clip(18, 65).astype(float)
    quantity = rng.integers(1, 14, size=n).astype(float)
    discount = np.clip(rng.normal(loc=0.11, scale=0.06, size=n), 0.0, 0.35).round(2)
    revenue = (quantity * 210 + ages * 16 - discount * 950 + rng.normal(0, 140, size=n)).round(2)
    revenue = np.clip(revenue, 120.0, 5200.0)
    quality_score = np.clip(
        72 + (revenue / 5000) * 18 - discount * 40 + rng.normal(0, 5.5, size=n),
        42,
        99,
    ).round(1)

    dates = pd.date_range("2026-08-01", periods=n, freq="D")
    customers = [
        f"{first_names[i % len(first_names)]} {last_names[(i * 3) % len(last_names)]}"
        for i in range(n)
    ]

    df = pd.DataFrame({
        "OrderID": [f"ORD-{101 + i}" for i in range(n)],
        "Customer": customers,
        "Department": [departments[i % len(departments)] for i in range(n)],
        "Age": ages,
        "Quantity": quantity,
        "Revenue": revenue,
        "Discount": discount,
        "QualityScore": quality_score,
        "Status": [statuses[i % len(statuses)] for i in range(n)],
        "OrderDate": dates.strftime("%Y-%m-%d"),
    })

    featured = [
        ("ORD-101", "Aarav Patel", "Electronics", 28.0, 6.0, 1250.50, 0.05, 86.2, "Completed", "2026-11-02"),
        ("ORD-102", "Jessica Serrano", "Supplies", 20.0, 5.0, 1200.00, 0.08, 81.4, "Completed", "2026-11-02"),
        ("ORD-103", "Mayra Smith", "Electronics", np.nan, 6.0, 1250.00, 0.06, 84.0, "Completed", "2026-11-02"),
        ("ORD-104", "Lucas Galvani", "Home Office", 28.0, 5.0, 1200.00, 0.10, 79.5, "Completed", "2026-11-02"),
        ("ORD-105", "Andrea Sarly", "Electronics", 37.0, 11.0, 14500.00, 0.04, 93.8, "Completed", "2026-11-02"),
        ("ORD-106", "Steven Kumar", "Logistics", 22.0, 4.0, 1000.00, 0.12, 74.6, "Completed", "2026-11-02"),
        ("ORD-107", "Andrew Johnson", "Electronics", 37.0, 8.0, 1750.00, 0.07, 88.1, "Completed", "2026-11-02"),
        ("ORD-108", "John Koek", "Supplies", 44.0, 5.0, 1200.50, 0.09, 77.9, "Completed", "2026-11-02"),
        ("ORD-109", "Penny Chase", "Retail", 25.0, 6.0, 1260.00, 0.08, 80.3, "Completed", "2026-11-02"),
    ]
    for i, vals in enumerate(featured):
        df.loc[i] = vals

    df.loc[[14, 29, 43, 61, 88, 112, 147], "Age"] = np.nan
    df.loc[[18, 52, 77, 134], "Revenue"] = np.nan
    df.loc[[24, 95], "Department"] = np.nan

    df.loc[36, "Department"] = "N/A"
    df.loc[71, "Status"] = "null"
    df.loc[103, "Age"] = 148.0
    df.loc[141, "Revenue"] = -420.0

    df.loc[23, "Revenue"] = 11850.00
    df.loc[67, "Revenue"] = 16200.00
    df.loc[129, "Age"] = 94.0
    df.loc[158, "Quantity"] = 48.0

    df.loc[11, "Department"] = "  electronics "
    df.loc[31, "Customer"] = "  rohan mehta  "
    df.loc[48, "Status"] = "completed "

    dups = df.iloc[[5, 19, 34, 72]].copy()
    df = pd.concat([df, dups], ignore_index=True)
    return df
