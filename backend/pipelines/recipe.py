"""Produce a local, replayable Python script using the same engine as Studio."""

from __future__ import annotations

import json
from pathlib import PureWindowsPath
from pprint import pformat
from typing import Any


def generate_pandas_recipe(
    filename: str,
    action_journal: list[dict[str, Any]],
    *,
    expected_columns: list[str] | None = None,
    encoding: str = "auto",
    raw_text: bool = True,
    sample: bool = False,
    rejects_count: int = 0,
) -> str:
    """Keep the journal as data. Never interpolate a header or custom fill into code."""
    recipe = {
        "input": PureWindowsPath(filename or "dataset.csv").name,
        "sample": sample,
        "encoding": encoding,
        "raw_text": raw_text,
        "expected_columns": expected_columns,
        "rejects_count": rejects_count,
        "steps": action_journal,
    }
    # Serialize only primitive data before formatting an editable Python literal.
    config = json.loads(json.dumps(recipe, allow_nan=False))
    return _SCRIPT.replace("EMBED_RECIPE", pformat(config, sort_dicts=False, width=92))


_SCRIPT = '''"""Replay exported steps locally and inspect the result with pandas.

Save as recipe.py beside Prep2Predict's run.bat. Use the same installation
and requirements.txt environment as the original session. No server is needed.

    python recipe.py
    python recipe.py source.csv --output another.csv --neutralize-formulas

Review the steps before running or sharing. They may contain private values.
Use the original input format and encoding. Existing files are never replaced.
"""

import argparse
import shutil
from pathlib import Path

import pandas as pd

from backend.pipelines.large_engine import DuckDBSessionStore


RECIPE = EMBED_RECIPE


def replay(source=None, output="cleaned_output.csv", neutralize_formulas=False):
    """Apply the same transformations in a fresh, disposable local session."""
    output = Path(output)
    if output.suffix.lower() != ".csv":
        raise ValueError("Choose a CSV output path.")
    if output.exists() or output.is_symlink():
        raise FileExistsError(f"Choose a new output file. {output} already exists.")
    store = DuckDBSessionStore()
    try:
        if source is None and RECIPE["sample"]:
            session = store.ensure_sample()
        else:
            source = Path(source or RECIPE["input"])
            if source.suffix.lower() != Path(RECIPE["input"]).suffix.lower():
                raise ValueError("Use the same file format as the original input.")
            session = store.create_from_file(
                source, encoding=RECIPE["encoding"], raw_text=RECIPE["raw_text"]
            )
        if session.rejects_count != RECIPE["rejects_count"]:
            raise ValueError("Skipped record count changed. Review this file in Studio.")
        if session.rejects_count:
            print(f"Skipped {session.rejects_count} import errors, as in Studio.")
        columns = session.build_workflow_json()["expected_columns"]
        if RECIPE["expected_columns"] is not None and columns != RECIPE["expected_columns"]:
            raise ValueError("Column names or order changed. Review this file in Studio.")

        for original in RECIPE["steps"]:
            step = dict(original)
            step.pop("expected_revision", None)
            if step["action"].strip().lower() == "resolve-conflicts":
                if not step.get("group_fingerprints"):
                    raise ValueError("Conflict choices must be reviewed again in Studio.")
            session.apply_action(step, push_snap=False)

        # Export through Studio to preserve ordering, text identifiers and quoting.
        result, _, _ = session.export_to_file(
            "csv", neutralize_formulas=neutralize_formulas
        )
        with result.open("rb") as src, output.open("xb") as dst:
            shutil.copyfileobj(src, dst, length=1024 * 1024)
        return output
    finally:
        store.close_all()


def read_result(output, nrows=5):
    """Use nrows=None for a full DataFrame if the output fits in memory."""
    return pd.read_csv(
        output, dtype=str, keep_default_na=False, encoding="utf-8", nrows=nrows
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", nargs="?", type=Path)
    parser.add_argument("--output", type=Path, default=Path("cleaned_output.csv"))
    parser.add_argument("--neutralize-formulas", action="store_true")
    args = parser.parse_args()
    result = replay(args.source, args.output, args.neutralize_formulas)
    df = read_result(result)
    print(f"Saved {result}. Loaded {len(df)} preview rows into df.")
'''
