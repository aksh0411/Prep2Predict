# Maintenance notes

Start with an empty workspace. On reload, reopen only a live session explicitly saved in this tab. If recovery fails, stay empty and retain the link for retry.

Show per-column blank counts under **Missing values** for the entire working table, regardless of filters. Refresh counts after edits, undo, redo and restore. Numeric zero is a value.

Prep2Predict uses FastAPI and DuckDB. Start with run.bat or launcher.py. The old browser-only launcher and notebook documentation are historical. Preserve raw CSV identifiers, immutable inputs, explicit conflict choices, redacted audits, protected preview exports and transactional undo. Use synthetic fixtures. Store no datasets or personal information here. See ARCHITECTURE.md for current tests and SAFETY.md for limits.
