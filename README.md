# Prep2Predict 4.1

Prep2Predict is a local data cleaner. A browser interface talks to FastAPI on this PC. DuckDB works on session copies, and undo uses Parquet snapshots. Keep the original file.

## Run on Windows

Extract the entire project before running it. Double-click **run.bat**, leave its window open and use [the local site](http://127.0.0.1:8000/). Stop with Ctrl+C. Python 3.14 x64 was used for testing. The launcher looks for a local virtual environment first. When Python packages are missing, it installs the pinned requirements into a local environment. First-time installation needs internet access or cached packages.

For a manual start in PowerShell from the project directory, use the following commands.

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe launcher.py
```

If port 8000 is busy, append `--port 8001` to the last command. Opening index.html directly cannot run the backend.

## Check your first dataset

The app starts with no dataset. Drop a file onto the opening panel, choose a file or open a local path. Only an explicitly saved live session can reopen on reload. If recovery fails, the workspace stays empty and keeps the saved link for a retry.

Under **Missing values**, each column shows its blank count across the entire working table, including rows outside the current filter. A numeric zero is a value. Counts update after applying changes, undoing or restoring.

1. Upload a file or use the local picker. Read the import diagnostics. A quality score describes the accepted records and cannot establish whether the file imported completely.
2. Start with an exact duplicate preview. Compare the proposed counts with the original. A search or filter changes the visible page. Cleaning applies to the whole dataset.
3. For conflicting prices, select a key such as order ID plus line ID. Choose a record for each group you want to resolve and one reason for this batch. Leave uncertain groups unselected. Use separate batches for different reasons.
4. Flag missing delivery dates for delivered orders. Use **Flag** to inspect violations before deciding to remove any rows. Clearing a required field cannot fix an absent value.
5. Compare the preview with a separate CSV download. Apply records a history step. Undo, redo and restore operate on working data. Use the audit to reconcile counts before sharing.
6. Export results before stopping the server. Optional reload recovery saves only a session ID in this tab. It works while that session still exists. Losing a connection does not replace the saved link automatically.

## Documentation

- [File formats and precision](docs/FORMATS.md)
- [Privacy, safety and resource limits](docs/SAFETY.md)
- [Implementation and testing](docs/ARCHITECTURE.md)
- [Benchmark notes](docs/PERFORMANCE.md)
- [Remaining work](docs/ROADMAP.md)

The separate Notes application is outside this release. No account or cloud service is required for cleaning.
