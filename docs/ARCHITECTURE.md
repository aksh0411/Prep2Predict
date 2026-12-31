# Prep2Predict architecture

The launcher starts a loopback Uvicorn server. The index route injects a per-launch request token. The client in static/app.js sends edits with a dataset revision. The FastAPI handlers in backend/main.py coordinate uploads, live session recovery, previews, transactions and one-use export tickets.

| Module under backend/pipelines | Responsibility |
|---|---|
| cleaning.py | Decoding, header validation, safe scalar conversion and shared helpers |
| large_engine.py | DuckDB session, disk tables, profiling, actions, comparisons, audit and export |
| column_rules.py | Per-field transforms and type conversion checks |
| conflicts.py | Compound keys, record membership and fingerprint validation |
| transactions.py | Coordinated rollback of tables, history and snapshot cleanup |
| recipe.py | Generates a standalone entry script using the local processing engine |

A preview builds a proposed result without committing it. A successful commit records a step and updates the revision. Workflow replay checks schema and groups its edits in a transaction. An invalid step rolls back preceding edits. The working table keeps stable row IDs for audit comparisons.

## Regression checks

Run these commands in the project root with the Python environment active. Browser checks use Node 22 or newer and Chrome. Install playwright-core if the native Chrome runner is unavailable.

```powershell
python -B -m unittest discover -s tests
node --test tests/ui-tests.cjs
node tests/browser.cjs --http-only
node tests/browser.cjs
python -B tests/bench.py 100000 25000:1024 100000:1024
```

The test harness launches isolated services. Use synthetic files and keep the project root separate from real datasets. The API health route is /api/health. No SQL or Python notebook is embedded in this release.
