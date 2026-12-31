# Local operation and safeguards

Keep the service bound to 127.0.0.1. The launch token and trusted host checks help protect local requests. Anyone with access to the running local app can use it. There is no account login, encryption of temporary files, or multi-user isolation. Do not expose the server publicly.

- The application accepts up to 2 GiB per upload by default. DATACLEAN_MAX_UPLOAD_BYTES adjusts this. The configured ceiling is not a tested capacity. The local picker can approve individual files outside the home folder. DATACLEAN_ALLOWED_DIRS sets allowed roots using the platform path separator.
- The server keeps up to four sessions, including the demo when loaded. It evicts older sessions under pressure. Non-demo sessions expire after an hour of inactivity. Reload recovery cannot survive eviction, browser tab loss or a server restart. Forgetting the tab link does not delete the server copy.
- DuckDB session files, temporary upload data and up to 12 undo snapshots use local disk. Normal shutdown closes sessions. Abnormal termination may leave temporary files. Use a trusted private machine.
- Export tickets are revision-bound, single-use and valid for 60 seconds. Keep links private. The launcher disables access logging. A manual Uvicorn launch may log download URLs.
- Workflows and Python scripts can contain filenames, keys, headers and replacement values. Review before sharing or running. Workflows allow at most 100 steps. JSON requests are limited to 5 MiB. Scripts need this project and the same input format. Keep source files and output paths separate.
- Blank key components stay unmatched. Exact copies can be removed without choosing a winner. Key disagreements require review. Review returns at most 40 groups at once. Refine keys for groups larger than 500 records. Saved conflict choices require matching record fingerprints and a recognized reason. Older decisions may require a new review.
- Operations that remove the entire table are blocked. Always review the impact. Undo applies only while the session exists.

## Audit interpretation

The default report omits original filenames, field names, cell samples and replacement values. It still includes counts, actions, selected row IDs and decision reason codes. An explicit API request for samples includes sensitive data. Treat both reports as internal records.

Row numbers start at one among accepted input records, excluding headers and rejects. The before and after counts cover the full table. Row details contain at most 500 changes per step. Above 250,000 rows or 5 million cells, comparisons inspect a bounded prefix of up to 5,000 surviving records. Check the truncated flag. Absence from a sample does not prove a row was unchanged. Schema changes can affect every surviving row. Validation flags are observations, not fixes.
