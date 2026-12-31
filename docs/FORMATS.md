# File formats and precision

| Format | Behaviour |
|---|---|
| CSV | Defaults to text. Encoding is detected or selected by the user. The first row must contain unique, nonempty names after trimming and case folding. Rename reserved __row_num__ and __rowwise_id__ columns. The delimiter is inferred. |
| XLSX | Reads the first sheet through pandas and openpyxl. Use CSV or Parquet for large data. Legacy XLS requires conversion. Text import cannot restore digits already rounded by the workbook. |
| JSON, JSONL, NDJSON | Values can be inferred as native types. Use strings for IDs that require formatting. |
| Parquet | Carries types. Use it to avoid automatic spreadsheet interpretation of numeric data. |

Uploaded CSV source bytes are kept temporarily for encoding changes. Opening a local path avoids the upload. Re-reading a local path uses the file currently on disk. A successful re-read resets edits. Preserve the source externally.

The browser receives native integers outside the JavaScript safe range as text. Excel exports write integer values with 16 or more decimal digits as text. This cannot recover rounded floats or recover a numeric cell's original display format. Spreadsheet applications can reinterpret CSV values when opening them. Import identifiers as text.

Excel export allows at most 1,048,575 data rows plus a header, 16,384 columns and 32,767 characters per cell. Check rejected CSV records before accepting results. Rejection counts reflect parser diagnostics and may differ from the number of physical lines. Explicit empty CSV strings can become null on import.

CSV, JSON, XLSX and Parquet exports use the working table. An available preview CSV download uses the proposed result before applying. Spreadsheet formula neutralization can prefix suspicious text with an apostrophe. This intentionally changes exported text. Review the option for your use case.
