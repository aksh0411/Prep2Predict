# Performance measurements

These are individual runs using synthetic six-column CSVs on Windows. The benchmark checks every exported row and its order, plus the preview edit count and successful undo. Some tests ran concurrently. Use the on-device command in ARCHITECTURE.md to measure your own data.

| Rows | File bytes | Load and profile | Preview trim | Apply | CSV export | Undo | Peak process memory |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 100,000 | 3,149,798 | 2.62 s | 0.65 s | 1.02 s | 0.21 s | 0.81 s | 165 MiB |
| 25,000 | 26,370,798 | 4.11 s | 0.93 s | 1.32 s | 0.29 s | 0.37 s | 221 MiB |
| 100,000 | 105,549,798 | 12.12 s | 3.40 s | 4.67 s | 0.99 s | 1.85 s | 467 MiB |

The last two cases add 1,024 characters per note. Peak memory is cumulative for the benchmark process. File size, row width, distinct values and other running programs all matter. These figures do not establish a maximum file size.

An isolated 50,000-row formula check on wide text found the same 100 matches before and after changing the SQL to parse numbers only for formula-like prefixes. The original query took 1.33 and 3.26 seconds. The revised query took 0.035 and 0.056 seconds. This illustrates the cost of a single scan. It does not predict whole-app speedup.

The server permits two concurrent processing requests. A busy response asks the client to retry. Each DuckDB session is configured for two threads and 768 MB, with 512 MB for the comparison connection. These limits do not cap pandas, Excel parsing, Python allocations or total system RAM. CSV uploads move the private temporary copy into the session, avoiding a redundant copy on the same volume. The user's source path is never moved.
