# Next engineering work

1. Add explicit delimiter and header previews, plus an import reconciliation view for malformed records.
2. Add cancellable jobs and progress for long operations. Measure disk, elapsed time and process memory at 250 MB, 500 MB and 1 GB before publishing capacity claims.
3. Provide a streamed, complete row ledger for workloads where sampled audit details are insufficient.
4. Evaluate durable local recovery with explicit retention and deletion controls. Current recovery is limited to a live session.
5. Split profiling, exports and comparison from the large engine in small steps with parity tests. Expand keyboard and narrow-screen checks.
