"""Keep DuckDB tables, history and Parquet files in sync on failure."""
from contextlib import contextmanager
from pathlib import Path


def _remove(path: Path):
    try:
        path.unlink(missing_ok=True)
    except OSError:
        pass  # Session cleanup retries these files.


class AtomicSession:
    _pending_deletes = None

    def _discard(self, path):
        if self._pending_deletes is None:
            _remove(path)
        else:
            self._pending_deletes.add(path)

    @contextmanager
    def atomic(self):
        with self._lock:
            if self._pending_deletes is not None:
                yield
                return
            # Metadata objects are replaced, lists (including journal/stacks) mutated.
            before = {k: list(v) if isinstance(v, list) else v for k, v in vars(self).items()}
            prior_files = set(self.work_dir.glob("snap_*.parquet"))
            self.con.execute("BEGIN TRANSACTION")
            self._pending_deletes = set()
            try:
                yield
                self.con.execute("COMMIT")
            except BaseException:
                try:
                    self.con.execute("ROLLBACK")
                finally:
                    self.__dict__.update(before)
                    self._pending_deletes = None
                    for path in set(self.work_dir.glob("snap_*.parquet")) - prior_files:
                        _remove(path)
                raise
            else:
                for path in self._pending_deletes:
                    _remove(path)
                self._pending_deletes = None

