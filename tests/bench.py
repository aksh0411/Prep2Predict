"""Local synthetic benchmark. Optional rows:width pairs for wide-file runs."""
import ctypes
import json
from pathlib import Path
import sys
import tempfile
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from backend.pipelines.large_engine import DuckDBSessionStore


def peak_mb():
    if sys.platform == 'win32':
        class Counters(ctypes.Structure):
            _fields_ = [('cb', ctypes.c_uint32), ('faults', ctypes.c_uint32), ('peak', ctypes.c_size_t),
                        ('rest', ctypes.c_size_t * 7)]
        info = Counters()
        if ctypes.windll.psapi.GetProcessMemoryInfo(ctypes.c_void_p(-1),
                                                    ctypes.byref(info), ctypes.sizeof(info)):
            return round(info.peak / 2**20)
    else:
        import resource
        return round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / (2**20 if sys.platform == 'darwin' else 1024))


def run(rows, width):
    store = DuckDBSessionStore()
    with tempfile.TemporaryDirectory(prefix="dc_bench_") as tmp:
        path = Path(tmp) / "input.csv"
        pad = "x" * width
        with path.open('w', encoding='utf-8', newline='') as f:
            f.write("id,a,b,c,cat,note\n")
            for i in range(rows):
                f.write(f"{i:08},{i%500},{(3*i)%100},{i*0.5},G{i%8},{'  ' if i%50==0 else ''}note{pad}\n")
        stats = dict(rows=rows, input_bytes=path.stat().st_size)
        def timed(label, fn):
            start = time.perf_counter()
            result = fn()
            stats[label] = round(time.perf_counter()-start, 3)
            if width:
                print(label, stats[label], "seconds", peak_mb(), "MiB peak", flush=True)
            return result
        try:
            s = timed("load_profile", lambda: store.create_from_file(path))
            timed("three_responses", lambda: [s.build_response_payload() for _ in range(3)])
            timed("noop", lambda: s.apply_action({"action":"drop-null-rows"}))
            assert not s.undo_stack
            action = {"action":"trim","columns":["note"]}
            preview = timed("preview", lambda: s.preview_action(action))
            assert preview['impacts']['cells_modified'] == (rows+49)//50
            timed("apply", lambda: s.apply_action(action))
            output = timed("export", lambda: s.export_to_file("csv"))[0]
            assert output.stat().st_size and s.row_count()==rows
            with output.open("rb") as f:
                assert f.readline().strip() == b"id,a,b,c,cat,note"
                for i, line in enumerate(f):
                    assert line.strip() == f"{i:08},{i%500},{(3*i)%100},{i*0.5},G{i%8},note{pad}".encode()
                assert i+1 == rows
            stats["session_mb_after_export"] = round(sum(p.stat().st_size for p in s.work_dir.rglob("*") if p.is_file())/2**20, 2)
            assert timed("undo", s.undo)
            stats["process_peak_mb"] = peak_mb()
            print(json.dumps(stats),flush=True)
        finally:
            store.close_all()


if __name__ == '__main__':
    for size in sys.argv[1:] or ["1000", "100000"]:
        n, _, width = size.partition(":")
        run(int(n), int(width or 0))


