"""Installed runtime diagnostics, not a readiness certification."""
import importlib.metadata as md
import platform
import sys
import pyarrow as pa
import polars as pl
import numpy as np
import scipy

def versions():
    return {n: md.version(n) for n in ("pyarrow", "polars", "numpy", "scipy", "tzdata", "matplotlib")}

def capabilities():
    from .planner import OP_REGISTRY
    return {"schema_version": 1, "operations": [
        {"id": "doctor", "version": 1, "parameters": {}, "description": "Typed local diagnostic"},
        *[{"id":name,**spec} for name,spec in OP_REGISTRY.items()]
    ], "runtime": {"network_required": False, "gpu_required": False}}

def doctor():
    if sys.version_info[:2] not in {(3, 11), (3, 12)}:
        raise RuntimeError("Python 3.11 or 3.12 is required")
    table = pa.table({"station": pa.array(["synthetic-A", "synthetic-B"], type=pa.string()),
                      "count": pa.array([1, None], type=pa.int64())})
    frame = pl.from_arrow(table)
    return {"status": "ok", "python": platform.python_version(),
            "platform": platform.platform(), "versions": versions(),
            "threads": {"arrow_cpu": pa.cpu_count(), "polars": pl.thread_pool_size()},
            "diagnostic": {"rows": table.num_rows, "fields": [{"name": f.name, "type": str(f.type),
                          "nullable": f.nullable} for f in table.schema],
                          "observed_count": int(frame["count"].count()),
                          "numpy_sum": int(np.sum(np.array([1], dtype=np.int64)))},
            "optional": {"browser": _present("playwright")}}

def _present(name):
    try:
        md.version(name)
        return True
    except md.PackageNotFoundError:
        return False
