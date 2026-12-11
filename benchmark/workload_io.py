"""
Helpers for workload files (JSON Lines, optionally gzip-compressed).

Workloads are stored as .jsonl.gz to keep the repository small (about 80 MB
of SQL text compresses to about 4.5 MB); plain .jsonl files work too.
"""
import gzip
import os
import re


def open_workload(path, mode="r"):
    """Open a workload for text reading ("r") or writing ("w"), using gzip
    when the name ends in .gz."""
    if path.endswith(".gz"):
        return gzip.open(path, mode + "t", encoding="utf-8")
    return open(path, mode, encoding="utf-8")


def workload_name(path):
    """'dir/workload80.jsonl.gz' -> 'workload80'."""
    return re.sub(r"(\.jsonl)?(\.gz)?$", "", os.path.basename(path))
