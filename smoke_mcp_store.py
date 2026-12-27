"""Smoke test of the MCP job store + worker plumbing (no real download)."""

from __future__ import annotations

import json
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from unshackle.commands.mcp_worker import (  # noqa: E402
    FileProgressSink,
    JobStore,
    process_alive,
    worker_main,
)
import os  # noqa: E402

failures: list[str] = []

with tempfile.TemporaryDirectory() as tmp:
    store = JobStore(Path(tmp))

    # create -> read round-trip keeps the contract keys
    rec = store.create("ATVP", "umc.test.1", {"quality": 1080, "cdm": "dev1"})
    assert rec.status == "running" and rec.kind == "download"
    back = store.read(rec.job_id)
    assert back is not None and back.params == {"quality": 1080, "cdm": "dev1"}
    d = back.to_dict(full=True)
    for key in (
        "job_id",
        "kind",
        "service",
        "title_id",
        "status",
        "phase",
        "progress",
        "completed_tracks",
        "total_tracks",
        "speed",
        "output_files",
        "started_at",
        "finished_at",
        "cancel_requested",
        "params",
        "result",
    ):
        if key not in d:
            failures.append(f"to_dict missing key {key}")

    # list sees it
    assert any(r.job_id == rec.job_id for r in store.list())

    # progress sink merges + persists
    sink = FileProgressSink(back)
    sink({"phase": "downloading", "progress": 42.5, "completed_tracks": 3, "total_tracks": 21, "speed": "12 MB/s"})
    fresh = store.read(rec.job_id)
    assert fresh.progress.progress == 42.5, fresh.progress.progress
    assert fresh.progress.phase == "downloading"
    assert fresh.progress.completed_tracks == 3 and fresh.progress.total_tracks == 21
    assert fresh.status == "running"

    # bad progress key is dropped, not fatal
    sink({"not_a_field": 1})
    fresh = store.read(rec.job_id)
    assert fresh.progress.progress == 42.5

    # durable cancel flag
    assert store.request_cancel(rec.job_id)
    fresh = store.read(rec.job_id)
    assert fresh.cancel_requested is True
    # cancelling a finished job is refused
    fresh.status = "completed"
    fresh.write()
    assert store.request_cancel(rec.job_id) is False

    # reconcile: running job with a dead worker pid -> error
    dead = store.create("ITUNES", "abc123", {})
    dead.worker_pid = 999999  # almost certainly not alive
    dead.write()
    store.reconcile()
    rec_dead = store.read(dead.job_id)
    assert rec_dead.status == "error", rec_dead.status
    assert rec_dead.result and "retry_job" in (rec_dead.result.get("error") or "")

    # reconcile keeps a live worker's job running (this very process is alive)
    live = store.create("ATVP", "live.job", {})
    live.worker_pid = os.getpid()
    live.write()
    store.reconcile()
    assert store.read(live.job_id).status == "running"

    # process_alive sanity
    assert process_alive(os.getpid()) is True
    assert process_alive(None) is False
    assert process_alive(999999) is False

    # worker_main on a bogus job file exits 2
    rc = worker_main(Path(tmp) / "missing.json")
    if rc != 2:
        failures.append(f"worker_main(missing) returned {rc}, expected 2")

    # the JSON on disk is valid and has the worker_log pointer
    data = json.loads((Path(tmp) / f"{rec.job_id}.json").read_text(encoding="utf-8"))
    assert data["job_file"].endswith(f"{rec.job_id}.json")

print("failures:", failures)
sys.exit(1 if failures else 0)
