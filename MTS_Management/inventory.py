"""Indexed run discovery and bounded progress/storage inspection."""

from concurrent.futures import CancelledError
from collections import deque
import math
import os
from pathlib import Path
import shutil
import time

from .data import duration_seconds, last_macro_row

from .files import attempt_directories, file_digest, locked, now, read_json, write_json
from .inventory_cache import invalidate, publish, records
from .run_records import read_run
from .runner import attempt_status, process_token, scheduler_jobs


TERMINAL_STATES = {"finished", "failed", "stopped"}


def config_metadata_stamp():
    return [[str(p), p.stat().st_mtime_ns] for p in sorted((Path(__file__).parent.parent / "campaigns").rglob("metadata.json"))]


def progress(folder, config, limit=65536):
    path = Path(folder) / "macroData.csv"
    values = last_macro_row(path, limit=limit)
    if values is None:
        return {"load": None, "fraction": None, "runtime_seconds": None, "remaining_seconds": None}
    load = float(values["load"])
    if not math.isfinite(load):
        raise ValueError(f"Non-finite load: {path}")
    fraction = ((load-config["startLoad"])/config["totalLoad"]
                if config["totalLoad"] else 1.0)
    runtime = values.get("run_time", "").strip() or None
    remaining = values.get("est_time_remaining", "").strip() or None
    stat = path.stat()
    return {"load": load, "fraction": min(1.0, max(0.0, fraction)),
            "csv_modified": stat.st_mtime, "csv_size": stat.st_size,
            "runtime": runtime, "estimated_remaining": remaining,
            "runtime_seconds": duration_seconds(runtime) if runtime is not None else None,
            "remaining_seconds": duration_seconds(remaining) if remaining is not None else None}


def estimate_size(folder, *, max_entries=10000, seconds=0.2, samples=5):
    """Count entries, stat a few files per directory/type, never follow symlinks.

    A truncated traversal reports only the covered portion. It is never labelled
    a total, and is not a statistical confidence bound.
    """
    started = time.monotonic()
    directories = deque([Path(folder)])
    groups = {}
    entries = 0
    complete = True
    while directories:
        directory = directories.popleft()
        with os.scandir(directory) as stream:
            for entry in stream:
                if entries >= max_entries or time.monotonic()-started >= seconds:
                    complete = False
                    break
                entries += 1
                if entry.is_symlink():
                    continue
                if entry.is_dir(follow_symlinks=False):
                    directories.append(Path(entry.path))
                elif entry.is_file(follow_symlinks=False):
                    suffixes = Path(entry.name).suffixes
                    kind = "".join(suffixes[-2:]) if suffixes and suffixes[-1] in {".gz", ".xz", ".bz2"} else Path(entry.name).suffix
                    key = (str(directory), kind)
                    count, sizes = groups.setdefault(key, [0, []])
                    groups[key][0] = count + 1
                    if len(sizes) < samples:
                        sizes.append(entry.stat(follow_symlinks=False).st_size)
        if not complete:
            break
    estimate = sum(count * sum(sizes)/len(sizes) for count, sizes in groups.values())
    return {"estimated_bytes": round(estimate), "coverage_complete": complete,
            "entries_visited": entries, "files_sampled": sum(len(s) for _, s in groups.values()),
            "estimated_at": now(), "method": "mean of first files per directory/suffix"}


def rebuild_index(output_root, *, keep_missing=False):
    root = Path(output_root).resolve()
    with locked(root / ".prepare.lock"):
        index_file = root / ".run-index.json"
        previous = read_json(index_file) if keep_missing and index_file.exists() else {}
        index = {}
        for folder in root.iterdir():
            if not folder.is_dir() or not (folder / "manifest.json").exists():
                continue
            config, _ = read_run(folder)
            if config.config_hash in index:
                raise ValueError(f"Duplicate configuration directories: {folder}")
            index[config.config_hash] = folder.name
        for h, name in previous.items():
            if not (root / name).exists():
                index.setdefault(h, name)
        write_json(index_file, index)
        if not keep_missing:
            invalidate(root)
    return index


def remove_missing(output_root, runs):
    root = Path(output_root).resolve()
    index_file = root / ".run-index.json"
    if not index_file.is_file():
        return []
    with locked(root / ".inventory.lock"), locked(root / ".prepare.lock"):
        index = read_json(index_file)
        removed = []
        for run in runs:
            h = run["config_hash"]
            if h in index and str(root / index[h]) == run["folder"]:
                folder = root / index[h]
                if not folder.exists() and not folder.is_symlink():
                    del index[h]
                    removed.append(h)
        if removed:
            write_json(index_file, index)
            for h in removed:
                invalidate(root, h)
    return removed


def validate_config_hashes(config_hashes):
    if not isinstance(config_hashes, list) or any(
            not isinstance(h, str) or len(h) != 64 or any(c not in "0123456789abcdef" for c in h)
            for h in config_hashes):
        raise ValueError("config_hashes requires a list of full configuration hashes")


def inventory(output_root, *, config_hash=None, config_hashes=None, refresh_sizes=False, hard_refresh=False,
              fast_refresh=False, slurm=False, include_archived=False, cancel=None, report=None):
    if fast_refresh and (hard_refresh or refresh_sizes):
        raise ValueError("Fast refresh cannot also rebuild the inventory or estimate sizes")
    if config_hashes is not None:
        if config_hash is not None:
            raise ValueError("config_hashes requires a list of full configuration hashes, without config_hash")
        validate_config_hashes(config_hashes)
        if not config_hashes:
            return []
    root = Path(output_root).resolve()
    if not root.exists():
        return []
    index_file = root / ".run-index.json"
    if not index_file.exists() or (hard_refresh and config_hash is None and config_hashes is None):
        rebuild_index(root, keep_missing=True)
    # Serialise refreshes, without blocking lifecycle invalidation or cached readers.
    if report:
        report("Waiting for inventory access")
    with locked(root / ".inventory.lock", cancel=cancel):
        queue = {}
        if slurm and (fast_refresh or hard_refresh):
            if report:
                report("Checking Slurm queue")
            queue = {job["job_id"]: job for job in scheduler_jobs()}
        rows = _inventory(root, config_hash=config_hash, config_hashes=config_hashes, refresh_sizes=refresh_sizes,
                          hard_refresh=hard_refresh, fast_refresh=fast_refresh, queue=queue,
                          cancel=cancel, report=report)
        if include_archived:
            from .archive import archived_runs
            if report:
                report("Checking archives")
            rows.extend(row for row in archived_runs(root, config_hashes)
                        if not config_hash or row["config_hash"].startswith(config_hash))
        return rows


def _inventory(root, *, config_hash, config_hashes, refresh_sizes, hard_refresh, fast_refresh,
               queue, cancel, report):
    index = read_json(root / ".run-index.json")
    if config_hash and (len(config_hash) < 20 or any(c not in "0123456789abcdef" for c in config_hash)):
        raise ValueError("Use at least the complete 20-character configuration hash")
    matches = [h for h in index if not config_hash or h.startswith(config_hash)]
    if config_hash and len(matches) > 1:
        raise ValueError("Ambiguous configuration hash")
    if config_hashes is not None:
        requested = set(config_hashes)
        matches = [h for h in index if h in requested]
    cached = records(root, hashes=matches if config_hash or config_hashes is not None else None)
    metadata = config_metadata_stamp()
    reusable_states = TERMINAL_STATES if fast_refresh else {"finished"}
    result, updates, revisions = [], [], {}
    for checked, h in enumerate(matches):
        if report:
            report("Checking simulations", checked, len(matches))
        if cancel is not None and cancel.is_set():
            raise CancelledError("Inventory aborted")
        folder = root / index[h]
        revision, row = cached.get(h, (0, None))
        revisions[h] = revision
        reusable = (not hard_refresh and not refresh_sizes and row is not None and row["folder"] == str(folder)
                    and "run_date" in row and {"runtime_seconds", "remaining_seconds"} <= row["progress"].keys()
                    and row["status"]["state"] in reusable_states and not row["queued_continuations"]
                    and row.get("settings_metadata") == metadata
                    and not any(a["status"].get("scheduler_id") in queue for a in row["attempts"]))
        if fast_refresh and reusable:
            result.append(row)
            continue
        if not folder.exists() and not folder.is_symlink():
            from .archive import ARCHIVE_MARKER, archive_root
            archive = archive_root(root)
            if (archive / ARCHIVE_MARKER).exists() and (archive / folder.name / "manifest.json").is_file():
                if read_json(archive / folder.name / "manifest.json")["config_hash"] == h:
                    continue
            missing = {"config_hash": h, "folder": str(folder), "attempt": None,
                       "campaign": (row or {}).get("campaign"), "run_date": (row or {}).get("run_date"),
                       "status": {"state": "missing"}, "termination": None,
                       "progress": {"load": None, "fraction": None}, "missing": True}
            result.append(missing)
            updates.append(missing)
            continue
        if reusable:
            result.append(row)
            continue
        config, manifest = read_run(folder)
        if config.config_hash != h:
            raise ValueError(f"Index/config mismatch: {folder}")
        requests = {attempt: read_json(attempt / "request.json") for attempt in attempt_directories(folder / "attempts")}
        attempts = sorted(requests, key=lambda p: requests[p]["created_at"])
        statuses = {a: attempt_status(a, request=requests[a], queue=queue) for a in attempts}
        manifest_path = folder / "manifest.json"
        run_date = next((statuses[a]["started_at"] for a in attempts if statuses[a].get("started_at")), None)
        if run_date is None:
            run_date = manifest.get("created_at")
        active = [a for a in attempts if statuses[a]["state"] in {"running", "stopping"}]
        queued = [a for a in attempts if statuses[a]["state"] in {"prepared", "queued"}]
        attempt = (active[-1] if active else queued[0] if queued else attempts[-1]) if attempts else None
        request = requests[attempt] if attempt else {}
        status = statuses[attempt] if attempt else {"state": "unknown"}
        if status["state"] == "running" and "scheduler_id" not in status and "pid" in status:
            status["process_alive"] = bool(status.get("process_token")) and (
                process_token(status["pid"]) == status["process_token"])
        cache = folder / ".size-estimate.json"
        if refresh_sizes:
            write_json(cache, estimate_size(folder))
        row = {"config_hash": h, "folder": str(folder), "attempt": str(attempt) if attempt else None,
                       "settings_metadata": metadata,
                       "executable": request.get("executable"), "build": request.get("build"),
                       "manifest_sha256": file_digest(manifest_path), "run_date": run_date,
                       "campaign": request.get("campaign"), "status": status,
                       "queued_continuations": len([a for a in queued if a != attempt]),
                       "attempts": [{"attempt": str(a), "status": statuses[a]} for a in attempts],
                       "termination": read_json(folder / "termination.json")["termination"]
                           if status["state"] == "finished" and (folder / "termination.json").exists() else None,
                       "progress": progress(folder, config),
                       "size": read_json(cache) if cache.exists() else None}
        result.append(row)
        updates.append(row)
    if cancel is not None and cancel.is_set():
        raise CancelledError("Inventory aborted")
    publish(root, revisions, updates, full=config_hash is None and config_hashes is None)
    return result


def resources(output_root):
    path = Path(output_root).resolve()
    while not path.exists():
        path = path.parent
    disk = shutil.disk_usage(path)
    memory = {}
    meminfo = Path("/proc/meminfo")
    if meminfo.exists():
        for line in meminfo.read_text().splitlines():
            key, value = line.split(":", 1)
            if key in {"MemTotal", "MemAvailable"}:
                memory[key] = int(value.split()[0])*1024
    return {"cpus": os.cpu_count(), "load_average": os.getloadavg(),
            "disk_free_bytes": disk.free, "disk_total_bytes": disk.total, "memory": memory}
