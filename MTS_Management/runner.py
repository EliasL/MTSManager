"""A single execution path for foreground, detached and Slurm simulations."""

from concurrent.futures import ThreadPoolExecutor, as_completed
import getpass
import os
from pathlib import Path
import shlex
import signal
import socket
import subprocess
import sys
from tempfile import TemporaryDirectory
import threading
import time
import uuid

from .config import Config, CONTI_PARAMETERS, validate_driven_edge
from .data import last_macro_row
from .errors import ExpectedError
from .files import attempt_directories, digest, file_digest, locked, now, read_json, write_json
from .initial_mesh import MESH_FILE, mesh_bytes, mesh_checksum, verify_mesh
from .journal import Journal
from .inventory_cache import invalidate as invalidate_inventory
from .provenance import (
    executable_identity, scripts_identity, retain_executable,
    supports_conti_parameters, supports_current_configuration, supports_initial_mesh,
)
from .run_records import read_run_for_execution

PACKAGE_ROOT = Path(__file__).resolve().parent.parent
ACTIVE = {"prepared", "queued", "running", "stopping"}
MOVED_OUTPUT = ".mts-output-moved"
_PRINT_LOCK = threading.Lock()


def process_token(pid):
    result = subprocess.run(["ps", "-p", str(pid), "-o", "stat=", "-o", "lstart="],
                            capture_output=True, text=True, check=False)
    if result.returncode != 0:
        return None
    state, started = result.stdout.strip().split(maxsplit=1)
    return None if state.startswith("Z") else started


def python_command(*args):
    return [sys.executable, "-u", "-m", "MTS_Management", *map(str, args)]


def cpu_allocation():
    if not hasattr(os, "sched_getaffinity"):
        return None
    cpus = sorted(os.sched_getaffinity(0))
    cores = set()
    for cpu in cpus:
        topology = Path(f"/sys/devices/system/cpu/cpu{cpu}/topology")
        cores.add((int((topology/"physical_package_id").read_text()),
                   int((topology/"core_id").read_text())))
    return {"logical_cpus": cpus, "physical_core_ids": sorted(cores),
            "physical_cores": len(cores)}


def attempt_log_tail(attempt):
    for name in ("stdout.log", "launcher.log"):
        try:
            with (attempt / name).open("rb") as stream:
                stream.seek(max(0, os.fstat(stream.fileno()).st_size - 65536))
                return stream.read(65536).decode(errors="replace")
        except FileNotFoundError:
            continue
    return ""


def failure_status(attempt, status, **fields):
    reason = None
    text = (str(status.get("error", "")) + "\n" + attempt_log_tail(attempt)).lower()
    if any(message in text for message in ("no space left on device", "disk quota exceeded", "enospc")):
        reason = "storage space"
    elif fields.get("scheduler_state") == "OUT_OF_MEMORY" or "out of memory" in text or "std::bad_alloc" in text:
        reason = "out of memory"
    return status | fields | {"state": "failed", "failure_reason": reason}


def scheduler_jobs():
    result = subprocess.run(["squeue", "--noheader", "--user", getpass.getuser(),
                             "--format=%i|%T|%j|%M|%R"],
                            capture_output=True, text=True, check=True, timeout=15)
    rows = []
    for line in result.stdout.splitlines():
        job, state, name, elapsed, reason = line.split("|", 4)
        rows.append(dict(job_id=job.strip(), state=state.strip(), name=name.strip(),
                         elapsed=elapsed.strip(), reason=reason.strip().removeprefix("(").removesuffix(")")))
    return rows


def attempt_status(attempt, *, request=None, queue=None):
    """Read both historical worker records and direct process/scheduler evidence."""
    attempt = Path(attempt)
    status = read_json(attempt / "status.json")
    if request is None:
        request = read_json(attempt / "request.json")
    job = (queue or {}).get(status.get("scheduler_id"))
    if job and (job["state"] == "REQUEUE_HOLD" or
                (job["state"] == "PENDING" and job["reason"] in {"JobHeldUser", "JobHeldAdmin", "JobHoldMaxRequeue"})):
        status = status | {"scheduler_hold": True}
    if not request.get("command"):
        return failure_status(attempt, status) if status["state"] == "failed" else status
    exitfile = attempt / "exitcode"
    receipt = exitfile.read_text().strip() if exitfile.exists() else ""
    if receipt:
        code = int(receipt)
        return (failure_status(attempt, status, returncode=code) if code else
                status | {"state": "finished", "returncode": code})
    if job_id := status.get("scheduler_id"):
        state = job["state"] if job else scheduler_state(job_id)
        if state:
            mapped = {"COMPLETED": "finished", "RUNNING": "running", "PENDING": "queued",
                      "CANCELLED": "stopped", "TIMEOUT": "stopped", "PREEMPTED": "stopped",
                      "COMPLETING": "running", "CONFIGURING": "queued", "SUSPENDED": "running",
                      "REQUEUED": "queued", "REQUEUE_HOLD": "queued"}
            if state in SCHEDULER_TERMINAL and state not in mapped:
                return failure_status(attempt, status, scheduler_state=state)
            return status | {"state": mapped.get(state, "unknown"), "scheduler_state": state}
    elif status.get("launcher_pid"):
        token = status.get("launcher_token")
        alive = bool(token) and process_token(status["launcher_pid"]) == token
        if alive:
            return status | {"state": "running", "process_alive": True}
        if status["state"] == "stopped":
            return status | {"process_alive": False}
        return failure_status(attempt, status, process_alive=False)
    return failure_status(attempt, status) if status["state"] == "failed" else status


def completed_run(folder, config):
    path = folder / "termination.json"
    if not path.is_file():
        return False
    summary = read_json(path)["termination"]
    row = last_macro_row(folder / "macroData.csv")
    return row is not None and (summary["targetsMet"] or
                                float(row["load"]) >= config["startLoad"] + config["totalLoad"])


class RunConflict(ExpectedError):
    """An existing run prevents a fresh launch."""


def run_conflict(folder, statuses=()):
    if any(status["state"] in ACTIVE for status in statuses):
        return RunConflict(f"A run with these settings is active in {folder}. Wait for it to finish or stop the attempt.")
    return RunConflict(f"A run with these settings already exists in {folder}. "
                       "Choose different settings or use a separate output root.")


def find_fresh_conflict(output_root, config, label=None):
    root = Path(output_root).resolve()
    index = root / ".run-index.json"
    indexed = read_json(index).get(config.config_hash) if index.is_file() else None
    for name in (indexed, config.folder_name(label)):
        if name:
            folder = root / name
            if folder.exists() or folder.is_symlink():
                attempts = folder / "attempts"
                statuses = [attempt_status(p.parent) for p in attempts.glob("*/status.json")] \
                    if not folder.is_symlink() and attempts.is_dir() else []
                return str(run_conflict(folder, statuses))
    return ""


def validate_execution_build(config, build):
    if CONTI_PARAMETERS & config.as_dict().keys() and not supports_conti_parameters(build):
        raise ExpectedError("Rebuild MTS2D at the execution site to use Conti material overrides.")
    if config["initialMeshSha256"] and not supports_initial_mesh(build):
        raise ExpectedError("Build MTS2D at the execution site to use a custom initial mesh.")
    if not supports_current_configuration(build):
        raise ExpectedError("Build MTS2D at the execution site to use the current configuration.")
    if config["energyFunction"] == "conti2Phase" and not build.get("conti_2_phase"):
        raise ExpectedError("Rebuild MTS2D at the execution site to use Conti2Phase.")
    if config["energyFunction"] == "triangularCubic" and not build.get("triangular_cubic"):
        raise ExpectedError("Rebuild MTS2D at the execution site to use triangularCubic.")
    if (config["reconnectionMethod"] == "delaunay" and
            (config["boundary"] not in {"periodic", "periodicAnchored"} or
             config["initialMeshSha256"] or min(config["rows"], config["cols"]) < 3) and
            not build.get("constrained_delaunay")):
        raise ExpectedError("Rebuild MTS2D at the execution site to use Delaunay with these mesh options.")


def prepare(config, *, executable, output_root, state_dir, campaign="AdHoc", label=None,
            checkpoint=None, site="local", environment=None, after=None, continuation=None,
            resume_selection=None, initial_mesh=None, skip_completed=False, log=None):
    if initial_mesh is not None and mesh_checksum(initial_mesh) != config["initialMeshSha256"]:
        raise ExpectedError("The initial mesh checksum differs from config.conf.")
    if initial_mesh is not None and (checkpoint or continuation is not None):
        raise ExpectedError("A checkpoint continuation uses its original initial mesh.")
    if continuation is not None and (checkpoint or after):
        raise ValueError("Choose either a new continuation folder or an existing run to resume")
    if resume_selection is not None and (checkpoint != "latest" or after):
        raise ValueError("A selected run must resume from its latest checkpoint")
    if checkpoint:
        root = Path(output_root).resolve()
        index_path = root / ".run-index.json"
        index = read_json(index_path) if index_path.exists() else {}
        if config.config_hash in index:
            prior = root / index[config.config_hash] / "attempts"
            if resume_selection is not None and not prior.is_dir():
                raise ExpectedError("The run's attempt records are missing. Refresh Monitor data.")
            requests = [read_json(p / "request.json") for p in attempt_directories(prior)]
            if requests:
                executable = max(requests, key=lambda r: r["created_at"])["executable"]
    output_root = Path(output_root).resolve()
    output_root.mkdir(parents=True, exist_ok=True)
    resume_latest = checkpoint == "latest"
    checkpoint = Path(checkpoint).resolve() if checkpoint and not resume_latest else None
    after = Path(after).resolve() if after else None
    if resume_latest and not config["writeDumps"] and not config["checkpointInterval"]:
        raise ValueError("Latest-checkpoint resume requires dumps or periodic checkpoints")
    if checkpoint and not checkpoint.is_file():
        raise FileNotFoundError(checkpoint)
    with locked(output_root / ".prepare.lock"):
        if (output_root / MOVED_OUTPUT).is_file():
            raise ExpectedError("This output directory moved. Reload the site settings before submitting.")
        index_path = output_root / ".run-index.json"
        index = read_json(index_path) if index_path.exists() else {}
        folder = output_root / config.folder_name(label)
        matches = [p for h, p in index.items() if h.startswith(config.config_hash[:20])]
        if any(h != config.config_hash and h.startswith(config.config_hash[:20]) for h in index):
            raise ValueError("Truncated hash collision; extend the naming scheme")
        indexed = output_root / matches[0] if matches else None
        if indexed is not None and (indexed.exists() or indexed.is_symlink() or checkpoint or resume_latest):
            folder = output_root / matches[0]
        if folder.is_symlink():
            raise run_conflict(folder)
        manifest_path = folder / "manifest.json"
        if resume_selection is not None:
            from .continuation import checkpoint_files, source_run
            if str(folder) != resume_selection["folder"] or not matches:
                raise ExpectedError("The run is no longer registered here. Refresh Monitor data.")
            with source_run(output_root, resume_selection, verify_inactive=True) as (_, saved):
                attempts = attempt_directories(folder / "attempts")
                latest = max(attempts, key=lambda a: read_json(a / "request.json")["created_at"], default=None)
                if latest is None or attempt_status(latest)["state"] not in {"failed", "stopped"}:
                    raise ExpectedError("Select a run whose latest attempt failed or stopped.")
                if saved.as_dict() != config.as_dict():
                    raise ExpectedError("The saved configuration changed. Refresh Monitor data.")
                checkpoint_files(folder)
        if continuation is not None and (folder.exists() or folder.is_symlink()):
            raise run_conflict(folder)
        if after:
            if not resume_latest or after.parent != folder / "attempts":
                raise ValueError("A continuation must resume the same run's latest checkpoint")
            attempts = sorted(attempt_directories(folder / "attempts"),
                              key=lambda a: read_json(a / "request.json")["created_at"])
            if after != attempts[-1] or not read_json(after / "status.json").get("scheduler_id"):
                raise ValueError("Chain predecessor must be the latest submitted Slurm attempt")
        existing = manifest_path.exists()
        if existing:
            saved, old = read_run_for_execution(folder)
            if saved.config_hash != config.config_hash or saved.as_dict() != config.as_dict():
                raise ValueError(f"Run manifest/configuration mismatch: {folder}")
            previous_statuses = [attempt_status(a) for a in attempt_directories(folder / "attempts")]
            if checkpoint is None and not resume_latest:
                if skip_completed and not any(status["state"] in ACTIVE for status in previous_statuses) and completed_run(folder, saved):
                    return None
                raise run_conflict(folder, previous_statuses)
            for status in previous_statuses:
                if status["state"] in ACTIVE and not after:
                    raise RuntimeError(f"An active attempt already exists in {folder / 'attempts'}")
        else:
            if folder.exists() or folder.is_symlink():
                raise run_conflict(folder)
            from .archive import archived_runs
            archived = archived_runs(output_root, {config.config_hash})
            if archived:
                archived_folder = Path(archived[0]["folder"])
                saved, _ = read_run_for_execution(archived_folder)
                if saved.config_hash != config.config_hash:
                    raise ValueError(f"Archived manifest/configuration mismatch: {archived_folder}")
                if skip_completed and completed_run(archived_folder, saved):
                    return None
                raise RunConflict(f"Restore the archived run and rebuild the inventory before launching: {archived_folder}")
            if checkpoint is not None or resume_latest:
                raise ValueError("Resume requires the original managed output folder and configuration")
            if continuation is None:
                validate_driven_edge(config.as_dict())
        executable = retain_executable(executable, Path(state_dir).resolve().parent / "executables")
        build = executable_identity(executable)
        if continuation is not None and build.get("execution_interface") != "folder-v1":
            raise ValueError("Load further requires a current folder-based MTS2D build")
        if resume_selection is not None and build.get("execution_interface") != "folder-v1":
            raise ExpectedError("Resume requires a retained build with folder-based checkpoint loading.")
        validate_execution_build(config, build)
        from .campaign import record_executable
        record_executable(campaign, site, executable)
        identity = {"config_hash": config.config_hash, "settings": config.as_dict(),
                    "executable_sha256": build["executable_sha256"]}
        if existing:
            if old["executable_sha256"] != identity["executable_sha256"]:
                raise ValueError("Output belongs to a different executable; use another output root")
            verify_mesh(folder, config)
        else:
            manifest = identity | {"format": 1, "created_at": now(), "campaign": campaign, "build": build}
            if continuation is not None:
                from .continuation import stage
                with TemporaryDirectory(prefix=".continuation-", dir=output_root) as temporary:
                    staged = Path(temporary) / folder.name
                    staged.mkdir()
                    record = stage(output_root, staged, config, continuation, log=log or print)
                    (staged / "config.conf").write_text(config.text(folder.name))
                    write_json(staged / "manifest.json", manifest | {"continuation": record})
                    staged.rename(folder)
                checkpoint = folder / record["saved_checkpoint"]
                resume_latest = True
            elif config["initialMeshSha256"]:
                if initial_mesh is None:
                    raise ExpectedError(f"Supply {MESH_FILE} with the custom run configuration.")
                with TemporaryDirectory(prefix=".initial-mesh-", dir=output_root) as temporary:
                    staged = Path(temporary) / folder.name
                    staged.mkdir()
                    (staged / MESH_FILE).write_bytes(mesh_bytes(initial_mesh))
                    (staged / "config.conf").write_text(config.text(folder.name))
                    write_json(staged / "manifest.json", manifest)
                    staged.rename(folder)
            else:
                folder.mkdir()
                (folder / "config.conf").write_text(config.text(folder.name))
                write_json(manifest_path, manifest)
        if checkpoint and not checkpoint.is_relative_to(folder):
            raise ValueError("Resume checkpoint must belong to this run")
        invalidate_inventory(output_root, config.config_hash)
        attempt_id = uuid.uuid4().hex
        attempt = folder / "attempts" / attempt_id
        attempt.mkdir(parents=True)
        inputs = None
        if checkpoint:
            checksum = record["checkpoint"]["sha256"] if continuation is not None else file_digest(checkpoint)
            inputs = {"checkpoint": str(checkpoint), "sha256": checksum}
        run_identity = digest({"config": config.config_hash, "executable": build["executable_sha256"],
                               "input": inputs["sha256"] if inputs else None})
        request = {"attempt_id": attempt_id, "run_identity": run_identity,
                   "config_hash": config.config_hash, "campaign": campaign,
                   "site": site, "host": socket.gethostname(), "output_folder": str(folder),
                   "state_dir": str(Path(state_dir).resolve()), "executable": str(executable),
                   "build": build, "scripts": scripts_identity(), "input": inputs,
                   "resume_latest": resume_latest, "predecessor": str(after) if after else None,
                   "environment": dict(environment or {}),
                   "created_at": now()}
        if build.get("execution_interface") == "folder-v1":
            command = [str(executable), str(folder), "--resume"]
            if inputs and continuation is None:
                command = [str(executable), "-c", str(folder / "config.conf"),
                           "-o", str(folder.parent), "-d", inputs["checkpoint"]]
            request.update(command=command, cwd=str(folder),
                           environment=dict(environment or {}) | {"OMP_NUM_THREADS": str(config["nrThreads"])})
        write_json(attempt / "request.json", request)
        write_json(attempt / "status.json", {"state": "prepared", "updated_at": now()})
        index[config.config_hash] = folder.name
        write_json(index_path, index)
        Journal(state_dir).append("requested", **event_fields(request))
        return attempt


def event_fields(request):
    return {k: request[k] for k in ("attempt_id", "run_identity", "config_hash", "campaign",
                                   "site", "output_folder")}


SCHEDULER_TERMINAL = {"COMPLETED", "FAILED", "CANCELLED", "TIMEOUT", "OUT_OF_MEMORY",
                      "PREEMPTED", "NODE_FAIL", "BOOT_FAIL", "DEADLINE", "REVOKED"}


def scheduler_state(job_id):
    accounting = subprocess.run(["sacct", "-X", "-n", "-P", "-j", job_id,
                                 "--format=JobIDRaw,State"], capture_output=True, text=True, check=True)
    rows = [row.split("|") for row in accounting.stdout.splitlines()]
    return next((r[1].split()[0].rstrip("+") for r in rows if r[0] == job_id), None)


def set_status(attempt, state, **fields):
    attempt = Path(attempt)
    with locked(attempt / ".status.lock"):
        status = read_json(attempt / "status.json")
        if status["state"] == "finished" and state != "finished":
            request = read_json(attempt / "request.json")
            invalidate_inventory(attempt.parents[2], request["config_hash"])
        status.update(fields, state=state, updated_at=now())
        write_json(attempt / "status.json", status)
    request = read_json(attempt / "request.json")
    Journal(request["state_dir"]).append(state, **event_fields(request), **fields)


def _launch_fields(attempt, request):
    return {"attempt": str(attempt), "attempt_id": request["attempt_id"],
            "output_folder": request["output_folder"],
            "executable": request["executable"], "build": request["build"]}


def launch(attempt, *, mode="foreground", slurm=None, setup=""):
    attempt = Path(attempt).resolve()
    request = read_json(attempt / "request.json")
    result_fields = _launch_fields(attempt, request)
    cmd = python_command("_execute", attempt)
    if request.get("command"):
        script = attempt / "submit.sh"
        text = "#!/bin/bash\nset -euo pipefail\n" + setup + "\n"
        text += "cd " + shlex.quote(request["cwd"]) + "\n"
        text += "".join("export " + k + "=" + shlex.quote(v) + "\n" for k, v in request["environment"].items())
        command = shlex.join(request["command"])
        if mode == "slurm":
            text += "exec " + command + "\n"
        else:
            temporary = shlex.quote(str(attempt / "exitcode.tmp"))
            destination = shlex.quote(str(attempt / "exitcode"))
            text += ("set +e\n" + command + "\ncode=$?\nif printf '%s\\n' \"$code\" > "
                     + temporary + "; then\n  mv " + temporary + " " + destination + "\nfi\nexit \"$code\"\n")
        script.write_text(text)
        cmd = ["bash", str(script)]
    try:
        if mode == "foreground":
            if request.get("command"):
                with (attempt / "stdout.log").open("ab") as log:
                    subprocess.run(cmd, stdout=log, stderr=subprocess.STDOUT, check=True)
            else:
                execute(attempt)
            return result_fields | {"state": "finished"}
        if mode == "detached":
            with (attempt / ("stdout.log" if request.get("command") else "launcher.log")).open("ab") as log:
                process = subprocess.Popen(cmd, cwd=PACKAGE_ROOT, stdout=log, stderr=subprocess.STDOUT,
                                           stdin=subprocess.DEVNULL, start_new_session=True)
            # Reap it if this caller stays alive; detachment still survives caller exit.
            threading.Thread(target=process.wait, daemon=True).start()
            with locked(attempt / ".status.lock"):
                status = read_json(attempt / "status.json")
                write_json(attempt / "status.json", status | {
                    "launcher_pid": process.pid, "launcher_token": process_token(process.pid)})
            return result_fields | {"pid": process.pid}
        if mode != "slurm":
            raise ValueError(f"Unknown execution mode: {mode}")
        slurm = slurm or {}
        allowed = {"time", "partition", "account", "qos", "mem", "cpus-per-task"}
        if slurm.keys() - allowed:
            raise ValueError(f"Unknown Slurm options: {slurm.keys() - allowed}")
        request = read_json(attempt / "request.json")
        threads = Config.read(Path(request["output_folder"]) / "config.conf")["nrThreads"]
        if int(slurm.get("cpus-per-task", threads)) < threads:
            raise ValueError("Slurm CPU allocation is smaller than nrThreads")
        args = ["sbatch", "--parsable", f"--job-name={Path(request['output_folder']).name}",
                f"--output={attempt / ('stdout.log' if request.get('command') else 'launcher.log')}", "--nodes=1", "--ntasks=1"]
        if request.get("predecessor"):
            predecessor = read_json(Path(request["predecessor"]) / "status.json")["scheduler_id"]
            args += [f"--dependency=afterany:{predecessor}"]
        args += [f"--{k}={v}" for k, v in ({"cpus-per-task": threads} | slurm).items()]
        script = attempt / "submit.sh"
        if not request.get("command"):
            script.write_text("#!/bin/bash\nset -euo pipefail\n" + setup + "\ncd " +
                              shlex.quote(str(PACKAGE_ROOT)) + "\nexec " + shlex.join(cmd) + "\n")
        # Mark pending before sbatch: a fast scheduler may start the worker immediately.
        set_status(attempt, "queued", slurm={"cpus-per-task": threads} | slurm,
                   predecessor=request.get("predecessor"))
        result = subprocess.run(args + [str(script)], capture_output=True, text=True, check=True)
        job_id = result.stdout.strip().split(";", 1)[0]
        if not job_id.isdigit():
            raise RuntimeError(f"Unrecognized sbatch response: {result.stdout!r}")
        # Preserve a worker state that may already have advanced past queued.
        with locked(attempt / ".status.lock"):
            status = read_json(attempt / "status.json")
            write_json(attempt / "status.json", status | {"scheduler_id": job_id})
        Journal(request["state_dir"]).append("submitted", **event_fields(request), scheduler_id=job_id)
        return result_fields | {"scheduler_id": job_id}
    except BaseException as error:
        if read_json(attempt / "status.json")["state"] in {"prepared", "queued"}:
            set_status(attempt, "failed", error=str(error))
        raise


def execute(attempt):
    attempt = Path(attempt).resolve()
    request = read_json(attempt / "request.json")
    folder = Path(request["output_folder"])
    if request.get("command"):
        raise ValueError("Direct attempts run their saved submit.sh, not _execute")
    with locked(folder / ".run.lock", blocking=False):
        if read_json(attempt / "status.json")["state"] not in {"prepared", "queued"}:
            raise RuntimeError("Attempt has already executed or was cancelled")
        child = None
        previous_handlers = {}
        try:
            if read_json(attempt / "status.json")["state"] not in {"prepared", "queued"}:
                raise RuntimeError("Attempt has already executed or was cancelled")
            config, _ = read_run_for_execution(folder)
            if config.config_hash != request["config_hash"]:
                raise ValueError("Configuration changed after submission")
            if executable_identity(request["executable"]) != request["build"]:
                raise ValueError("Executable/build manifest changed after submission")
            execution_scripts = scripts_identity()
            if request.get("predecessor"):
                previous = Path(request["predecessor"])
                job = read_json(previous / "status.json")["scheduler_id"]
                accounting = subprocess.run(["sacct", "-X", "-n", "-P", "-j", job,
                    "--format=JobIDRaw,State"], capture_output=True, text=True, check=True)
                rows = [line.split("|") for line in accounting.stdout.splitlines()]
                state = next((r[1].split()[0] for r in rows if r[0] == job), None)
                if state not in {"COMPLETED", "TIMEOUT", "PREEMPTED", "NODE_FAIL"}:
                    raise RuntimeError(f"Cannot continue after Slurm job {job}: {state}")
                if read_json(previous / "status.json")["state"] in ACTIVE:
                    set_status(previous, "stopped", scheduler_terminal_state=state,
                               reason="Previous allocation ended before its worker recorded an outcome")
            if request.get("resume_latest"):
                dumps = list((folder / "dumps").glob("*.xml.gz"))
                if not dumps:
                    raise FileNotFoundError(f"No checkpoint available to resume in {folder / 'dumps'}")
                checkpoint = max(dumps, key=lambda p: p.stat().st_mtime_ns).resolve()
                if not checkpoint.is_relative_to(folder):
                    raise ValueError("Latest checkpoint must belong to this run")
                request["input"] = {"checkpoint": str(checkpoint), "sha256": file_digest(checkpoint)}
                request["run_identity"] = digest({"config": config.config_hash,
                    "executable": request["build"]["executable_sha256"],
                    "input": request["input"]["sha256"]})
                write_json(attempt / "request.json", request)
                Journal(request["state_dir"]).append("checkpoint_selected", **event_fields(request),
                                                    input=request["input"])
            cmd = [request["executable"], "-c", str(folder / "config.conf"), "-o", str(folder.parent)]
            if request["input"]:
                item = request["input"]
                if file_digest(item["checkpoint"]) != item["sha256"]:
                    raise ValueError("Checkpoint changed after submission")
                cmd += ["-d", item["checkpoint"]]
            environment = os.environ | request["environment"] | {"OMP_NUM_THREADS": str(config["nrThreads"])}
            allocation = cpu_allocation()
            if (environment.get("OMP_PLACES") == "cores" and allocation is not None
                    and allocation["physical_cores"] < config["nrThreads"]):
                raise RuntimeError("Allocated physical cores are fewer than nrThreads")
            def interrupted(signum, frame):
                raise InterruptedError(f"Received signal {signum}")

            if threading.current_thread() is threading.main_thread():
                for sig in (signal.SIGTERM, signal.SIGINT):
                    previous_handlers[sig] = signal.signal(sig, interrupted)
            with locked(attempt / ".status.lock"):
                status = read_json(attempt / "status.json")
                if status["state"] not in {"prepared", "queued"}:
                    raise RuntimeError("Attempt was cancelled before execution")
                child = subprocess.Popen(cmd, cwd=folder, env=environment, stdout=subprocess.PIPE,
                                         stderr=subprocess.STDOUT, start_new_session=True)
                fields = {"pid": child.pid, "process_token": process_token(child.pid),
                          "runner_pid": os.getpid(), "runner_token": process_token(os.getpid()),
                          "command": cmd, "started_at": now(), "execution_scripts": execution_scripts}
                fields.update(cpu_allocation=allocation,
                              environment={k: v for k, v in environment.items()
                                           if k.startswith(("OMP_", "GOMP_", "KMP_"))})
                write_json(attempt / "status.json", status | fields | {"state": "running", "updated_at": now()})
                Journal(request["state_dir"]).append("running", **event_fields(request), **fields)
            tag = folder.name.split("[")[0] + ":" + config.config_hash[:8]
            buffer = bytearray()
            with (attempt / "stdout.log").open("ab", buffering=0) as log:
                while block := os.read(child.stdout.fileno(), 4096):
                    log.write(block)
                    for ch in block:
                        buffer.append(ch)
                        if ch in (10, 13):
                            with _PRINT_LOCK:
                                print(f"[{tag}] {buffer.decode(errors='replace').rstrip()}", flush=True)
                            buffer.clear()
                if buffer:
                    with _PRINT_LOCK:
                        print(f"[{tag}] {buffer.decode(errors='replace')}", flush=True)
            code = child.wait()
            if code:
                raise subprocess.CalledProcessError(code, cmd)
            set_status(attempt, "finished", returncode=code, finished_at=now())
        except BaseException as error:
            if child is not None and child.poll() is None:
                os.killpg(child.pid, signal.SIGTERM)
                try:
                    child.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    os.killpg(child.pid, signal.SIGKILL)
                    child.wait()
            state = "stopped" if isinstance(error, (InterruptedError, KeyboardInterrupt)) else "failed"
            if child is not None or read_json(attempt / "status.json")["state"] != "stopped":
                set_status(attempt, state, error=str(error),
                           returncode=child.returncode if child else None, finished_at=now())
            raise
        finally:
            if child is not None and child.stdout is not None:
                child.stdout.close()
            for sig, handler in previous_handlers.items():
                signal.signal(sig, handler)


def run(config, *, mode="foreground", slurm=None, **options):
    """Prepare and execute one local job; remote callers use cluster.submit."""
    return launch(prepare(config, **options), mode=mode, slurm=slurm)


def stop(attempt):
    attempt = Path(attempt).resolve()
    with locked(attempt / ".status.lock"):
        status = attempt_status(attempt)
        state = "stopped"
        if status["state"] not in ACTIVE:
            raise ValueError(f"Attempt is already {status['state']}")
        if "scheduler_id" in status:
            cancelled = subprocess.run(["scancel", status["scheduler_id"]], capture_output=True, text=True)
            if cancelled.returncode == 0 and status["state"] in {"running", "stopping"}:
                state = "stopping"
            elif cancelled.returncode:
                # A worker killed by the scheduler may have no final journal event.
                observed = scheduler_state(status["scheduler_id"])
                if observed not in SCHEDULER_TERMINAL:
                    raise RuntimeError(f"Cannot cancel/confirm job state: {cancelled.stderr}")
                status["scheduler_terminal_state"] = observed
        elif read_json(attempt / "request.json").get("command"):
            token = status.get("launcher_token")
            if status.get("launcher_pid") and token and process_token(status["launcher_pid"]) == token:
                os.killpg(status["launcher_pid"], signal.SIGTERM)
        elif status["state"] == "running":
            if (not status.get("runner_token") or
                    process_token(status["runner_pid"]) != status["runner_token"]):
                # Recover a run whose wrapper was killed; never signal a reused PID.
                if status.get("process_token") and process_token(status["pid"]) == status["process_token"]:
                    os.killpg(status["pid"], signal.SIGTERM)
                    deadline = time.monotonic()+5
                    while process_token(status["pid"]) == status["process_token"]:
                        if time.monotonic() >= deadline:
                            os.killpg(status["pid"], signal.SIGKILL)
                            break
                        time.sleep(.05)
            else:
                os.kill(status["runner_pid"], signal.SIGTERM)
                state = "stopping"
        elif status["state"] == "prepared":
            pid = status.get("launcher_pid")
            if pid and status.get("launcher_token") and process_token(pid) == status["launcher_token"]:
                os.kill(pid, signal.SIGTERM)
        else:
            raise RuntimeError("Queued submission has no scheduler ID; inspect launcher and journal")
        write_json(attempt / "status.json", status | {"state": state, "updated_at": now()})
    request = read_json(attempt / "request.json")
    Journal(request["state_dir"]).append(state, **event_fields(request), reason="Stop requested")


def run_many(attempts, workers=2):
    if workers < 1:
        raise ValueError("workers must be positive")
    processes = []
    guard = threading.Lock()
    cancelled = threading.Event()

    def run(attempt):
        with guard:
            if cancelled.is_set():
                set_status(attempt, "stopped", reason="Batch interrupted")
                return
            request = read_json(Path(attempt) / "request.json")
            if request.get("command"):
                return launch(attempt, mode="foreground")
            command = python_command("_execute", attempt)
            process = subprocess.Popen(command, cwd=PACKAGE_ROOT,
                                       start_new_session=True, stdout=sys.stderr)
            processes.append(process)
        code = process.wait()
        if code:
            raise subprocess.CalledProcessError(code, process.args)
        return _launch_fields(attempt, request) | {"state": "finished"}

    with ThreadPoolExecutor(max_workers=workers) as pool:
        try:
            futures = [pool.submit(run, attempt) for attempt in attempts]
            for future in as_completed(futures):
                future.result()
            return [future.result() for future in futures]
        except BaseException:
            with guard:
                cancelled.set()
                for process in processes:
                    if process.poll() is None:
                        process.terminate()
            raise
