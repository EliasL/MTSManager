"""OpenSSH transport; the same installed package handles work on each host."""

from concurrent.futures import CancelledError, ThreadPoolExecutor, as_completed
from contextlib import ExitStack, contextmanager
from dataclasses import asdict, dataclass, field
import json
import os
import posixpath
from pathlib import Path
import re
import shlex
import secrets
import subprocess
import sys
import tempfile
import time
import tomllib

from .config import Config, DEFAULTS
from .errors import EXPECTED_ERROR_EXIT, ExpectedError
from .files import canonical, digest, file_digest, locked, now, read_json, write_json
from .initial_mesh import MESH_FILE, verify_mesh
from .inventory import inventory, rebuild_index, remove_missing, resources
from .inventory_cache import export as export_inventory, snapshot as cached_inventory
from .inventory_refresh import request_refresh
from .journal import Journal
from .processes import wait_cancellable
from .provenance import build, install_source, source_files, source_identity, executable_identity
from .run_records import read_run
from .runner import PACKAGE_ROOT, RunConflict, attempt_log_tail, find_fresh_conflict, launch, prepare, scheduler_jobs, stop


SSH_COMMAND = ("ssh", "-T", "-o", "BatchMode=yes", "-o", "ConnectTimeout=8")


@contextmanager
def shared_ssh():
    """Reuse authenticated connections within one check or deployment."""
    # Keep socket paths short enough for Unix-domain sockets, including on macOS.
    with tempfile.TemporaryDirectory(prefix="mts-ssh-", dir="/tmp") as directory:
        sessions = {}

        def ssh_for(host):
            socket = Path(directory) / digest(host)[:16]
            command = (*SSH_COMMAND, "-o", "ControlMaster=auto", "-o", f"ControlPath={socket}",
                       "-o", "ControlPersist=60")
            return sessions.setdefault(host, (socket, command))[1]

        try:
            yield ssh_for
        finally:
            for host, (socket, command) in sessions.items():
                if socket.is_socket():
                    try:
                        subprocess.run([*command, "-O", "exit", host], capture_output=True, timeout=5)
                    except (OSError, subprocess.SubprocessError):
                        # The idle timeout also closes masters if explicit cleanup fails.
                        pass


@dataclass
class Site:
    name: str
    ssh: str = ""
    disabled: bool = False
    directory: str = "."
    python: str = "python3"
    management_module: str = "MTS_Management"
    manager_directory: str = ""  # Optional shared package location; simulator paths remain unchanged.
    source: str = "../MTS2D"
    executable: str = ""  # Default: source/build/release/MTS2D on the execution host.
    output_root: str = "output"
    state_dir: str = ".state"
    mode: str = "detached"
    setup: str = ""
    native_arch: bool = False
    environment: dict = field(default_factory=dict)
    slurm_cpus_per_thread: int = 1
    slurm: dict = field(default_factory=dict)
    require_output_root: bool = False

    def __post_init__(self):
        if not re.fullmatch(r"[A-Za-z_]\w*(?:\.[A-Za-z_]\w*)*", self.management_module):
            raise ValueError("management_module must be a Python module name")
        if self.ssh and not re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_.@-]*", self.ssh):
            raise ValueError("ssh must be an SSH config alias or user@hostname")
        if self.mode not in {"foreground", "detached", "slurm"}:
            raise ValueError("mode must be foreground, detached or slurm")
        if type(self.disabled) is not bool:
            raise TypeError("disabled must be a boolean")
        if type(self.native_arch) is not bool:
            raise TypeError("native_arch must be a boolean")
        if type(self.slurm_cpus_per_thread) is not int or self.slurm_cpus_per_thread < 1:
            raise ValueError("slurm_cpus_per_thread must be a positive integer")
        if any(not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", k) or not isinstance(v, str)
               for k, v in self.environment.items()):
            raise ValueError("Environment keys must be variable names and values must be strings")


def manager_key(site):
    return digest({"ssh": site.ssh, "directory": site.directory})


def load_sites(path, *, include_disabled=False):
    path = Path(path).resolve()
    data = tomllib.loads(path.read_text())
    if data.keys() != {"sites"}:
        raise ValueError("Site configuration must contain only [sites.NAME] sections")
    sites = {}
    deployments_file = path.parent / ".state/manager-deployments.json"
    deployments = read_json(deployments_file) if deployments_file.exists() else {}
    connection_file = path.parent / ".state/ssh-connections.json"
    connections = read_json(connection_file) if connection_file.exists() else {}
    from .local_output import local_output_settings
    overrides = local_output_settings(path)["sites"]
    for name, settings in (data["sites"] | overrides).items():
        settings = data["sites"].get(name, {}) | settings
        site = Site(name=name, **settings)
        if not site.ssh:
            site.directory = str((path.parent / site.directory).resolve())
        elif manager_key(site) in deployments:
            site.manager_directory = deployments[manager_key(site)]["directory"]
        site.disabled = connections.get(site.ssh, {}).get("disabled", site.disabled)
        if include_disabled or not site.disabled:
            sites[name] = site
    return sites


def shell_path(path):
    # Tilde expansion without exposing arbitrary path text to the remote shell.
    if path == "~":
        return '"$HOME"'
    if path.startswith("~/"):
        return '"$HOME"/' + shlex.quote(path[2:])
    return shlex.quote(path)


def paths(site):
    base = Path(site.directory).expanduser().resolve()
    def resolve(value):
        p = Path(value).expanduser()
        return str((p if p.is_absolute() else base / p).resolve())
    result = {k: resolve(getattr(site, k)) for k in ("source", "output_root", "state_dir")}
    result["executable"] = (resolve(site.executable) if site.executable else
                            str(Path(result["source"]) / "build/release/MTS2D"))
    return result


def require_available_output(site, location):
    if site.require_output_root and not Path(location["output_root"]).is_dir():
        raise ExpectedError(f"Output for {site.name} is unavailable. Mount its drive or select another local site.")


def serve(payload, *, cancel=None, log=None):
    """One request per process. Stdout is reserved for the JSON response."""
    site = Site(**payload["site"])
    p = paths(site)
    op = payload["operation"]
    options = payload.get("options", {})
    if op in {"run", "resume"}:
        require_available_output(site, p)
    if op == "info":
        import sys
        from .provenance import scripts_identity
        return {"python": sys.version, "executable": sys.executable,
                "scripts": scripts_identity(), "paths": p}
    if op == "campaign_preflight":
        from .provenance import executable_identity
        try:
            require_available_output(site, p)
        except ExpectedError as error:
            return {"error": str(error)}
        retained = (Path(p["executable"]).parent / ".retained").exists()
        try:
            return {"build": executable_identity(p["executable"]), "retained": retained}
        except (OSError, ValueError, KeyError):
            return {"error": "Build MTS2D at the execution site. Its executable or build manifest is missing or invalid.",
                    "retained": retained}
    if op == "reindex":
        return rebuild_index(p["output_root"])
    if op == "inventory":
        return inventory(p["output_root"], cancel=cancel, slurm=site.mode == "slurm", **options)
    if op == "inventory_refresh":
        return request_refresh(p["output_root"], slurm=site.mode == "slurm", **options)
    if op == "mesh_snapshots":
        from .data import mesh_snapshots, vtu_fields
        folder = Path(options["folder"])
        if (folder.parent != Path(p["output_root"]) or folder.is_symlink() or
                not (folder / "manifest.json").is_file() or
                file_digest(folder / "manifest.json") != options["manifest_sha256"]):
            return {"error": "The remote simulation changed. Select it again in Monitor data."}
        frames = mesh_snapshots(folder)
        if options.get("fields"):
            return {"fields": vtu_fields(folder / "data" / frames[-1]["name"]) if frames else {}}
        return {"frames": frames}
    if op == "plot_seed_group":
        from .data import plot_seed_group
        from .errors import ExpectedError
        try:
            return {"runs": plot_seed_group(p["output_root"], **options)}
        except ExpectedError as error:
            return {"error": str(error)}
    if op == "continuation_plan":
        from .continuation import plan
        from .errors import ExpectedError
        try:
            return plan(p["output_root"], options["selection"])
        except ExpectedError as error:
            return {"error": str(error)}
    if op in {"archive", "restore"}:
        from .archive import archive_simulations, restore_simulation
        from .errors import ExpectedError
        try:
            if op == "archive":
                return {"folders": archive_simulations(p["output_root"], p["state_dir"], options["runs"])}
            return {"folder": restore_simulation(p["output_root"], p["state_dir"], options["run"])}
        except ExpectedError as error:
            return {"error": str(error)}
    if op == "inventory_cached":
        if options:
            raise ValueError("Cached inventory reads do not accept refresh options")
        return cached_inventory(p["output_root"])
    if op == "remove_missing":
        return {"removed": remove_missing(p["output_root"], options["runs"])}
    if op == "inventory_update":
        if "config_hash" in options or "config_hashes" in options:
            raise ValueError("Inventory database export requires a full refresh")
        Path(p["output_root"]).mkdir(parents=True, exist_ok=True)
        inventory(p["output_root"], cancel=cancel, **options)
        return export_inventory(p["output_root"])
    if op == "resources":
        return resources(p["output_root"]) | {
            "scheduler": scheduler_jobs() if site.mode == "slurm" else None}
    if op == "install_campaign_files":
        from .campaign import install_campaign_files
        install_campaign_files(options["records"])
        return {"installed": len(options["records"])}
    if op == "campaign_files":
        from .campaign import campaign_files
        return campaign_files(options["names"])
    if op == "journal":
        return Journal(p["state_dir"]).since(**options)
    if op == "snapshot":
        return {"resources": serve(payload | {"operation": "resources", "options": {}}),
                "inventory": inventory(p["output_root"], refresh_sizes=options.get("refresh_sizes", False),
                                       hard_refresh=options.get("hard_refresh", False), cancel=cancel),
                "journal": Journal(p["state_dir"]).since(options.get("journal_offset", 0))}
    if op == "install_source":
        return install_source(p["source"], options["staging"], options["expected"])
    if op in {"campaign_batch_start", "campaign_batch_status"}:
        from .campaign_batch import batch_status, start_batch
        if op == "campaign_batch_start":
            return start_batch(site, **options)
        return batch_status(site, **options)
    if op == "build":
        return build(p["source"], Path(p["executable"]).parent,
                     native_arch=site.native_arch, archive_dir=Path(site.directory).resolve() / "executables", **options)
    if op == "mesh_preview":
        from .initial_mesh import preview
        return {"vtu": preview(p["executable"], Config.saved(options["settings"]))}
    if op == "run_template":
        from .run_template import read_template
        selection = options["selection"]
        folder = Path(selection["folder"])
        if folder.parent != Path(p["output_root"]):
            raise ExpectedError("Select a run in the execution site's output root.")
        return read_template(folder, selection)
    if op == "run_conflict":
        config = Config(**options["settings"])
        return {"conflict": find_fresh_conflict(p["output_root"], config, options.get("label"))}
    if op == "resume":
        from .continuation import source_run
        from .errors import ExpectedError
        root = Path(p["output_root"]).resolve()
        selection = options["selection"]
        try:
            with source_run(root, selection) as (folder, config):
                campaign = read_json(folder / "manifest.json")["campaign"]
            attempt = prepare(config, executable=p["executable"], output_root=root,
                              state_dir=p["state_dir"], site=site.name, environment=site.environment,
                              campaign=campaign, checkpoint="latest", resume_selection=selection)
        except ExpectedError as error:
            return {"error": str(error)}
        mode = "detached" if site.mode == "foreground" else site.mode
        slurm = {"cpus-per-task": config["nrThreads"] * site.slurm_cpus_per_thread} | site.slurm
        return launch(attempt, mode=mode, slurm=slurm, setup=site.setup)
    if op == "run":
        settings = options.pop("settings")
        config = Config.saved(settings)
        chain = options.pop("chain", 1)
        # Remote sessions must survive loss of the SSH connection.
        mode = "detached" if site.mode == "foreground" else site.mode
        if type(chain) is not int or chain < 1:
            raise ValueError("chain must be a positive integer (total Slurm allocations)")
        if chain > 1 and (mode != "slurm" or not config["writeDumps"]):
            raise ValueError("Job chains require Slurm and writeDumps=true")
        slurm = {"cpus-per-task": config["nrThreads"] * site.slurm_cpus_per_thread} | site.slurm
        jobs = []
        for i in range(chain):
            if i:
                options.update(checkpoint="latest", after=jobs[-1]["attempt"])
                options.pop("initial_mesh", None)
            try:
                attempt = prepare(config, executable=p["executable"], output_root=p["output_root"],
                                  state_dir=p["state_dir"], site=site.name,
                                  environment=site.environment, log=log, **options)
            except RunConflict as error:
                if i or not options.get("skip_completed"):
                    raise
                return {"conflict": str(error), "label": options.get("label"), "config_hash": config.config_hash}
            except ExpectedError as error:
                if i or not options.get("skip_completed"):
                    raise
                return {"rejected": str(error)}
            if attempt is None:
                return {"skipped": True, "label": options.get("label"), "config_hash": config.config_hash}
            jobs.append(launch(attempt, mode=mode, slurm=slurm, setup=site.setup))
        return jobs[0] if chain == 1 else {"jobs": jobs}
    if op in {"stop", "logs"}:
        attempt = Path(options["attempt"]).expanduser().resolve()
        if not attempt.is_relative_to(Path(p["output_root"])):
            raise ValueError("Attempt is outside this site's output root")
        if op == "stop":
            stop(attempt)
            return {"attempt": str(attempt), "state": read_json(attempt / "status.json")["state"]}
        return attempt_log_tail(attempt) or "No output yet."
    raise ValueError(f"Unknown remote operation: {op}")


def call(site, operation, *, timeout=30, log=None, cancel=None, _program=None, _ssh=None, **options):
    if site.disabled:
        raise ValueError(f"Connection {site.ssh or site.name} is disabled")
    settings = asdict(site)
    settings.pop("disabled")
    if site.ssh or not site.require_output_root:
        settings.pop("require_output_root")
    module = settings.pop("management_module")  # Client transport setting, not remote job data.
    manager_directory = settings.pop("manager_directory")
    if manager_directory:
        module = "MTS_Management"
    payload = {"site": settings, "operation": operation, "options": options}
    if _program is not None:
        payload["program"] = _program
    if cancel is not None and cancel.is_set():
        raise CancelledError("Operation aborted")
    if not site.ssh and not site.setup and _program is None:
        return serve(payload, cancel=cancel, log=log)
    python = [site.python, '-u', '-m', module, '_serve']
    if _program is not None:
        python = [site.python, '-u', '-c', "import json,sys; __mts_control_request=json.load(sys.stdin); exec(__mts_control_request.pop('program'))"]
    reader = site.ssh and operation in {"inventory", "inventory_cached", "inventory_update", "inventory_refresh", "logs"}
    if reader:
        payload["reader_timeout"] = max(1, int(timeout))
    if manager_directory:
        # -P prevents a stale package in the worker directory shadowing the shared installation.
        python.insert(2, "-P")
    prefix = ("export PYTHONPATH=" + shell_path(manager_directory) + '${PYTHONPATH:+:"$PYTHONPATH"} && '
              if manager_directory else "")
    cmd = f"cd {shell_path(site.directory)} && {prefix}{shlex.join(python)}"
    if site.setup:
        cmd = site.setup + "\n" + cmd
    args = ([*(_ssh or SSH_COMMAND), site.ssh, "bash -lc " + shlex.quote("set -e\n" + cmd)] if site.ssh else
            ["bash", "-lc", "set -e\n" + site.setup + "\ncd " + shell_path(site.directory) +
             "\n" + shlex.join([sys.executable, *python[1:]] if _program is not None else
                                 [sys.executable, "-u", "-m", module, "_serve"])])
    if log:
        log("$ " + shlex.join(args))
    started = time.monotonic()
    # Polling communicate() with input=None after a timeout can leave a large
    # request only partly written. A file supplies the complete request and EOF.
    with ExitStack() as files:
        request = files.enter_context(tempfile.TemporaryFile())
        request.write(canonical(payload))
        request.seek(0)
        progress = (files.enter_context(tempfile.TemporaryFile())
                    if log and (operation == "build" or (operation == "run" and options.get("continuation"))) else None)
        offset = 0
        pending = b""

        def report_progress(*, final=False):
            nonlocal offset, pending
            if progress is None:
                return
            # Read without moving the remote process's write position.
            while block := os.pread(progress.fileno(), 65536, offset):
                offset += len(block)
                *lines, pending = (pending + block).split(b"\n")
                for line in lines:
                    log(line.decode(errors="replace"))
            if final and pending:
                log(pending.decode(errors="replace"))

        def collect_stderr(stderr):
            if progress is None:
                return stderr
            report_progress(final=True)
            progress.seek(0)
            return progress.read().decode(errors="replace")

        with subprocess.Popen(args, stdin=request, stdout=subprocess.PIPE,
                              stderr=progress if progress is not None else subprocess.PIPE, text=True) as process:
            try:
                while True:
                    report_progress()
                    if cancel is not None and cancel.is_set():
                        raise CancelledError("Operation aborted; previous cached inventory retained")
                    if time.monotonic() - started >= timeout:
                        raise subprocess.TimeoutExpired(args, timeout)
                    try:
                        stdout, stderr = process.communicate(timeout=0.2)
                        break
                    except subprocess.TimeoutExpired:
                        pass
            except BaseException as error:
                process.terminate()
                try:
                    stdout, stderr = process.communicate(timeout=3)
                except subprocess.TimeoutExpired:
                    process.kill()
                    stdout, stderr = process.communicate()
                stderr = collect_stderr(stderr)
                if isinstance(error, subprocess.TimeoutExpired):
                    error.output, error.stderr = stdout, stderr
                raise
            stderr = collect_stderr(stderr)
            if log and progress is None and stderr.strip() and process.returncode != EXPECTED_ERROR_EXIT:
                log(stderr.rstrip())
            if process.returncode:
                if process.returncode == EXPECTED_ERROR_EXIT:
                    if stderr.strip():
                        raise ExpectedError(stderr.strip())
                    if stdout.strip():
                        raise ExpectedError(json.loads(stdout)["expected_error"])
                if reader and process.returncode in {-14, 142}:
                    raise subprocess.TimeoutExpired(args, timeout, output=stdout, stderr=stderr)
                if site.ssh and process.returncode == 255:
                    raise ConnectionError(f"{site.ssh}: {stderr.strip() or stdout.strip()}")
                raise RuntimeError(f"{site.ssh or site.name}: {operation} failed (exit {process.returncode}):\n"
                                   + (stderr.strip() or stdout.strip() or "No diagnostic output"))
        if log:
            log(f"Received {len(stdout.encode())} bytes in {time.monotonic() - started:.2f} s")
        return json.loads(stdout)


def across(sites, operation, *, per_site=None, **options):
    """Host failures remain visible, without losing healthy hosts' results."""
    results = {}
    with ThreadPoolExecutor(max_workers=min(4, max(1, len(sites)))) as pool:
        futures = {pool.submit(call, site, operation, **(options | (per_site or {}).get(site.name, {}))):
                   site.name for site in sites}
        for future in as_completed(futures):
            name = futures[future]
            try:
                results[name] = {"data": future.result()}
            except Exception as error:
                results[name] = {"error": str(error), "stderr": getattr(error, "stderr", None)}
    return results


def sync_journals(sites, state_dir):
    return synchronized_snapshot(sites, state_dir, operation="journal")


def synchronized_snapshot(sites, state_dir, *, operation="snapshot", **options):
    """Import events before advancing cursors, so retries cannot lose history."""
    cursor_path = Path(state_dir) / "journal-cursors.json"
    with locked(Path(state_dir) / ".sync.lock"):
        cursors = read_json(cursor_path) if cursor_path.exists() else {}
        keys = {s.name: digest({"ssh": s.ssh, "directory": s.directory, "state": s.state_dir}) for s in sites}
        cursor_name = "offset" if operation == "journal" else "journal_offset"
        result = across(sites, operation, per_site={s.name: {cursor_name: cursors.get(keys[s.name], 0)}
                                                  for s in sites}, **options)
        journal = Journal(state_dir)
        for name, response in result.items():
            if "data" in response:
                batch = response["data"] if operation == "journal" else response["data"]["journal"]
                journal.merge(batch["records"])
                cursors[keys[name]] = batch["next_offset"]
        write_json(cursor_path, cursors)
    return result


def submit(site, config, *, state_dir, campaign="AdHoc", label=None, checkpoint=None, chain=1,
           initial_mesh=None, skip_completed=False, log=None, on_site=False):
    journal = Journal(state_dir)
    submission = journal.append("submission_requested", site=site.name,
                                config_hash=config.config_hash, campaign=campaign,
                                label=label, requested_output_root=site.output_root, chain=chain)
    try:
        mesh_input = {"initial_mesh": initial_mesh} if initial_mesh is not None else {}
        if skip_completed:
            mesh_input["skip_completed"] = True
        options = dict(settings=config.as_dict(), campaign=campaign, label=label,
                       checkpoint=checkpoint, chain=chain, **mesh_input)
        if on_site:
            result = serve({"site": asdict(site), "operation": "run", "options": options}, log=log)
        else:
            result = call(site, "run", log=log, **options)
    except Exception as error:
        journal.append("submission_error", submission_id=submission["event_id"],
                       site=site.name, config_hash=config.config_hash, campaign=campaign,
                       error=str(error), outcome="unknown; inspect remote journal before retrying")
        if skip_completed and "unexpected keyword argument 'skip_completed'" in str(error):
            raise ExpectedError(f"Update MTSManager on {site.name} to skip completed campaign members.") from error
        raise
    if "rejected" in result:
        journal.append("submission_rejected", submission_id=submission["event_id"], site=site.name,
                       campaign=campaign, error=result["rejected"])
        raise ExpectedError(result["rejected"])
    if result.get("skipped") or result.get("conflict"):
        journal.append("submission_skipped" if result.get("skipped") else "submission_conflict",
                       submission_id=submission["event_id"], site=site.name, campaign=campaign, **result)
        return result
    journal.append("submission_accepted", submission_id=submission["event_id"],
                   site=site.name, config_hash=config.config_hash, campaign=campaign, **result)
    if not on_site:
        for job in result.get("jobs", [result]):
            if job.get("executable"):
                archive_binary(site, job, campaign, state_dir)
        # Execution events arriving later are imported by sync-log (and status jobs).
        sync_journals([site], state_dir)
    return result


def archive_binary(site, job, campaign, state_dir):
    """Use the ordinary retained-build store for execution and archival copies."""
    from .provenance import retain_executable
    from .campaign import record_executable
    archive = Path(state_dir).resolve().parent / "executables"
    destination = archive / digest(job["build"])
    if not (destination / "MTS2D").exists():
        with tempfile.TemporaryDirectory() as temporary:
            origin = str(Path(job["executable"]).parent) + "/"
            if site.ssh:
                origin = site.ssh + ":" + shlex.quote(origin)
            subprocess.run(["rsync", "-a", "-e", "ssh -T", "--include=MTS2D",
                            "--include=build-manifest.json", "--exclude=*", origin, temporary + "/"], check=True)
            retain_executable(Path(temporary) / "MTS2D", archive)
    if executable_identity(destination / "MTS2D") != job["build"]:
        raise ValueError("Local retained build differs from the execution record")
    record_executable(campaign, site.name, job["executable"], job["build"]["executable_sha256"])
    record_executable(campaign, "local", destination / "MTS2D")


def deploy(site, *, include_source=False, local_source=None, log=None, _ssh=None, _info=None):
    if not site.ssh:
        raise ValueError("deploy requires a remote site")
    if site.management_module != "MTS_Management":
        raise ValueError("For a new deployment, select MTS_Management and a new remote directory first")
    source_record = None
    if include_source:
        if not local_source:
            raise ValueError("--source is required when uploading MTS2D")
        source_record = source_identity(local_source)
    ssh = _ssh or ("ssh", "-T")
    directory = site.directory
    home = None
    if not directory.startswith("/"):
        if not directory.startswith("~/"):
            raise ValueError("Remote directory must be absolute or start with ~/")
        # Resolve HOME using SSH, not the local user's home directory.
        home = subprocess.check_output([*ssh, site.ssh, "printenv HOME"],
                                       stderr=subprocess.PIPE, text=True).strip()
        directory = str(Path(home) / directory[2:])
    if include_source:
        source_path = site.source
        if source_path.startswith("~/"):
            if home is None:
                home = subprocess.check_output([*ssh, site.ssh, "printenv HOME"],
                                               stderr=subprocess.PIPE, text=True).strip()
            source_path = str(Path(home) / source_path[2:])
        remote_source = Path(source_path)
        if not remote_source.is_absolute():
            remote_source = Path(directory) / remote_source
        remote_source = Path(posixpath.normpath(str(remote_source)))
        # Resolve '..' before protecting the shared legacy source directory.
        if str(remote_source).rstrip("/").endswith("/simulation/MTS2D"):
            raise ValueError("Use a dedicated current-source snapshot, not ~/simulation/MTS2D")
    subprocess.run([*ssh, site.ssh, "mkdir -p -- " + shlex.quote(directory)],
                   check=True, capture_output=True, text=True)
    exclude = [".git", ".venv", "__pycache__", "*.egg-info", ".state", "output", "build*", "executables", "sites.toml"]
    args = ["rsync", "-a", "-e", shlex.join(ssh)]
    for item in exclude:
        args += ["--exclude", item]
    subprocess.run(args + [str(PACKAGE_ROOT) + "/", f"{site.ssh}:{shlex.quote(directory)}/"],
                   check=True, capture_output=True, text=True)
    # Native CLI use on the cluster must work too, without the initiating client.
    native = asdict(site)
    native.pop("name")
    native.pop("require_output_root")
    native["ssh"] = ""
    native["directory"] = directory
    slurm = native.pop("slurm")
    environment = native.pop("environment")
    text = "[sites.local]\n" + "\n".join(f"{k} = {json.dumps(v)}" for k, v in native.items()) + "\n"
    if slurm:
        text += "[sites.local.slurm]\n" + "\n".join(f"{k} = {json.dumps(v)}" for k, v in slurm.items()) + "\n"
    if environment:
        text += "[sites.local.environment]\n" + "\n".join(f"{k} = {json.dumps(v)}" for k, v in environment.items()) + "\n"
    with tempfile.TemporaryDirectory() as temporary:
        config = Path(temporary) / "sites.toml"
        config.write_text(text)
        subprocess.run(["rsync", "-a", "--ignore-existing", "-e", shlex.join(ssh), str(config),
                        f"{site.ssh}:{shlex.quote(directory)}/"], check=True, capture_output=True, text=True)
    if include_source:
        started = time.monotonic()
        staging = remote_source.parent / (".mts-source-upload-" + secrets.token_hex(8))
        target = f"{site.ssh}:{shlex.quote(str(staging))}/"
        local_source = Path(local_source).resolve()
        files = source_files(local_source)
        ssh = _ssh or SSH_COMMAND
        remote = [*ssh, site.ssh]
        quoted_staging = shlex.quote(str(staging))
        subprocess.run([*remote, "umask 077; mkdir -p -- " + shlex.quote(str(staging.parent)) +
                        " && mkdir -- " + quoted_staging], check=True, capture_output=True, text=True, timeout=30)
        try:
            # Staging is beside the source so unchanged files can share its inodes.
            command = "ln -s -- " + shlex.quote(str(remote_source)) + " " + shlex.quote(str(staging / ".basis"))
            subprocess.run([*remote, command], check=True, capture_output=True, text=True, timeout=30)
            with tempfile.TemporaryDirectory() as temporary:
                records = Path(temporary)
                listing = records / "files"
                listing.write_bytes(b"".join(os.fsencode(name) + b"\0" for name in files))
                # Compare file bytes without requiring matching installation timestamps.
                subprocess.run(["rsync", "-rLc0", "--timeout=120", "-e", shlex.join(ssh),
                                "--whole-file", "--link-dest=.basis", f"--files-from={listing}",
                                str(local_source) + "/", target],
                               check=True, capture_output=True, text=True)
                if source_identity(local_source) != source_record:
                    raise RuntimeError("Source changed during deployment")
                write_json(records / "SOURCE.json", source_record)
                write_json(records / "SOURCE_FILES.json", files)
                subprocess.run(["rsync", "-a", "--timeout=120", "-e", shlex.join(ssh),
                                str(records / "SOURCE.json"), str(records / "SOURCE_FILES.json"), target],
                               check=True, capture_output=True, text=True)
        except Exception as error:
            # Only discard staging before activation. An interrupted activation may still be running.
            try:
                subprocess.run([*remote, "rm -rf -- " + quoted_staging],
                               check=True, capture_output=True, text=True, timeout=15)
            except (OSError, subprocess.SubprocessError) as cleanup_error:
                error.add_note(f"Could not remove incomplete source staging {staging}: {cleanup_error}")
            raise
        if log:
            log(f"{site.name.upper()}: Simulator source staged in {time.monotonic() - started:.1f} s")
        started = time.monotonic()
        call(site, "install_source", staging=str(staging), expected=source_record, timeout=120, _ssh=_ssh)
        if log:
            log(f"{site.name.upper()}: Simulator source verified and installed in {time.monotonic() - started:.1f} s")
    return {"site": site.name, "directory": directory, "source": source_record,
            "remote": _info if _info is not None else call(site, "info", _ssh=_ssh)}


def fetch(site, config_hash, destination, *, kind="macro"):
    return fetch_many(site, [config_hash], destination, kind=kind)[0]


def _transfer_runs(command, cancel, report_progress, total):
    if report_progress is None and cancel is None:
        subprocess.run(command, check=True)
        return
    if cancel is not None and cancel.is_set():
        raise CancelledError("Operation aborted.")
    if report_progress is None:
        with subprocess.Popen(command, start_new_session=True) as process:
            if code := wait_cancellable(process, cancel):
                raise subprocess.CalledProcessError(code, command)
        return

    # %b delays the filename until the transfer finishes. --progress flushes
    # output during the batch, including with the rsync shipped on macOS.
    command = [command[0], "--progress", "--out-format=MTS-FILE:%b %n", *command[1:]]
    with tempfile.TemporaryFile() as output:
        count = offset = 0
        last_report = time.monotonic()
        report_progress("transfer", count, total)

        def report(*, final=False):
            nonlocal count, offset, last_report
            now = time.monotonic()
            if not final and now - last_report < 1:
                return
            received = 0
            while block := os.pread(output.fileno(), 65536, offset):
                complete, newline, _ = block.rpartition(b"\n")
                if not newline:
                    break
                offset += len(complete) + 1
                received += sum(line.startswith(b"MTS-FILE:") and line.endswith(b"/macroData.csv")
                                for line in complete.splitlines())
            if received:
                count += received
                report_progress("transfer", count, total)
            last_report = now

        with subprocess.Popen(command, stdout=output, start_new_session=True) as process:
            code = wait_cancellable(process, cancel, poll=report)
            report(final=True)
            if code:
                raise subprocess.CalledProcessError(code, command)


def fetch_many(site, config_hashes, destination, *, kind="macro", completed_only=False,
               expected_manifests=None, retain_binaries=True, mesh_frames=None, cancel=None,
               inventory_timeout=30, receipt_path=None, force_transfer=False, report_progress=None):
    """Validate one inventory, then transfer selected runs in one rsync call.

    completed_only skips absent/not-yet-terminated campaign members explicitly.
    A receipt records this retrieval; simulation identities are never rewritten.
    report_progress receives phase, count and total. Transfer counts macro CSVs.
    """
    if kind not in {"macro", "full"}:
        raise ValueError("Fetch kind must be macro or full")
    hashes = list(config_hashes)
    if mesh_frames is not None:
        from .data import MESH_SNAPSHOT
        if kind != "macro" or len(hashes) != 1 or any(
                name != Path(name).name or not MESH_SNAPSHOT.fullmatch(name) for name in mesh_frames):
            raise ValueError("Mesh retrieval requires native snapshot names and a single simulation.")
    if len(set(hashes)) != len(hashes) or any(
            not re.fullmatch(r"[0-9a-f]{20,64}", h) for h in hashes):
        raise ValueError("Provide distinct configuration hashes of 20–64 hex characters")
    if not hashes:
        return []
    if report_progress is not None:
        report_progress("inventory", 0, len(hashes))
    options = {"config_hashes": hashes} if all(len(h) == 64 for h in hashes) else {}
    available = call(site, "inventory", timeout=inventory_timeout, cancel=cancel, **options)
    selected = {}
    for prefix in hashes:
        matches = [r for r in available if r["config_hash"].startswith(prefix) and not r.get("missing")]
        if not matches and not completed_only:
            raise ExpectedError(f"No available run for {prefix}. Refresh Monitor data and try again.")
        if len(matches) > 1:
            raise ValueError(f"Expected one run for {prefix}; found {len(matches)}")
        if matches and (not completed_only or matches[0].get("termination") is not None):
            row = matches[0]
            if row["config_hash"] in selected:
                raise ValueError("Multiple requested hashes select the same run")
            selected[row["config_hash"]] = row
    rows = sorted(selected.values(), key=lambda r: r["config_hash"])
    if not rows:
        return []
    if expected_manifests is not None and any(
            expected_manifests.get(r["config_hash"]) != r["manifest_sha256"] for r in rows):
        raise ExpectedError("The remote run identity changed. Refresh Monitor data and try again.")
    if mesh_frames is None:
        from .campaign import install_campaign_files

        names = sorted({r["campaign"] for r in rows if r.get("campaign") not in (None, "AdHoc", "GUI")})
        if names:
            install_campaign_files(call(site, "campaign_files", names=names, cancel=cancel))
    roots = {Path(r["folder"]).parent for r in rows}
    if len(roots) != 1:
        raise ValueError("Batch fetch requires runs in one output root")
    root = roots.pop()
    destination = Path(destination).resolve()
    for row in rows:
        source = Path(row["folder"])
        if not site.ssh and destination.is_relative_to(source):
            raise ValueError("Fetch destination must be outside the source run")
        target = destination / source.name
        if not site.ssh and target == source.resolve():
            raise ValueError("Fetch destination must differ from the source run")
        if target.exists() and any(target.iterdir()):
            manifest = target / "manifest.json"
            if not manifest.exists() or file_digest(manifest) != row["manifest_sha256"]:
                raise ExpectedError(f"Download destination contains a different/unmanaged run: {target}. "
                                    "Choose a separate local collection.")
    destination.mkdir(parents=True, exist_ok=True)
    origin = f"{site.ssh}:{shlex.quote(str(root))}/" if site.ssh else str(root) + "/"
    filters = (["--include=/*/", "--include=macroData.csv", "--include=config.conf",
                "--include=manifest.json", "--include=termination.json", f"--include={MESH_FILE}", "--exclude=*"]
               if kind == "macro" else [])
    files = [Path(r["folder"]).name + "/\n" for r in rows]
    if mesh_frames is not None:
        name = Path(rows[0]["folder"]).name
        files = [f"{name}/{entry}\n" for entry in ("config.conf", "manifest.json")]
        if rows[0].get("progress", {}).get("csv_modified") is not None:
            files.append(f"{name}/macroData.csv\n")
        files.extend(f"{name}/data/{frame}\n" for frame in mesh_frames)
        filters = []
    with tempfile.TemporaryDirectory() as temporary:
        listing = Path(temporary) / "runs.txt"
        listing.write_text("".join(files))
        transfer_options = ["--ignore-times"] if force_transfer else []
        command = ["rsync", "-ar", "-e", "ssh -T", "--files-from=" + str(listing),
                   *transfer_options, *filters, origin, str(destination) + "/"]
        _transfer_runs(command, cancel, report_progress, len(rows))
    last_report = time.monotonic()
    if report_progress is not None:
        report_progress("verify", 0, len(rows))
    for checked, row in enumerate(rows, 1):
        if cancel is not None and cancel.is_set():
            raise CancelledError("Operation aborted.")
        if retain_binaries and site.ssh and row.get("executable") and row.get("build"):
            archive_binary(site, row, row.get("campaign"), PACKAGE_ROOT / ".state")
        target = destination / Path(row["folder"]).name
        if file_digest(target / "manifest.json") != row["manifest_sha256"]:
            raise ValueError(f"Transferred manifest differs from inventory: {target}")
        config, _ = read_run(target)
        if config.config_hash != row["config_hash"]:
            raise ValueError(f"Transferred configuration differs from inventory: {target}")
        if mesh_frames is None:
            verify_mesh(target, config)
        if row.get("termination") is None:
            (target / "termination.json").unlink(missing_ok=True)
        if report_progress is not None and (checked == len(rows) or time.monotonic() - last_report >= 1):
            report_progress("verify", checked, len(rows))
            last_report = time.monotonic()
    write_json(receipt_path or destination / "snapshot.json", dict(fetched_at=now(), site=site.name,
               source_root=str(root), kind=kind if mesh_frames is None else "mesh", runs=[dict(config_hash=r["config_hash"],
               manifest_sha256=r["manifest_sha256"]) for r in rows]))
    return [str(destination / Path(r["folder"]).name) for r in rows]
