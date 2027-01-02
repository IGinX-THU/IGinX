#!/usr/bin/env python3
"""Bound a CI process tree, retain its output and collect JVM stacks before killing it."""
import argparse
import json
import math
import os
from pathlib import Path
import re
import shutil
import signal
import subprocess
import sys
import threading
import time
from urllib.parse import urlsplit


def capture_stacks(directory):
    # CI runners are dedicated to this checkout. Do not inspect unrelated local JVMs.
    if os.environ.get("GITHUB_ACTIONS") != "true":
        return
    try:
        listing = subprocess.run(["jps", "-l"], capture_output=True, text=True, timeout=8)
        (directory / "jps.txt").write_text(listing.stdout + listing.stderr, encoding="utf-8")
        deadline = time.monotonic() + 35
        for line in listing.stdout.splitlines():
            if not any(name in line for name in ("iginx", "surefire", "ForkedBooter", "classworlds")):
                continue
            pid = line.split()[0]
            if not pid.isdigit() or time.monotonic() >= deadline:
                continue
            with (directory / ("jstack-" + pid + ".txt")).open("w", encoding="utf-8") as out:
                try:
                    subprocess.run(["jstack", "-l", pid], stdout=out, stderr=subprocess.STDOUT,
                                   timeout=min(8, max(1, deadline - time.monotonic())))
                except (OSError, subprocess.TimeoutExpired) as error:
                    out.write(str(error))
    except (OSError, subprocess.TimeoutExpired) as error:
        (directory / "diagnostics-error.txt").write_text(str(error), encoding="utf-8")


def stop_tree(process):
    if os.name == "nt":
        subprocess.run(["taskkill", "/PID", str(process.pid), "/T", "/F"],
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=15)
    else:
        # A Controller launches this wrapper again for each class. Those nested
        # commands start their own sessions, so killing only the outer group
        # would leave the inner Maven/JVM running without its deadline monitor.
        listing = subprocess.run(["ps", "-e", "-o", "pid=,ppid="],
                                 capture_output=True, text=True, timeout=5)
        children = {}
        for line in listing.stdout.splitlines():
            pid, parent = map(int, line.split())
            children.setdefault(parent, []).append(pid)
        pending, descendants = [process.pid], []
        while pending:
            pid = pending.pop()
            descendants.append(pid)
            pending.extend(children.get(pid, []))
        groups = {process.pid}
        for pid in descendants:
            try:
                groups.add(os.getpgid(pid))
            except ProcessLookupError:
                pass
        groups.discard(os.getpgrp())
        for group in groups:
            try:
                os.killpg(group, signal.SIGTERM)
            except ProcessLookupError:
                pass
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            pass
        for group in groups:
            try:
                os.killpg(group, signal.SIGKILL)
            except ProcessLookupError:
                pass
    process.wait(timeout=10)


def download_failure(output):
    if re.search(r"Failures:\s*[1-9]|Errors:\s*[1-9]|<<< FAILURE|There are test failures", output):
        return False
    resolution_error = bool(re.search(
        r"\[ERROR\].*(Could not transfer|Could not resolve dependencies|Could not collect dependencies|PluginResolutionException|PluginVersionResolutionException)",
        output))
    # Dependency collection can fail before any artifact is downloaded when
    # version-range metadata is unavailable. The existing -U retry refreshes it.
    # Prefix lookup reports the transfer error as a warning, then a different
    # final exception. Require that transfer evidence so a misspelled goal is not retried.
    prefix_download_error = ("NoPluginFoundForPrefixException" in output and bool(re.search(
        r"\[WARNING\].*Could not transfer (artifact|metadata)", output)))
    return (resolution_error or prefix_download_error or central_missing_artifact(output)
            or build_download_error(output))


def build_download_error(output):
    # The build itself downloads the Dameng driver (Ant get) and the Thrift compiler
    # (download-maven-plugin). GitHub answers some of the parallel jobs with 503, and
    # both plugins give up within seconds.
    return any(line.startswith("[ERROR] Failed to execute goal ") and (
        ("maven-antrun-plugin" in line and "Can't get https://" in line)
        or ("download-maven-plugin" in line and "Could not get content after" in line))
        for line in output.splitlines())


def central_origin(url_text):
    try:
        url = urlsplit(url_text)
        return (url.scheme == "https" and url.hostname == "repo.maven.apache.org"
                and url.username is None and url.password is None and url.port in (None, 443))
    except ValueError:
        return False


def central_missing_artifact(output):
    # Hosted runners have also received "not found" for long-published releases.
    # Require the failing artifact's actual repository, not an unrelated URL in a log.
    for line in output.splitlines():
        if not line.startswith("[ERROR]"):
            continue
        # Maven also nests this diagnostic inside "Non-resolvable import POM".
        # Match the artifact's repository on that same error line, not just a
        # diagnostic whose first words happen to be "Could not find artifact".
        match = re.search(r"\bCould not find artifact \S+ in central \((https?://[^)\s]+)\)", line)
        if match and central_origin(match.group(1)):
            return True
    return False


def central_rate_limited(output):
    # Keep the repository and status in the same transfer diagnostic. A domain
    # mentioned in a path, query, userinfo or another log line is not its origin.
    for line in output.splitlines():
        if not any(marker in line for marker in (
                "Could not transfer artifact", "Could not transfer metadata", "Transfer failed for")):
            continue
        if not re.search(r"\b(?:status(?:\s+code)?|HTTP)\s*:\s*429\b|\bHTTP\s+429\b", line, re.IGNORECASE):
            continue
        for match in re.finditer(r"https?://[^\s()<>\"']+", line):
            if central_origin(match.group(0).rstrip(",;")):
                return True
    return False


def retry_command(command, output):
    # A shared runner address/CDN route can fail for every retry to the same origin.
    # Switch only Central downloads to its documented Google-hosted mirror;
    # never retry an assertion or change a developer's Maven settings.
    maven = Path(command[0]).name.lower() in {"mvn", "mvn.cmd", "mvn.bat"}
    # Maven caches missing releases. Without -U, bounded retries may only replay
    # that cached failure instead of contacting the repository again.
    if maven and not any(arg in {"-U", "--update-snapshots"} for arg in command):
        command = [command[0], "-U", *command[1:]]
    if (os.environ.get("GITHUB_ACTIONS") == "true" and maven
            and (central_rate_limited(output) or central_missing_artifact(output))
            and not any(arg in {"-s", "--settings"} for arg in command)):
        settings = Path(__file__).resolve().parents[2] / "maven-central-mirror.xml"
        print("Maven Central could not serve the artifact; using its Google-hosted mirror for the bounded retry", flush=True)
        return [command[0], "--settings", str(settings), *command[1:]]
    return command


# 8 s for jps, up to 35 s for stacks, then tree termination, log flushing and upload.
CLEANUP_SECONDS = 90
PARENT_DEADLINE = "IGINX_CI_DEADLINE"


def effective_timeout(limit, now):
    value = os.getenv(PARENT_DEADLINE)
    if not value:
        return limit
    parent = float(value)
    if not math.isfinite(parent):
        raise ValueError("Invalid parent deadline")
    return max(0, min(limit, parent - now - CLEANUP_SECONDS))


def run(command, timeout, label, retries=0, root=None):
    # GitHub consumes UTF-8, but Windows Python may inherit cp1252. A decoding
    # error in this thread closes the child's pipe and corrupts its exit status.
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8", errors="replace")
    root = Path(root) if root else Path(__file__).resolve().parents[3]
    label = re.sub(r"[^A-Za-z0-9_.-]", "_", label)[:80]
    # Maven clean removes every module's target directory, including the root one.
    directory = root / ".ci-diagnostics" / (label + "-" + str(time.time_ns()))
    directory.mkdir(parents=True, exist_ok=True)
    started = time.monotonic()
    now = time.time()
    budget = effective_timeout(timeout, now)
    deadline = started + budget
    # Absolute wall time crosses process boundaries. Elapsed intervals within this
    # process use monotonic time, including download retries.
    environment = dict(os.environ, **{PARENT_DEADLINE: str(now + budget)})

    def record(status, code=None):
        details = dict(test=label, status=status, exit_code=code, limit_seconds=timeout,
                       budget_seconds=budget, elapsed_seconds=time.monotonic() - started,
                       started_at=now, deadline=now + budget)
        (directory / "result.json").write_text(json.dumps(details) + "\n", encoding="utf-8")
        return code

    def exhausted():
        message = f"[{label}] parent time budget exhausted before launch"
        print("::error::" + message, flush=True)
        (directory / "timeout.txt").write_text(message + "\n", encoding="utf-8")
        return record("budget_exhausted", 124)

    if budget <= 0:
        return exhausted()
    record("running")
    executable = shutil.which(command[0])
    if not executable:
        record("executable_missing")
        raise FileNotFoundError(command[0])
    command = [executable, *command[1:]]
    for attempt in range(retries + 1):
        if time.monotonic() >= deadline:
            return exhausted()
        print(f"[{label}] attempt {attempt + 1}; budget {budget:.2f}s of {timeout}s; logs {directory}", flush=True)
        options = {"creationflags": subprocess.CREATE_NEW_PROCESS_GROUP} if os.name == "nt" else {"start_new_session": True}
        process = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, env=environment, **options)
        logfile = directory / f"attempt-{attempt + 1}.log"

        def copy_output(source=process.stdout, destination=logfile):
            with source, destination.open("wb") as out:
                for data in iter(source.readline, b""):
                    out.write(data)
                    out.flush()
                    sys.stdout.write(data.decode("utf-8", errors="replace"))
                    sys.stdout.flush()

        copier = threading.Thread(target=copy_output, daemon=True)
        copier.start()
        try:
            code = process.wait(timeout=max(0, deadline - time.monotonic()))
        except subprocess.TimeoutExpired:
            print(f"::error::[{label}] timed out; capturing JVM stacks before terminating the process tree", flush=True)
            (directory / "timeout.txt").write_text(f"{label}: exceeded {budget:.2f}s\n", encoding="utf-8")
            record("timed_out", 124)
            try:
                capture_stacks(directory)
            finally:
                stop_tree(process)
                copier.join(timeout=5)
            return record("timed_out", 124)
        copier.join(timeout=5)
        if code == 0:
            return record("passed", code)
        output = logfile.read_text(encoding="utf-8", errors="replace")
        delay = 15 * (attempt + 1)
        if not download_failure(output):
            return record("child_timeout" if code == 124 else "failed", code)
        if attempt == retries or time.monotonic() + delay >= deadline:
            return record("download_failed", code)
        command = retry_command(command, output)
        print(f"[{label}] dependency resolution failed; retrying in {delay}s within the original deadline", flush=True)
        time.sleep(delay)
    return record("failed", code)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--timeout", type=float, required=True)
    parser.add_argument("--label", required=True)
    parser.add_argument("--retry-downloads", type=int, default=0)
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    command = args.command[1:] if args.command[:1] == ["--"] else args.command
    if not command or args.timeout <= 0 or args.retry_downloads < 0:
        parser.error("a command, positive timeout and nonnegative retry count are required")
    return run(command, args.timeout, args.label, args.retry_downloads)


if __name__ == "__main__":
    sys.exit(main())
