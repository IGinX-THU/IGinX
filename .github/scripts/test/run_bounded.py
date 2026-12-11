#!/usr/bin/env python3
"""Bound a CI process tree, retain its output and collect JVM stacks before killing it."""
import argparse
import json
import math
import shlex
import tempfile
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


def descendants(pid):
    if os.name == "nt":
        listing = subprocess.run(
            ["powershell", "-NoProfile", "-Command",
             "Get-CimInstance Win32_Process | Select-Object ProcessId,ParentProcessId | ConvertTo-Json -Compress"],
            capture_output=True, text=True, timeout=10, check=True)
        pairs = [(int(row["ProcessId"]), int(row["ParentProcessId"]))
                 for row in json.loads(listing.stdout)]
    else:
        listing = subprocess.run(["ps", "-e", "-o", "pid=,ppid="],
                                 capture_output=True, text=True, timeout=5, check=True)
        pairs = [tuple(map(int, row.split())) for row in listing.stdout.splitlines()]
    children = {}
    for child, parent in pairs:
        children.setdefault(parent, []).append(child)
    pending, found = [pid], set()
    while pending:
        current = pending.pop()
        if current not in found:
            found.add(current)
            pending.extend(children.get(current, []))
    return found


def capture_stacks(directory, process=None, budget=45):
    if budget <= 0:
        return
    deadline = time.monotonic() + max(0, budget)
    try:
        related = set()
        if process is not None:
            try:
                related = descendants(process.pid)
            except (OSError, ValueError, subprocess.SubprocessError) as error:
                # Windows process inventory can stall independently of the JVMs.
                # Retain that failure and still use jps on a dedicated CI runner.
                # Local runs continue to require a verified descendant identity.
                (directory / "descendants-error.txt").write_text(str(error), encoding="utf-8")
        listing = subprocess.run(["jps", "-l"], capture_output=True, text=True,
                                 timeout=max(0.1, min(8, deadline - time.monotonic())))
        (directory / "jps.txt").write_text(listing.stdout + listing.stderr, encoding="utf-8")
        for line in listing.stdout.splitlines():
            fields = line.split()
            if not fields or not fields[0].isdigit():
                continue
            pid = int(fields[0])
            dedicated_ci = os.environ.get("GITHUB_ACTIONS") == "true"
            server = any(name in line for name in ("iginx", "surefire", "ForkedBooter", "classworlds"))
            if pid not in related and not (dedicated_ci and server):
                continue
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            filename = directory / ("jstack-" + str(pid) + ".txt")
            with filename.open("w", encoding="utf-8") as out:
                try:
                    subprocess.run(["jstack", "-l", str(pid)], stdout=out, stderr=subprocess.STDOUT,
                                   timeout=min(8, remaining))
                except (OSError, subprocess.TimeoutExpired) as error:
                    out.write(str(error))
            stack = filename.read_text(encoding="utf-8", errors="replace")
            summary = [row.strip() for row in stack.splitlines()
                       if "java.lang.Thread.State:" in row or "deadlock" in row.lower()]
            print("JVM stack: {}\n{}".format(filename, "\n".join(summary[:12])), flush=True)
    except (OSError, ValueError, subprocess.SubprocessError) as error:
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
    return resolution_error or prefix_download_error or central_missing_artifact(output)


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


def is_maven(command):
    return Path(command[0]).name.lower() in {"mvn", "mvn.cmd", "mvn.bat"}


def settings_argument(command):
    for index, value in enumerate(command[1:], 1):
        if value in {"-s", "--settings"}:
            if index + 1 >= len(command):
                raise ValueError("Maven settings option requires a path")
            return command[index + 1]
        if value.startswith("--settings="):
            return value.split("=", 1)[1]
        if value.startswith("-s") and len(value) > 2 and not value.startswith("--"):
            return value[2:]
    return None


def needs_metadata_refresh(output):
    return central_missing_artifact(output) or bool(re.search(
        r"cached|previous attempt|No versions available|Could not transfer metadata|maven-metadata\.xml",
        output, re.IGNORECASE))


def retry_command(command, output, allow_mirror=True):
    if not is_maven(command) or not download_failure(output):
        return command
    if needs_metadata_refresh(output) and not any(arg in {"-U", "--update-snapshots"} for arg in command):
        command = [command[0], "-U", *command[1:]]
    if (allow_mirror and os.environ.get("GITHUB_ACTIONS") == "true"
            and (central_rate_limited(output) or central_missing_artifact(output))
            and settings_argument(command) is None):
        settings = Path(__file__).resolve().parents[2] / "maven-central-mirror.xml"
        print("Maven Central download failed; retrying with the Google Central mirror", flush=True)
        return [command[0], "--settings", str(settings), *command[1:]]
    return command


def effective_timeout(timeout, environment, reserve):
    parent = environment.get("IGINX_CI_DEADLINE")
    return min(timeout, max(0, float(parent) - time.time() - reserve)) if parent else timeout


def checkout_root():
    directory = Path.cwd().resolve()
    for parent in (directory, *directory.parents):
        if (parent / ".git").exists():
            return parent
    return directory


def configure_maven(command, environment, state_file):
    if not is_maven(command):
        return command, False
    explicit = settings_argument(command)
    maven_args = shlex.split(environment.get("MAVEN_ARGS", ""), posix=os.name != "nt")
    args_settings = settings_argument(["mvn", *maven_args])
    inherited = environment.get("IGINX_MAVEN_USER_SETTINGS")
    if explicit:
        environment["IGINX_MAVEN_USER_SETTINGS"] = str(Path(explicit).resolve())
    elif not args_settings:
        selected = inherited or environment.get("IGINX_CI_MAVEN_SETTINGS")
        if not inherited and state_file.is_file():
            selected = json.loads(state_file.read_text(encoding="utf-8"))["settings"]
        if selected:
            command = [command[0], "--settings", selected, *command[1:]]
    for argument in command:
        if argument.startswith("-Dmaven.repo.local="):
            environment["IGINX_MAVEN_REPOSITORY"] = str(Path(argument.split("=", 1)[1]).resolve())
    if environment.get("IGINX_MAVEN_REPOSITORY") and not any(
            arg.startswith("-Dmaven.repo.local=") for arg in command):
        command.append("-Dmaven.repo.local=" + environment["IGINX_MAVEN_REPOSITORY"])
    if any(arg in {"-o", "--offline"} for arg in command):
        environment["IGINX_MAVEN_OFFLINE"] = "true"
    elif environment.get("IGINX_MAVEN_OFFLINE") == "true":
        command.append("-o")
    return command, bool(explicit or args_settings or inherited)


def persist_settings(settings, state_file, environment):
    environment["IGINX_CI_MAVEN_SETTINGS"] = settings
    state_file.parent.mkdir(parents=True, exist_ok=True)
    temporary = state_file.with_name(state_file.name + "." + str(os.getpid()) + ".tmp")
    temporary.write_text(json.dumps({"settings": settings}), encoding="utf-8")
    os.replace(temporary, state_file)
    if environment.get("GITHUB_ACTIONS") == "true" and environment.get("GITHUB_ENV"):
        with open(environment["GITHUB_ENV"], "a", encoding="utf-8") as output:
            output.write("IGINX_CI_MAVEN_SETTINGS=" + settings + "\n")


def run(command, timeout, label, retries=0, root=None, reserve=None):
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8", errors="replace")
    environment = dict(os.environ)
    depth = int(environment.get("IGINX_CI_DEPTH", "0"))
    reserve = float(reserve if reserve is not None else (120 if depth == 0 else 90))
    if not math.isfinite(timeout) or timeout <= 0 or not math.isfinite(reserve) or reserve < 0:
        raise ValueError("Timeout must be positive and cleanup reserve nonnegative and finite")
    limit = effective_timeout(timeout, environment, reserve)
    deadline = time.monotonic() + limit
    environment["IGINX_CI_DEADLINE"] = str(time.time() + limit)
    environment["IGINX_CI_DEPTH"] = str(depth + 1)
    label = re.sub(r"[^A-Za-z0-9_.-]", "_", label)[:80]
    if root is not None:
        diagnostics = Path(root).resolve() / ".ci-diagnostics"
    elif environment.get("IGINX_CI_DIAGNOSTICS"):
        diagnostics = Path(environment["IGINX_CI_DIAGNOSTICS"])
    elif environment.get("GITHUB_ACTIONS") == "true":
        diagnostics = checkout_root() / ".ci-diagnostics"
    else:
        diagnostics = Path(tempfile.mkdtemp(prefix="iginx-ci-"))
    directory = diagnostics / (label + "-" + str(time.time_ns()))
    directory.mkdir(parents=True, exist_ok=True)
    environment["IGINX_CI_DIAGNOSTICS"] = str(diagnostics)
    state_file = Path(environment.get("IGINX_CI_MAVEN_SETTINGS_FILE",
                                      str(diagnostics / "maven-settings.json")))
    environment["IGINX_CI_MAVEN_SETTINGS_FILE"] = str(state_file)
    command, explicit_settings = configure_maven(command, environment, state_file)
    executable = shutil.which(command[0])
    if not executable:
        raise FileNotFoundError(command[0])
    command = [executable, *command[1:]]
    started = time.monotonic()

    def finish(code, reason):
        record = {"label": label, "os": environment.get("RUNNER_OS", sys.platform),
                  "backend": environment.get("IGINX_CI_BACKEND", environment.get("STORAGE", "")),
                  "seconds": time.monotonic() - started, "configured_seconds": timeout,
                  "effective_seconds": limit, "exit_code": code, "reason": reason}
        (directory / "result.json").write_text(json.dumps(record, indent=2), encoding="utf-8")
        return code

    def exhausted():
        print("::error::[{}] parent time budget exhausted; no further process will start".format(label), flush=True)
        (directory / "timeout.txt").write_text(label + ": parent budget exhausted\n", encoding="utf-8")
        return finish(124, "budget-exhausted")

    for attempt in range(retries + 1):
        if deadline - time.monotonic() <= 0:
            return exhausted()
        print("[{}] attempt {}; remaining {:.1f}s; logs {}".format(
            label, attempt + 1, deadline - time.monotonic(), directory), flush=True)
        options = {"creationflags": subprocess.CREATE_NEW_PROCESS_GROUP} if os.name == "nt" else {"start_new_session": True}
        process = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                   env=environment, **options)
        logfile = directory / "attempt-{}.log".format(attempt + 1)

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
            print("::error::[{}] timed out; capturing JVM stacks before terminating the process tree".format(label), flush=True)
            capture_stacks(directory, process, budget=max(0, min(45, reserve - 30)))
            try:
                stop_tree(process)
            except (OSError, subprocess.SubprocessError) as error:
                (directory / "termination-error.txt").write_text(str(error), encoding="utf-8")
                process.kill()
            copier.join(timeout=5)
            (directory / "timeout.txt").write_text(label + ": exceeded {:.1f}s\n".format(limit), encoding="utf-8")
            return finish(124, "timeout")
        copier.join(timeout=5)
        if code == 0 or attempt == retries:
            return finish(code, "success" if code == 0 else "command-failed")
        output = logfile.read_text(encoding="utf-8", errors="replace")
        if not download_failure(output) or environment.get("IGINX_MAVEN_OFFLINE") == "true":
            return finish(code, "command-failed")
        delay = 15 * (attempt + 1)
        if time.monotonic() + delay >= deadline:
            return exhausted()
        # Only CI-owned settings may change. Caller-provided settings flow unchanged to children.
        retry = retry_command(command, output, allow_mirror=not explicit_settings)
        selected = settings_argument(retry) if is_maven(retry) else None
        if selected and not explicit_settings:
            persist_settings(selected, state_file, environment)
        command = retry
        print("[{}] dependency download failed; retrying in {}s within the original deadline".format(label, delay), flush=True)
        time.sleep(delay)
    return finish(code, "command-failed")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--timeout", type=float, required=True)
    parser.add_argument("--label", required=True)
    parser.add_argument("--retry-downloads", type=int, default=0)
    parser.add_argument("--cleanup-reserve", type=float, default=None)
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    command = args.command[1:] if args.command[:1] == ["--"] else args.command
    if not command or args.timeout <= 0 or args.retry_downloads < 0:
        parser.error("a command, positive timeout and nonnegative retry count are required")
    return run(command, args.timeout, args.label, args.retry_downloads, reserve=args.cleanup_reserve)


if __name__ == "__main__":
    sys.exit(main())
