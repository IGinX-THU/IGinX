#!/usr/bin/env python3
"""Configure isolated Neo4j CI instances and require an authenticated query before use."""
import argparse
import base64
import json
from pathlib import Path
import socket
import time
import urllib.error
import urllib.request


def configure(instance, port, instances):
    if instances < 1 or not 0 < port < 65536 or int("1" + str(port)) >= 65536:
        raise ValueError("invalid Neo4j instance count or port")
    settings = {
        "server.http.listen_address": ":1" + str(port),
        "server.bolt.listen_address": ":" + str(port),
        "dbms.memory.transaction.total.max": "4G",
        "dbms.security.procedures.unrestricted": "apoc.*",
        "dbms.security.procedures.allowlist": "apoc.*",
    }
    # The distribution sizes each process for the whole host. DB-CE starts three
    # instances alongside Maven and IGinX; their heaps/page caches must be bounded.
    # Preserve the existing single-instance TPC-H memory/performance configuration.
    if instances > 1:
        settings.update({"server.memory.heap.initial_size": "512m",
                         "server.memory.heap.max_size": "1g",
                         "server.memory.pagecache.size": "256m"})
    path = Path(instance) / "conf/neo4j.conf"
    lines = [line for line in path.read_text(encoding="utf-8").splitlines()
             if line.lstrip().lstrip("#").split("=", 1)[0] not in settings]
    path.write_text("\n".join(lines + [key + "=" + value for key, value in settings.items()]) + "\n",
                    encoding="utf-8")
    (path.parent / "apoc.conf").write_text(
        "apoc.import.file.enabled=true\napoc.export.file.enabled=true\n"
        "apoc.import.file.use_neo4j_config=true\n", encoding="utf-8")


def probe(port, timeout):
    with socket.create_connection(("127.0.0.1", port), timeout=timeout):
        pass
    request = urllib.request.Request(
        "http://127.0.0.1:1" + str(port) + "/db/neo4j/tx/commit",
        data=b'{"statements":[{"statement":"RETURN 1"}]}',
        headers={"Content-Type": "application/json",
                 "Authorization": "Basic " + base64.b64encode(b"neo4j:neo4jtest").decode("ascii")})
    with urllib.request.urlopen(request, timeout=timeout) as response:
        result = json.load(response)
    return (result.get("errors") == [] and len(result.get("results", [])) == 1
            and result["results"][0].get("data") == [{"row": [1], "meta": [None]}])


def diagnostics(instance, port):
    instance = Path(instance)
    for path in [*instance.glob("logs/*.log"), *Path.cwd().glob(f"neo4j{port}*.log")]:
        print(f"--- {path} ---", flush=True)
        # Read only the tail even if the database produced a large debug log.
        with path.open("rb") as source:
            source.seek(max(0, path.stat().st_size - 32768))
            print(source.read().decode("utf-8", errors="replace"), flush=True)


def wait(instance, port, timeout, check=probe, clock=time.monotonic, sleep=time.sleep):
    if timeout <= 0:
        raise ValueError("timeout must be positive")
    deadline = clock() + timeout
    last_error = "query did not return the expected row"
    while True:
        try:
            if check(port, min(3, max(0.1, deadline - clock()))):
                print(f"Neo4j on {port} accepted an authenticated query", flush=True)
                return 0
        except (OSError, urllib.error.URLError, ValueError) as error:
            last_error = str(error)
        remaining = deadline - clock()
        if remaining <= 0:
            print(f"Neo4j on {port} was not ready within {timeout}s: {last_error}", flush=True)
            diagnostics(instance, port)
            return 1
        sleep(min(2, remaining))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("operation", choices=("configure", "wait"))
    parser.add_argument("instance", type=Path)
    parser.add_argument("port", type=int)
    parser.add_argument("--instances", type=int, default=1)
    parser.add_argument("--timeout", type=float, default=180)
    args = parser.parse_args()
    if args.operation == "configure":
        configure(args.instance, args.port, args.instances)
        return 0
    return wait(args.instance, args.port, args.timeout)


if __name__ == "__main__":
    raise SystemExit(main())
