"""Require all 360 original-call samples, in addition to JUnit success."""
import csv
import itertools
import json
from pathlib import Path


def verify_samples(path, backend):
    expected = set(itertools.product(range(20), ("GRANT", "ALTER", "DROP"), range(3), range(2)))
    found = set()
    maximum = 0
    with path.open(encoding="utf-8", newline="") as source:
        for row in csv.DictReader(source):
            key = (int(row["round"]), row["change"], int(row["node"]), int(row["session"]))
            latency = int(row["latency_ms"])
            if (key not in expected or key in found or row["backend"] != backend
                    or row["status"] != "401" or row["storage_released"] != "false"
                    or not 0 <= latency < 5000):
                raise ValueError("Invalid original-call sample: " + str(row))
            found.add(key)
            maximum = max(maximum, latency)
    if found != expected:
        raise ValueError("Missing original-call measurements: " + str(expected - found))
    return maximum


def verify_inflight(root, backend):
    proof = json.loads((root / ("target/security-evidence/igt30-inflight-" + backend + ".json")).read_text(encoding="utf-8"))
    if proof.get("backend") != backend or proof.get("workers_reclaimed") is not True:
        raise ValueError("Worker retirement or backend evidence missing")
    path = Path(proof["csv"]).resolve()
    if not path.is_relative_to((root / "dataSource/filesystem/target/security-acceptance").resolve()):
        raise ValueError("Evidence outside this run's acceptance directory")
    maximum = verify_samples(path, backend)
    print(f"IGT-30 {backend}: 360 original calls, maximum={maximum}ms, workers reclaimed")
