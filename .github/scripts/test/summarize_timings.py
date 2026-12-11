"""Summarize observed successful command durations; never turn censored timeouts into samples."""

import argparse
from collections import defaultdict
import json
import math
from pathlib import Path


def summarize(root):
    groups = defaultdict(lambda: {"success": [], "timeouts": 0, "failures": 0})
    for path in Path(root).rglob("result.json"):
        record = json.loads(path.read_text(encoding="utf-8"))
        key = (record["os"], record["backend"], record["label"])
        group = groups[key]
        if record["exit_code"] == 0:
            group["success"].append(record["seconds"])
        elif record["exit_code"] == 124:
            group["timeouts"] += 1
        else:
            group["failures"] += 1
    output = []
    for (system, backend, label), group in sorted(groups.items()):
        samples = sorted(group.pop("success"))
        count = len(samples)
        output.append(dict(group, os=system, backend=backend, label=label, successful_samples=count,
                           maximum_seconds=max(samples) if samples else None,
                           p95_seconds=samples[math.ceil(count * .95) - 1] if count >= 20 else None,
                           sample_status="observed" if count >= 20 else "insufficient-for-p95"))
    return output


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory")
    args = parser.parse_args()
    print(json.dumps(summarize(args.directory), indent=2))
