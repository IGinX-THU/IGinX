#!/usr/bin/env python3
#
# IGinX - the polystore system with high performance
# Copyright (C) Tsinghua University
# TSIGinX@gmail.com
#
# This program is free software; you can redistribute it and/or
# modify it under the terms of the GNU Lesser General Public
# License as published by the Free Software Foundation; either
# version 3 of the License, or (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the GNU
# Lesser General Public License for more details.
#
# You should have received a copy of the GNU Lesser General Public License
# along with this program; if not, write to the Free Software Foundation,
# Inc., 51 Franklin Street, Fifth Floor, Boston, MA  02110-1301, USA.
#

"""Run outside Maven with JDK 21. Resolve each revision's classpath before starting."""
import argparse
import csv
import json
import math
import os
from pathlib import Path
import platform
import statistics
import subprocess


HERE = Path(__file__).resolve().parent
CASES = (("main", "LEGACY"), ("original", "PARQUET"), ("current", "PARQUET"),
         ("original", "ARROW"), ("current", "ARROW"))
JVM = ["java", "-XX:ActiveProcessorCount=4", "-Xms256m", "-Xmx768m",
       "-XX:MaxDirectMemorySize=512m", "-Dfile.encoding=UTF-8"]
for package in ("java.nio", "java.lang", "java.util", "java.io", "sun.nio.ch", "java.math",
                "java.time", "java.net", "java.util.concurrent"):
    JVM.append(f"--add-opens=java.base/{package}=ALL-UNNAMED")


def classpath(root, classes):
    target = root.resolve() / "dataSource/filesystem/target"
    dependencies = (target / "lab.classpath").read_text(encoding="utf-8").strip()
    return os.pathsep.join(map(str, [classes, target / "test-classes", target / "classes", dependencies]))


def execute(command, env, log):
    with log.open("w", encoding="utf-8") as out:
        process = subprocess.run(command, stdout=out, stderr=subprocess.STDOUT, env=env, timeout=900)
    if process.returncode:
        raise RuntimeError(f"Process failed with code {process.returncode}, see {log}")


def samples(log, batches=16):
    result = []
    for line in log.read_text(encoding="utf-8", errors="replace").splitlines():
        if not line.startswith("SAMPLE "):
            continue
        name, numbers = line[7:].split(",", 1)
        fields = json.loads("[" + numbers + "]")
        if len(fields) != 11 or len(fields[-2]) != batches or len(fields[-1]) != 64:
            raise ValueError(f"Incomplete sample in {log}")
        result.append((name, *fields))
    if len(result) != 3 or [row[1] for row in result] != [0, 1, 2]:
        raise ValueError(f"Expected a cold sample, second warm-up and one final sample in {log}")
    return result


def percentile(series, p):
    return sorted(series)[math.ceil(len(series) * p) - 1]


def row(sample):
    fmt, run, size, elapsed, written, reopen, first, heap, direct, gc, writes, queries = sample
    return (fmt, run, size, round(size * 1e9 / elapsed, 2), written, percentile(writes, .99),
            percentile(queries, .95), percentile(queries, .99), reopen, first, heap, direct, gc)


def report(path, entries, batches):
    with path.open("w", encoding="utf-8", newline="") as out:
        writer = csv.writer(out)
        writer.writerow(("revision", "round", "format", "pass", "rows", "rows_per_s", "write_bytes",
                         "write_p99_ns", "query_p95_ns", "query_p99_ns", "reopen_ns", "first_row_ns",
                         "sampled_heap_bytes", "sampled_direct_bytes", "gc_ms"))
        for revision, index, log in entries:
            for sample in samples(log, batches):
                writer.writerow((revision, index, *row(sample)))
    for revision, fmt in CASES:
        observations = [row(s) for name, _, log in entries if name == revision
                        for s in samples(log, batches) if s[0] == fmt and s[1] == 2]
        if observations:
            print(revision, fmt, "median", [statistics.median(values)
                                            for values in list(zip(*observations))[3:9]])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("main", "original", "current", "output"):
        parser.add_argument("--" + name, type=Path, required=True)
    parser.add_argument("--rows", default=8192, type=int)
    parser.add_argument("--batches", default=16, type=int)
    parser.add_argument("--order", default="forward", choices=("forward", "reverse", "shuffle"))
    parser.add_argument("--rounds", default=5, type=int)
    parser.add_argument("--recovery", action="store_true")
    parser.add_argument("--resources", action="store_true")
    args = parser.parse_args()
    if args.batches <= 0 or args.rows <= 0 or args.rows % args.batches or args.rounds < 5:
        parser.error("Use a positive row count divisible by --batches and at least five independent rounds")
    out = args.output.resolve()
    classes = out / "classes"
    classes.mkdir(parents=True, exist_ok=False)
    environments = {name: dict(os.environ, CLASSPATH=classpath(getattr(args, name), classes))
                    for name in ("main", "original", "current")}
    execute(["javac", "-proc:none", "-d", str(classes), str(HERE / "FileLsmComparison.java"),
             str(HERE / "FileLsmRecovery.java"), str(HERE / "FileLsmResources.java")], environments["current"], out / "compile.log")
    metadata = {"platform": platform.platform(), "java": JVM, "order": args.order, "rows": args.rows, "batches": args.batches}
    for name in environments:
        metadata[name] = subprocess.check_output(["git", "-C", str(getattr(args, name)), "rev-parse",
                                                  "HEAD"], text=True).strip()
    (out / "run.json").write_text(json.dumps(metadata, indent=2) + "\n", encoding="utf-8")
    entries = []
    for index in range(args.rounds):
        offset = index % len(CASES)
        for revision, fmt in CASES[offset:] + CASES[:offset]:
            root = out / str(index) / (revision + "-" + fmt)
            root.mkdir(parents=True)
            log = root / "run.log"
            execute(JVM + ["FileLsmComparison", fmt, str(root), "3", str(args.rows), args.order, str(args.batches)],
                    environments[revision], log)
            samples(log, args.batches)
            entries.append((revision, index, log))
    report(out / "measurements.csv", entries, args.batches)
    with (out / "flush.csv").open("w", newline="", encoding="utf-8") as stream:
        writer = csv.writer(stream)
        writer.writerow(("revision", "round", "format", "sample", "batch", "insert_ns", "close_ns"))
        for revision, index, log in entries:
            drains = dict(tuple(map(int, line[6:].split(","))) for line in
                          log.read_text(encoding="utf-8", errors="replace").splitlines()
                          if line.startswith("DRAIN "))
            for sample in samples(log, args.batches):
                for batch, nanos in enumerate(sample[-2], 1):
                    writer.writerow((revision, index, sample[0], sample[1], batch, nanos,
                                     drains[sample[1]] if batch == args.batches else ""))
    if args.resources:
        flags = [flag for flag in JVM if not flag.startswith(("-Xmx", "-XX:MaxDirectMemorySize="))]
        for rows in (100000, 1000000):
            for fmt in ("PARQUET", "ARROW"):
                unit = out / f"iginx_scan_{fmt}{rows}"
                log = unit.with_suffix(".log")
                execute(flags + ["-Xmx256m", "-XX:MaxDirectMemorySize=256m", "FileLsmResources",
                                 fmt, str(unit), str(rows)], environments["current"], log)
                result, = [line for line in log.read_text(encoding="utf-8", errors="replace").splitlines()
                           if line.startswith("SCAN ")]
                print(result)
    if args.recovery:
        for rows, batches in ((10000, 228), (100000, 16)):
            for fmt in ("PARQUET", "ARROW"):
                unit = out / f"iginx_{fmt}{rows}"
                for mode in ("write", "verify"):
                    log = unit.with_suffix(f".{mode}.log")
                    execute(JVM + ["FileLsmRecovery", mode, fmt, str(unit), str(rows), str(batches)],
                            environments["current"], log)
                    marker = "DELETE " if mode == "write" else "VERIFIED "
                    result, = [line for line in log.read_text(encoding="utf-8", errors="replace").splitlines()
                               if line.startswith(marker)]
                    print(result)


if __name__ == "__main__":
    main()
