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

"""Paired FileManager smoke test on the same host and volume, using FileLsm's file formats."""
import csv
import os
from pathlib import Path
import platform
import sys

from compare import HERE, JVM, classpath, execute, row, samples


def main(output):
    classes = output / "classes"
    classes.mkdir(parents=True, exist_ok=False)
    env = dict(os.environ, CLASSPATH=classpath(HERE.parents[2], classes))
    execute(["javac", "-proc:none", "-encoding", "UTF-8", "-d", str(classes),
             str(HERE / "FileLsmComparison.java")], env, output / "compile.log")
    cases = (("short", 16, 512, "forward"), ("micro", 64, 8, "forward"),
             ("reverse", 64, 512, "reverse"), ("shuffled", 64, 512, "shuffle"))
    with (output / "samples.csv").open("x", encoding="utf-8", newline="") as stream:
        csv_out = csv.writer(stream)
        csv_out.writerow(("os", "arch", "filesystem", "case", "engine", "rows", "batches",
                          "rows_per_s_incl_close", "close_ns", "reopen_ns", "first_row_ns",
                          "point_p95_ns", "count_ns", "write_bytes", "logical_bytes", "files"))
        for index, (case, batches, size, order) in enumerate(cases):
            engines = ("PARQUET", "ARROW", "TSFILE")
            for engine in (engines[::-1] if index % 2 else engines):
                dest = output / f"{case}-{engine}"
                log = dest.with_suffix(".log")
                execute(JVM + ["FileLsmComparison", engine, str(dest), "3", str(batches * size),
                               order, str(batches), "smoke"], env, log)
                sample = samples(log, batches)[-1]
                lines = log.read_text(encoding="utf-8", errors="replace").splitlines()
                store, = [line[6:] for line in lines if line.startswith("STORE ")]
                close, = [int(line.split(",")[1]) for line in lines if line.startswith("DRAIN 2,")]
                count, = [int(line.split(",")[1]) for line in lines if line.startswith("COUNT 2,")]
                files = [f.stat().st_size for f in (dest / "iginx_r2").rglob("*") if f.is_file()]
                if not files or sample[0] != engine or sample[2] != batches * size:
                    raise ValueError(f"Unexpected result for {case} {engine}")
                speed = round(sample[2] * 1e9 / (sample[3] + close), 2)
                metrics = (platform.system(), platform.machine(), store, case, engine, sample[2],
                           batches, speed, close, sample[5], sample[6], row(sample)[6], count,
                           sample[4], sum(files), len(files))
                csv_out.writerow(metrics)
                stream.flush()
                print(*metrics, flush=True)


if __name__ == "__main__":
    main(Path(sys.argv[1]).resolve())
