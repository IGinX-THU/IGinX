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

import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest

REPO = Path(__file__).resolve().parents[3]
SCRIPT = REPO / ".github/scripts/dataSources/startup/milvus_windows.sh"


class MilvusStartupTest(unittest.TestCase):
    def run_stack(self, fail):
        command_line = ["bash", "start.sh", "19530", "19531"]
        if os.name == "nt":
            git = shutil.which("git")
            bash = Path(git).resolve().parents[1] / "bin/bash.exe" if git else None
            if not bash or not bash.is_file():
                self.skipTest("Git Bash is required to test WSL startup on Windows")
            command_line = [str(bash), "-c",
                            'export PATH="$PWD:/usr/bin:$PATH"; bash start.sh 19530 19531']
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "start.sh").write_bytes(SCRIPT.read_text(encoding="utf-8").encode("utf-8"))
            for port in ("19530", "19531"):
                (root / port).mkdir()
                (root / port / f"docker-compose-{port}.yml").touch()
            for name, body in {
                # Simulate the Linux utilities used inside WSL even when the
                # test host is macOS. The subprocess itself still has a deadline.
                "free": "exit 0",
                "ps": "exit 0",
                "timeout": """test "$1" = -k || exit 64
test "$2" -gt 0 && test "$3" -gt 0 || exit 64
shift 3
exec "$@"
""",
                "sudo": 'test "$1" = -n && shift; exec "$@"',
                "sleep": "exit 0",
                "docker": """echo "$*" >> calls
case "$*" in
  *19530.yml*up*) exit "$FAIL" ;;
  *19530.yml*exec*) touch first-ready ;;
  *19531.yml*up*) test -f first-ready || exit 2 ;;
esac""",
            }.items():
                command = root / name
                command.write_bytes(("#!/bin/bash\n" + body + "\n").encode("utf-8"))
                command.chmod(0o755)
            result = subprocess.run(
                command_line, cwd=root, timeout=30,
                env=dict(os.environ, PATH=tmp + os.pathsep + os.environ["PATH"], FAIL=str(fail)),
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
            self.assertTrue((root / "calls").is_file(), result.stdout)
            calls = (root / "calls").read_text(encoding="utf-8")
            self.assertTrue((root / ".ci-diagnostics/services/milvus-startup.log").exists())
            return result, calls

    def test_stacks_only_start_after_the_previous_health_probe(self):
        result, calls = self.run_stack(0)
        self.assertEqual(0, result.returncode, result.stdout)
        self.assertEqual(2, calls.count("http://localhost:9091/healthz"))

    def test_failure_keeps_diagnostics_and_does_not_start_the_next_stack(self):
        result, calls = self.run_stack(1)
        self.assertNotEqual(0, result.returncode)
        self.assertIn("logs --no-color", calls)
        self.assertNotIn("19531", calls)
