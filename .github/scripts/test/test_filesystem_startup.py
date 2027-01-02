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

"""Exercise the same literal wildcard argument passed by BaseCapacityExpansionIT."""
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[3]
SCRIPT = ROOT / ".github/scripts/dataSources/startup/filesystem.sh"


class FileSystemStartupTest(unittest.TestCase):
    def test_history_layouts(self):
        bash = shutil.which("bash")
        if os.name == "nt":
            bash = str(Path(os.environ["ProgramFiles"]) / "Git/bin/bash.exe")
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            config = root / "core/target/iginx-core-1.0/conf/config.properties"
            config.parent.mkdir(parents=True)
            for layout in ("DEFAULT", "PARQUET", "ARROW", "TSFILE", "MIXED"):
                with self.subTest(layout=layout):
                    shutil.copyfile(ROOT / "conf/config.properties", config)
                    env = dict(os.environ, IGINX_FS_HISTORY_FORMAT=layout)
                    subprocess.run(
                        [bash, "-c", 'source "$1" 6669 6889 test/nt test/iginx_nt true false '
                         '"core/target/iginx-core-*/conf/config.properties" python3 zookeeper',
                         "test", SCRIPT.as_posix()], cwd=temp, env=env, check=True)
                    engines = [line for line in config.read_text(encoding="utf-8").splitlines()
                               if line.startswith("storageEngineList=")]
                    self.assertEqual(len(engines), 1)
                    parts = engines[0].split("#")
                    self.assertEqual(["6669", "filesystem", "iginx_port=6889"], parts[1:4])
                    self.assertIn("dummy_dir=test/nt", parts)
                    self.assertIn("dir=test/iginx_nt", parts)
                    self.assertIn("dummy.struct=FileLsm", parts)
                    if layout == "DEFAULT":
                        self.assertFalse(any(p.startswith("data.struct=") for p in parts))
                    else:
                        self.assertIn("data.struct=FileLsm", parts)
                    self.assertIn("data.config.db.memtable.timeout=0s", parts)
                    self.assertIn("data.config.db.memtable.capacity=1048576", parts)
                    self.assertFalse(any(p.startswith("data.config.write.buffer.") for p in parts))
                    formats = [p for p in parts if p.startswith("data.config.db.storage.fileFormat=")]
                    if layout == "DEFAULT":
                        self.assertEqual([], formats)
                    else:
                        self.assertEqual(["data.config.db.storage.fileFormat=" +
                                          ("PARQUET" if layout == "MIXED" else layout)], formats)


if __name__ == "__main__":
    unittest.main()
