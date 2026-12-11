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

import importlib.util
from pathlib import Path
import unittest


spec = importlib.util.spec_from_file_location("required_checks", Path(__file__).with_name("pr716_checks.py"))
checks = importlib.util.module_from_spec(spec)
spec.loader.exec_module(checks)


class RequiredChecksTests(unittest.TestCase):
    def test_all_matrix_and_acceptance_jobs_must_succeed(self):
        good = {name: {"result": "success"} for name in checks.FULL_JOBS}
        checks.aggregate(good)
        for name in checks.FULL_JOBS:
            for result in ("failure", "cancelled", "skipped"):
                with self.subTest(job=name, result=result), self.assertRaises(ValueError):
                    checks.aggregate(dict(good, **{name: {"result": result}}))
            with self.subTest(missing=name), self.assertRaises(ValueError):
                checks.aggregate({key: value for key, value in good.items() if key != name})
        with self.assertRaises(ValueError):
            checks.aggregate(dict(good, unexpected={"result": "success"}))


if __name__ == "__main__":
    unittest.main()
