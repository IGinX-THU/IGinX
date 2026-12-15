import copy
import json
from pathlib import Path
import tempfile
import unittest

import jupiter_reports as reports


class JupiterReportTests(unittest.TestCase):
    def setUp(self):
        self.reference = json.loads(reports.REFERENCE.read_text(encoding="utf-8"))
        self.before = self.reference["result"]
        self.after = dict(methods=sorted(
            (set(self.before["methods"]) - {self.reference["abstract_fixture"]})
            | set(self.reference["required_current"])), failures={})

    def test_current_passes_and_keeps_inherited_remote_test(self):
        reports.verify_jupiter(self.before, self.after)
        self.assertIn("cn.edu.tsinghua.iginx.filesystem.service.remote.LegacyParquetRemoteServiceTest#testInsertAndClear", self.after["methods"])

    def test_matching_historical_failures_are_no_longer_green(self):
        with self.assertRaises(ValueError):
            reports.verify_jupiter(self.before, self.before)

    def test_missing_old_or_new_method_cannot_be_hidden_by_higher_count(self):
        for method in self.after["methods"]:
            current = copy.deepcopy(self.after)
            current["methods"].remove(method)
            current["methods"].append("DifferentTest#padding")
            with self.subTest(method=method), self.assertRaises(ValueError):
                reports.verify_jupiter(self.before, current)

    def test_baseline_is_verified_independently_of_fixed_current(self):
        wrong = copy.deepcopy(self.before)
        wrong["failures"] = {}
        with self.assertRaises(ValueError):
            reports.verify_jupiter(wrong, self.after)

    def test_skipped_duplicate_and_stale_reports_are_rejected(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            folder = root / "dataSource/filesystem/target/surefire-reports"
            folder.mkdir(parents=True)
            report = folder / "TEST-fixture.xml"
            for cases in ('<testcase name="testA"><skipped/></testcase>',
                          '<testcase name="testA"/><testcase name="testA"/>'):
                report.write_text('<testsuite name="cn.edu.filesystem.Test">' + cases + '</testsuite>')
                with self.assertRaises(ValueError):
                    reports.filesystem_results(root)
            reports.clear_reports(root)
            self.assertFalse(report.exists())
            with self.assertRaises(ValueError):
                reports.verify_jupiter(self.before, reports.filesystem_results(root))


if __name__ == "__main__":
    unittest.main()
