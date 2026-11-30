from pathlib import Path
import tempfile
import unittest
import xml.etree.ElementTree as ET

from assert_test_reports import OPTIMIZER_CLASS, OPTIMIZER_METHODS, verify_report


class ReportTests(unittest.TestCase):
    def report(self):
        suite = ET.Element("testsuite", name=OPTIMIZER_CLASS, tests="12", skipped="12",
                           failures="0", errors="0")
        for name in sorted(OPTIMIZER_METHODS):
            ET.SubElement(ET.SubElement(suite, "testcase", name=name), "skipped")
        return suite

    def verify(self, suite, disabled):
        with tempfile.TemporaryDirectory() as directory:
            report = Path(directory) / "TEST.xml"
            ET.ElementTree(suite).write(report, encoding="utf-8")
            verify_report(report, 1, optimizer_disabled=disabled)

    def test_all_skipped_requires_the_explicit_disabled_optimizer_matrix(self):
        self.verify(self.report(), True)
        with self.assertRaises(ValueError):
            self.verify(self.report(), False)
        suite = self.report()
        suite.set("name", "example.OtherTest")
        with self.assertRaises(ValueError):
            self.verify(suite, True)

    def test_disabled_optimizer_cannot_hide_missing_or_changed_methods(self):
        for change in ("missing", "duplicate", "unknown", "executed", "no-cases"):
            suite = self.report()
            if change == "missing":
                suite.remove(suite[0])
            elif change == "duplicate":
                suite[0].set("name", suite[1].get("name"))
            elif change == "unknown":
                suite[0].set("name", "unexpected")
            elif change == "executed":
                suite[0].remove(suite[0][0])
            else:
                suite.clear()
                suite.set("name", OPTIMIZER_CLASS)
            with self.subTest(change=change), self.assertRaises(ValueError):
                self.verify(suite, True)

    def test_disabled_optimizer_cannot_hide_a_failure_or_error(self):
        for kind in ("failure", "error"):
            suite = self.report()
            ET.SubElement(suite[0], kind)
            with self.subTest(kind=kind), self.assertRaises(ValueError):
                self.verify(suite, True)

    def test_missing_and_empty_reports_still_fail(self):
        with tempfile.TemporaryDirectory() as directory, self.assertRaises(ValueError):
            verify_report(Path(directory) / "missing.xml", 1, optimizer_disabled=True)
        with self.assertRaises(ValueError):
            self.verify(ET.Element("testsuite", name="example.Empty", tests="0"), True)


if __name__ == "__main__":
    unittest.main()
