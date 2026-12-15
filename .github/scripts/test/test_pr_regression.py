from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from run_pr_regression import class_names, discover_methods, read_discovery, verify_report


class CoverageTests(unittest.TestCase):
    def test_source_layout_resolves_names_without_reading_java(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            package = root / "example"
            package.mkdir()
            (package / "Child.java").write_text('@A ' + ' @A' * 5000)
            self.assertEqual({"Child": "example.Child"}, class_names(["Child"], root))
            with self.assertRaises(ValueError):
                class_names(["Missing"], root)
            (root / "Child.java").write_text('')
            with self.assertRaises(ValueError):
                class_names(["Child"], root)

    def test_discovery_requires_every_class_and_only_approved_ignores(self):
        classes = {"Child": "example.Child", "RestIT": "example.RestIT"}
        good = "example.Child\tinherited\tfalse\nexample.RestIT\tworks\tfalse\nexample.RestIT\tpathValidTest\ttrue\n"
        with tempfile.TemporaryDirectory() as directory:
            manifest = Path(directory) / "discovery.tsv"
            manifest.write_text(good, encoding="utf-8")
            self.assertEqual({"Child": {"inherited": False}, "RestIT": {"works": False, "pathValidTest": True}},
                             read_discovery(manifest, classes))
            for bad in ("", good.splitlines()[0], good + good, good + "other.Class\ttest\tfalse\n",
                        good.replace("pathValidTest", "newIgnore"), good.replace("false", "maybe"),
                        good.replace("works\tfalse", "works\ttrue"), good + "truncated\n"):
                with self.subTest(content=bad), self.assertRaises(ValueError):
                    manifest.write_text(bad, encoding="utf-8")
                    read_discovery(manifest, classes)

    def test_discovery_failure_timeout_and_noop_cannot_reuse_an_old_manifest(self):
        with tempfile.TemporaryDirectory() as directory:
            evidence = Path(directory)
            manifest = evidence / "junit-discovery.tsv"
            for code in (1, 124, 0):
                manifest.write_text("example.Child\tinherited\tfalse\n", encoding="utf-8")
                with self.subTest(exit_code=code), patch("run_pr_regression.run_maven", return_value=code), \
                        self.assertRaises((ValueError, FileNotFoundError)):
                    discover_methods("mvn", {"Child": "example.Child"}, evidence)
                self.assertFalse(manifest.exists())

    def verify(self, content, expected):
        with tempfile.TemporaryDirectory() as directory:
            report = Path(directory) / "TEST.xml"
            report.write_text("<testsuite>" + content + "</testsuite>")
            return verify_report(report, expected)

    def test_only_a_declared_ignore_may_skip(self):
        result = self.verify('<testcase name="works"/><testcase name="old"><skipped/></testcase>',
                             {"works": False, "old": True})
        self.assertEqual(["works"], result["executed"])
        for content in ('<testcase name="works"><skipped/></testcase>',
                        '<testcase name="works"><failure/></testcase>',
                        '<testcase name="works"><error/></testcase>',
                        '<testcase name="old"><skipped/></testcase>', ''):
            with self.subTest(content=content), self.assertRaises(ValueError):
                self.verify(content, {"works": False, "old": True})

    def test_partially_discovered_class_cannot_pass(self):
        with self.assertRaises(ValueError):
            self.verify('<testcase name="one"/>', {"one": False, "two": False})

    def test_duplicate_unknown_and_missing_ignored_methods_cannot_pass(self):
        for content in ('<testcase name="one"/><testcase name="one"/>',
                        '<testcase name="one"/><testcase name="unknown"/>',
                        '<testcase name="one"/>'):
            with self.subTest(content=content), self.assertRaises(ValueError):
                self.verify(content, {"one": False, "old": True})


if __name__ == "__main__":
    unittest.main()
