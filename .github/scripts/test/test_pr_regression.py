from pathlib import Path
import tempfile
import unittest

from run_pr_regression import methods, verify_report


class CoverageTests(unittest.TestCase):
    def test_inherited_tests_and_explicit_ignores_are_discovered(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "Base.java").write_text('class Base { @Test public void inherited() {} }')
            (root / "Child.java").write_text('''class Child extends Base {
                @Test(timeout = 5000) public void current() {}
                @Ignore // existing documented exclusion
                @Test public void disabled() {}
            }''')
            self.assertEqual({"inherited": False, "current": False, "disabled": True},
                             methods("Child", {p.stem: p for p in root.glob("*.java")}))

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


if __name__ == "__main__":
    unittest.main()
