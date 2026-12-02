import json
from pathlib import Path
import tempfile
import unittest

import paired_controls as controls


class PairedControlReportTests(unittest.TestCase):
    def fixture(self, root):
        reference = dict(baseline="original", groups={})
        for group in controls.GROUPS:
            pair = {}
            for phase, value, unchanged in (("before", "200", False), ("after", "101", True)):
                row = dict(id=group + "/case", phase=phase, value=value, unchanged=unchanged)
                (root / (group + "-" + phase + ".jsonl")).write_text(json.dumps(row) + "\n", encoding="utf-8")
                pair[phase] = {row["id"]: dict(value=value, unchanged=unchanged)}
            reference["groups"][group] = pair
        return reference

    def test_complete_exact_pairs_pass(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            self.assertEqual(len(controls.GROUPS), controls.verify(root, self.fixture(root))["controls"])

    def test_missing_duplicate_phase_and_changed_original_are_rejected(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            reference = self.fixture(root)
            path = root / "permissions-before.jsonl"
            original = path.read_text()
            for bad in ("", original + original, original.replace('"before"', '"after"'), original.replace('"200"', '"401"')):
                path.write_text(bad)
                with self.subTest(bad=bad), self.assertRaises(ValueError):
                    controls.verify(root, reference)

    def test_higher_total_cannot_replace_a_missing_operation(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            reference = self.fixture(root)
            path = root / "permissions-after.jsonl"
            value = json.loads(path.read_text())
            value["id"] = "different/case"
            path.write_text(json.dumps(value) + "\n")
            with self.assertRaises(ValueError): controls.verify(root, reference)

    def test_denial_with_side_effects_is_never_accepted(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            reference = self.fixture(root)
            path = root / "permissions-after.jsonl"
            path.write_text(path.read_text().replace("true", "false"))
            # Even an incorrectly edited reference cannot bless a denied mutation.
            reference["groups"]["permissions"]["after"]["permissions/case"]["unchanged"] = False
            with self.assertRaises(ValueError): controls.verify(root, reference)

    def test_missing_group_is_not_optional(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            reference = self.fixture(root)
            del reference["groups"]["metadata-etcd"]
            with self.assertRaises(ValueError): controls.verify(root, reference)

    def test_junit_skips_failures_and_renamed_methods_are_rejected(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            for name, method in controls.METHODS.items():
                (root / ("TEST-cn.edu.tsinghua.iginx.filesystem.security." + name + ".xml")).write_text(
                    '<testsuite><testcase name="' + method + '"/></testsuite>')
            controls.verify_reports(root)
            name, method = next(iter(controls.METHODS.items()))
            path = root / ("TEST-cn.edu.tsinghua.iginx.filesystem.security." + name + ".xml")
            for problem in ("skipped", "failure", "error"):
                path.write_text('<testsuite><testcase name="' + method + '"><' + problem + '/></testcase></testsuite>')
                with self.assertRaises(ValueError): controls.verify_reports(root)


if __name__ == "__main__":
    unittest.main()
