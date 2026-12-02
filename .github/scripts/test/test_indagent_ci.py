import subprocess
import unittest

import indagent_ci as ci


class PlanTests(unittest.TestCase):
    def plan(self, stage, **changes):
        args = dict(stage=stage, number=694 + stage, head=ci.BRANCHES[stage],
                    head_repo="IGinX-THU/IGinX", repository="IGinX-THU/IGinX")
        args.update(changes)
        return ci.plan(**args)

    def test_only_exact_first_eight_prs_use_focused_tests(self):
        for stage in range(8):
            with self.subTest(stage=stage):
                plan = self.plan(stage)
                self.assertFalse(plan["full"])
                self.assertIn("focused-regression", plan["required"])
                self.assertIn("unit-test", plan["required"])
                self.assertEqual(stage > 0, "security-test" in plan["required"])
                self.assertTrue(plan["classes"])

    def test_final_pr_and_other_prs_require_every_default_job(self):
        for plan in [self.plan(8), self.plan(0, number=900), self.plan(3, head="feature"),
                     self.plan(3, head_repo="contributor/IGinX"), self.plan(0, number=0, head="")]:
            self.assertTrue(plan["full"])
            self.assertTrue(set(ci.FULL_JOBS) <= set(plan["required"]))
            self.assertNotIn("focused-regression", plan["required"])
        self.assertTrue(self.plan(8)["verify_stack"])
        self.assertFalse(self.plan(8, number=900)["verify_stack"])

    def test_stage_cannot_silently_select_a_smaller_suite(self):
        with self.assertRaises(ValueError):
            self.plan(8, number=694, head=ci.BRANCHES[0])

    def test_etcd_changes_are_regressed_with_both_backends(self):
        for stage in (6, 7):
            self.assertEqual(["zookeeper", "etcd"], self.plan(stage)["metadata"])

    def test_session_plan_keeps_the_default_fixture_initialization_order(self):
        # CLEAR DATA preserves fragment boundaries from the first inserted paths.
        # Derive the expected order from the existing suite, not the focused plan.
        config = (ci.ROOT / "test/src/test/resources/testConfig.properties").read_text(encoding="utf-8")
        default_order = next(line.split("=", 1)[1].split(",")
                             for line in config.splitlines() if line.startswith("test-list="))
        selected = {"SQLSessionIT", "NewSessionIT", "CompactionIT"}
        self.assertEqual([name for name in default_order if name in selected], self.plan(7)["classes"])

    def test_legacy_compatibility_does_not_seed_the_full_suite_fragment_layout(self):
        config = (ci.ROOT / "test/src/test/resources/testConfig.properties").read_text(encoding="utf-8")
        for key in ("test-list=", "vectordb-test-list="):
            names = next(line.split("=", 1)[1].split(",")
                         for line in config.splitlines() if line.startswith(key))
            with self.subTest(suite=key):
                # LegacyBehaviorIT writes its own paths. The existing SQL fixture
                # must establish the metadata first, just as in the original suite.
                self.assertLess(names.index("SQLSessionIT"), names.index("LegacyBehaviorIT"))

    def test_gate_rejects_failure_cancel_skip_and_missing_required_jobs(self):
        required = self.plan(8)["required"]
        for status in ("failure", "cancelled", "skipped", None):
            results = {job: {"result": "success"} for job in required}
            if status is None:
                del results["cluster-test"]
            else:
                results["cluster-test"]["result"] = status
            with self.subTest(status=status), self.assertRaises(ValueError):
                ci.check_results(results, required)

    def test_gate_allows_only_intentionally_unselected_jobs_to_skip(self):
        required = self.plan(4)["required"]
        results = {job: {"result": "success"} for job in required}
        results["cluster-test"] = {"result": "skipped"}
        ci.check_results(results, required)
        results["cluster-test"] = {"result": "failure"}
        with self.assertRaises(ValueError):
            ci.check_results(results, required)

    def test_gate_rejects_an_empty_plan(self):
        with self.assertRaises(ValueError):
            ci.check_results({}, [])

    def test_full_gate_cannot_ignore_an_additional_skipped_regression(self):
        required = self.plan(8)["required"]
        results = {job: {"result": "success"} for job in required}
        ci.check_results(results, required, full=True)
        for job in ("focused-regression", "new-regression"):
            with self.subTest(job=job), self.assertRaises(ValueError):
                ci.check_results(dict(results, **{job: {"result": "skipped"}}), required, full=True)

    def test_stack_rejects_a_new_predecessor_not_in_final_head(self):
        tips = {branch: str(i) for i, branch in enumerate(ci.BRANCHES[:-1])}
        ci.check_ancestry("final", tips, lambda command: subprocess.CompletedProcess(command, 0))
        with self.assertRaises(ValueError):
            ci.check_ancestry("final", tips, lambda command: subprocess.CompletedProcess(command, int(command[-2] == "3")))
        del tips[ci.BRANCHES[0]]
        with self.assertRaises(ValueError):
            ci.check_ancestry("final", tips, lambda command: subprocess.CompletedProcess(command, 0))


if __name__ == "__main__":
    unittest.main()
