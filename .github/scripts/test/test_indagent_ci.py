import re
import subprocess
import tempfile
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


class FileLsmPlanTests(unittest.TestCase):
    FILESYSTEM_PATHS = [
        "dataSource/filesystem/pom.xml",
        "dataSource/filesystem/src/main/java/cn/edu/tsinghua/iginx/filesystem/FileSystemStorage.java",
        ".github/scripts/dataSources/startup/filesystem.sh",
        "test/src/test/java/cn/edu/tsinghua/iginx/integration/expansion/filesystem/FileSystemCapacityExpansionIT.java",
    ]
    OTHER_PATHS = [
        "core/src/main/java/cn/edu/tsinghua/iginx/Iginx.java",
        "dataSource/filesystemx/pom.xml",
        "test/src/test/java/cn/edu/tsinghua/iginx/integration/expansion/redis/RedisCapacityExpansionIT.java",
        ".github/workflows/tests.yml",
    ]

    def plan(self, paths, **changes):
        args = dict(stage=0, number=900, head="feature", head_repo="IGinX-THU/IGinX",
                    repository="IGinX-THU/IGinX", paths=paths)
        args.update(changes)
        return ci.plan(**args)

    def test_filesystem_changes_require_every_file_lsm_job(self):
        for path in self.FILESYSTEM_PATHS:
            with self.subTest(path=path):
                plan = self.plan(self.OTHER_PATHS + [path])
                self.assertTrue(plan["file_lsm"])
                self.assertTrue(set(ci.FILE_LSM_JOBS) <= set(plan["required"]))

    def test_other_changes_keep_the_full_suite_without_file_lsm_jobs(self):
        for paths in ([], self.OTHER_PATHS):
            plan = self.plan(paths)
            self.assertFalse(plan["file_lsm"])
            self.assertFalse(set(ci.FILE_LSM_JOBS) & set(plan["required"]))
            self.assertTrue(set(ci.FULL_JOBS) <= set(plan["required"]))

    def test_unknown_changes_select_the_file_lsm_jobs(self):
        self.assertTrue(self.plan(None)["file_lsm"])

    def test_focused_stack_prs_keep_their_own_selection(self):
        plan = self.plan(self.FILESYSTEM_PATHS, stage=3, number=697, head=ci.BRANCHES[3])
        self.assertFalse(plan["full"])
        self.assertFalse(plan["file_lsm"])

    def test_full_gate_lets_only_unselected_file_lsm_jobs_skip(self):
        required = self.plan(self.OTHER_PATHS)["required"]
        results = {job: {"result": "success"} for job in required}
        results.update({job: {"result": "skipped"} for job in ci.FILE_LSM_JOBS})
        ci.check_results(results, required, full=True)
        for status in ("failure", "cancelled"):
            with self.subTest(status=status), self.assertRaises(ValueError):
                ci.check_results(dict(results, **{ci.FILE_LSM_JOBS[0]: {"result": status}}), required, full=True)

    def test_gate_rejects_a_selected_file_lsm_job_that_did_not_succeed(self):
        required = self.plan(self.FILESYSTEM_PATHS)["required"]
        for job in ci.FILE_LSM_JOBS:
            for status in ("failure", "cancelled", "skipped", None):
                results = {name: {"result": "success"} for name in required}
                if status is None:
                    del results[job]
                else:
                    results[job]["result"] = status
                with self.subTest(job=job, status=status), self.assertRaises(ValueError):
                    ci.check_results(results, required, full=True)

    def test_workflow_selects_and_gates_every_planned_job(self):
        text = (ci.ROOT / ".github/workflows/tests.yml").read_text(encoding="utf-8")
        gate = text[text.index("    analyze-required-test-check:"):]
        for job in ci.FULL_JOBS + ci.FILE_LSM_JOBS + ["security-test"]:
            with self.subTest(job=job):
                self.assertRegex(text, r"(?m)^    " + re.escape(job) + r":$")
                self.assertIn("            - " + job + "\n", gate)
        for job in ci.FILE_LSM_JOBS:
            block = re.search(r"(?ms)^    " + re.escape(job) + r":\n(.*?)^    [\w-]+:$", text).group(1)
            with self.subTest(job=job):
                self.assertIn("        needs: test-plan\n", block)
                self.assertIn("        if: needs.test-plan.outputs.file_lsm == 'true'\n", block)
        self.assertIn("            file_lsm: ${{ steps.plan.outputs.file_lsm }}\n", text)
        self.assertFalse((ci.ROOT / ".github/workflows/file-lsm.yml").exists())

    def test_security_suite_runs_once_on_the_only_writable_structure(self):
        # LegacyParquet is gone, so there is no second structure to run the suite on.
        tests = (ci.ROOT / ".github/workflows/tests.yml").read_text(encoding="utf-8")
        self.assertEqual(1, tests.count("uses: ./.github/workflows/security-test.yml"))
        self.assertNotIn("file-lsm-security", tests)
        text = (ci.ROOT / ".github/workflows/security-test.yml").read_text(encoding="utf-8")
        self.assertNotIn("filesystem-structure", text)
        self.assertNotIn("IGINX_TEST_FILESYSTEM_STRUCTURE", text)

    def test_changed_paths_come_from_the_pull_request_merge_commit(self):
        def git(root, *command):
            return subprocess.check_output(
                ["git", "-c", "user.name=ci", "-c", "user.email=ci@example.invalid",
                 "-c", "commit.gpgsign=false", *command], cwd=root, text=True).strip()
        with tempfile.TemporaryDirectory() as root:
            git(root, "init", "-q", "-b", "main")
            (ci.Path(root) / "base.txt").write_text("base\n", encoding="utf-8")
            git(root, "add", "-A")
            git(root, "commit", "-q", "-m", "base")
            git(root, "checkout", "-q", "-b", "feature")
            target = ci.Path(root) / "dataSource/filesystem"
            target.mkdir(parents=True)
            (target / "pom.xml").write_text("change\n", encoding="utf-8")
            git(root, "add", "-A")
            git(root, "commit", "-q", "-m", "change")
            head = git(root, "rev-parse", "HEAD")
            self.assertIsNone(ci.changed_paths(head, ci.Path(root)))
            git(root, "checkout", "-q", "main")
            (ci.Path(root) / "main.txt").write_text("main\n", encoding="utf-8")
            git(root, "add", "-A")
            git(root, "commit", "-q", "-m", "main moves on")
            git(root, "merge", "-q", "--no-ff", "-m", "merge", "feature")
            self.assertEqual(["dataSource/filesystem/pom.xml"], ci.changed_paths(head, ci.Path(root)))
            self.assertIsNone(ci.changed_paths("0" * 40, ci.Path(root)))


if __name__ == "__main__":
    unittest.main()
