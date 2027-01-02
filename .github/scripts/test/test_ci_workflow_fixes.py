import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import unittest
import xml.etree.ElementTree as ET
import zipfile


REPO_ROOT = Path(__file__).resolve().parents[3]


class CiWorkflowFixesTests(unittest.TestCase):
    def test_neo4j_windows_setup_does_not_depend_on_unzip(self):
        action = (REPO_ROOT / ".github/actions/setup/neo4j/action.yml").read_text(encoding="utf-8")
        self.assertNotRegex(action, r"\bunzip\b")
        self.assertIn("tar.exe -xf jdk.zip -C jdk17_temp", action)
        self.assertIn("Expand-Archive", action)

    @unittest.skipUnless(os.name == "nt", "Windows native tar.exe zip extraction check")
    def test_windows_native_tar_extracts_jdk_style_zip(self):
        tar_exe = Path(os.environ.get("SystemRoot", r"C:\Windows")) / "System32" / "tar.exe"
        self.assertTrue(tar_exe.exists(), f"Expected built-in bsdtar at {tar_exe}")
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            archive = tmp_path / "jdk.zip"
            with zipfile.ZipFile(archive, "w") as zf:
                zf.writestr("jdk-17.0.9+9/bin/java.exe", "stub-java")
                zf.writestr("jdk-17.0.9+9/release", 'JAVA_VERSION="17.0.9"\n')
            extract_dir = tmp_path / "jdk17_temp"
            extract_dir.mkdir()
            result = subprocess.run(
                [str(tar_exe), "-xf", str(archive), "-C", str(extract_dir)],
                capture_output=True,
                text=True,
                timeout=30,
            )
            self.assertEqual(0, result.returncode, result.stderr)
            self.assertTrue((extract_dir / "jdk-17.0.9+9" / "bin" / "java.exe").is_file())
            self.assertIn("17.0.9", (extract_dir / "jdk-17.0.9+9" / "release").read_text(encoding="utf-8"))

    def test_maven_central_mirror_uses_central_id(self):
        mirror_xml = REPO_ROOT / ".github/maven-central-mirror.xml"
        root = ET.parse(mirror_xml).getroot()
        ns = {"m": "http://maven.apache.org/SETTINGS/1.0.0"}
        mirrors = root.findall(".//m:mirror", ns)
        self.assertEqual(1, len(mirrors))
        mirror = mirrors[0]
        self.assertEqual("central", mirror.findtext("m:id", namespaces=ns))
        self.assertEqual("central", mirror.findtext("m:mirrorOf", namespaces=ns))
        url = mirror.findtext("m:url", namespaces=ns) or ""
        self.assertTrue(url.startswith("https://maven-central.storage-download.googleapis.com/maven2"))

    def test_project_action_reads_version_from_pom_without_mvn_help_plugin(self):
        action = (REPO_ROOT / ".github/actions/project/action.yml").read_text(encoding="utf-8")
        self.assertNotIn("help:evaluate", action)
        self.assertNotRegex(action, r"\bmvn\b")

        root = ET.parse(REPO_ROOT / "pom.xml").getroot()
        m = re.match(r"(\{[^}]+\})", root.tag)
        ns = m.group(1) if m else ""
        props_elem = root.find(f"{ns}properties")
        props = {
            child.tag[len(ns):]: (child.text or "").strip()
            for child in (props_elem if props_elem is not None else ())
        }
        version = (root.findtext(f"{ns}version") or "").strip()
        for _ in range(5):
            resolved = re.sub(r"\$\{([^}]+)\}", lambda x: props.get(x.group(1), x.group(0)), version)
            if resolved == version:
                break
            version = resolved
        self.assertTrue(version)
        self.assertNotIn("${", version)

    def test_pr_ci_workflows_wrap_every_maven_step_with_run_bounded(self):
        files = [
            ".github/workflows/restart-test.yml",
            ".github/workflows/unit-mds.yml",
            ".github/workflows/unit-test.yml",
            ".github/workflows/DB-CE.yml",
            ".github/workflows/standalone-test.yml",
            ".github/workflows/standalone-test-no-optimizer.yml",
            ".github/workflows/case-regression.yml",
            ".github/workflows/cluster-test.yml",
            ".github/workflows/free-thread-test.yml",
            ".github/workflows/remote-test.yml",
            ".github/workflows/assembly-test.yml",
            ".github/workflows/tpc-h.yml",
            ".github/workflows/file-lsm-smoke.yml",
            ".github/workflows/lints.yml",
            ".github/actions/tpchSingleTest/action.yml",
            ".github/scripts/test/test_union.sh",
        ]
        for rel in files:
            content = (REPO_ROOT / rel).read_text(encoding="utf-8")
            mvn_lines = [line.strip() for line in content.splitlines() if re.search(r"\bmvn\b", line)]
            self.assertGreaterEqual(len(mvn_lines), 1, f"Expected mvn calls in {rel}")
            for line in mvn_lines:
                self.assertIn("run_bounded.py", line, f"Unwrapped mvn command in {rel}: {line}")
                self.assertIn("--retry-downloads", line, f"Missing --retry-downloads in {rel}: {line}")

    def test_dotted_maven_properties_are_quoted_where_powershell_runs_them(self):
        # PowerShell splits an unquoted -Da.b=c into -Da and .b=c, and Maven takes the second for a phase.
        unquoted = re.compile(r"""(?<!["'])-D\w+\.[\w.]+=""")
        found = []
        for workflow in sorted((REPO_ROOT / ".github/workflows").glob("*.yml")):
            for job in re.split(r"(?m)^ {2,4}(?=[\w-]+:\s*$)", workflow.read_text(encoding="utf-8")):
                if re.search(r"(?m)^\s*runs-on:\s*(ubuntu|macos)", job):
                    continue
                for step in re.split(r"(?m)^\s*- (?=name:|uses:|run:|if:)", job):
                    if "mvn " in step and not re.search(r"(?m)^\s*shell: bash", step):
                        found += [f"{workflow.name}: {x}" for x in unquoted.findall(step)]
        self.assertEqual([], found)

    def test_tpch_gives_the_new_and_the_old_iginx_separate_metadata_services(self):
        workflow = (REPO_ROOT / ".github/workflows/tpc-h.yml").read_text(encoding="utf-8")
        steps = re.findall(r"(?ms)^            - name: (Run (?:ZooKeeper|etcd)\d)\n(.*?)(?=^            (?:- |# )|\Z)", workflow)
        found = {name: body for name, body in steps}
        self.assertEqual({"Run ZooKeeper1", "Run ZooKeeper2", "Run etcd1", "Run etcd2"}, set(found))
        for name, body in found.items():
            kind = "zookeeper" if "ZooKeeper" in name else "etcd"
            self.assertIn("if: matrix.metadata == '" + kind + "'\n", body, name)
            self.assertIn("uses: ./.github/actions/" + kind + "Runner\n", body, name)
        self.assertIn("port: 2182\n", found["Run ZooKeeper2"])
        self.assertIn("port: 2381\n", found["Run etcd2"])
        old = workflow[workflow.index("- name: Change Old IGinX Config"):workflow.index("- name: Use the release FileLsm write buffer")]
        self.assertIn("zookeeper-port: 2182\n", old)
        self.assertIn("etcd-port: 2381\n", old)

        writer = (REPO_ROOT / ".github/actions/confWriter/action.yml").read_text(encoding="utf-8")
        self.assertIn("etcdEndpoints=http://localhost:${{ inputs.etcd-port }}|g\n", writer)
        service = (REPO_ROOT / ".github/actions/service/etcd/action.yml").read_text(encoding="utf-8")
        # The default instance must stay as it was for every other workflow.
        self.assertIn("run: nohup etcd >etcd.log 2>&1 & echo $! > etcd.pid\n", service)
        for flag in ("--data-dir", "--listen-client-urls", "--advertise-client-urls", "--listen-peer-urls",
                     "--initial-advertise-peer-urls", "--initial-cluster"):
            self.assertIn(flag + " ", service)
        runner = (REPO_ROOT / ".github/actions/etcdRunner/action.yml").read_text(encoding="utf-8")
        self.assertEqual(3, runner.count("              port: ${{ inputs.port }}\n"))

    def test_union_rejects_missing_and_empty_test_plans(self):
        shell = "C:/Program Files/Git/bin/bash.exe" if os.name == "nt" else "bash"
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data = root / "test/src/test/resources"
            data.mkdir(parents=True)
            script = REPO_ROOT / ".github/scripts/test/test_union.sh"
            for contents in (None, b"", b" \r\n\t\n"):
                with self.subTest(contents=contents):
                    if contents is not None:
                        (data / "testTask.txt").write_bytes(contents)
                    result = subprocess.run([shell, str(script)], cwd=root / "test",
                                            capture_output=True, timeout=30)
                    self.assertEqual(1, result.returncode, result.stderr)
                    self.assertIn(b"integration test plan", result.stderr)
                    self.assertNotIn(b"Starting ", result.stdout)

    def test_union_propagates_real_shell_exit_codes_and_test_name(self):
        shell = "C:/Program Files/Git/bin/bash.exe" if os.name == "nt" else "bash"
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            scripts = root / ".github/scripts/test"
            scripts.mkdir(parents=True)
            data = root / "test/src/test/resources"
            data.mkdir(parents=True)
            (data / "testTask.txt").write_bytes(b"SQLSessionIT\nNeverRunIT\n")
            shutil.copyfile(REPO_ROOT / ".github/scripts/test/test_union.sh", scripts / "test_union.sh")
            for code in (1, 124):
                (scripts / "run_bounded.py").write_text(f"raise SystemExit({code})\n")
                result = subprocess.run([shell, "../.github/scripts/test/test_union.sh"],
                                        cwd=root / "test", capture_output=True, timeout=30)
                self.assertEqual(code, result.returncode, result.stderr)
                self.assertIn(b"IGINX_FAILED_TEST=SQLSessionIT", result.stdout)
                # A failed class does not hide later classes; each failure is reported.
                self.assertIn(b"IGINX_FAILED_TEST=NeverRunIT", result.stdout)

    def test_union_preserves_first_exit_code_and_logs_each_class(self):
        shell = "C:/Program Files/Git/bin/bash.exe" if os.name == "nt" else "bash"
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            scripts = root / ".github/scripts/test"
            scripts.mkdir(parents=True)
            data = root / "test/src/test/resources"
            data.mkdir(parents=True)
            names = ["SQLSessionIT", "TransformIT", "UDFIT"]
            (data / "testTask.txt").write_bytes("\r\n".join(names).encode())
            shutil.copyfile(REPO_ROOT / ".github/scripts/test/test_union.sh", scripts / "test_union.sh")
            (scripts / "assert_test_reports.py").write_text("raise SystemExit(0)\n")
            for codes in ((0, 0, 0), (0, 124, 0), (1, 0, 124), (124, 0, 1)):
                with self.subTest(codes=codes):
                    expected = dict(zip(names, codes))
                    (scripts / "run_bounded.py").write_text(
                        f"import sys\ncodes = {expected!r}\n"
                        "raise SystemExit(codes[sys.argv[sys.argv.index('--label') + 1]])\n")
                    result = subprocess.run([shell, "../.github/scripts/test/test_union.sh"],
                                            cwd=root / "test", capture_output=True, timeout=30)
                    self.assertEqual(next((code for code in codes if code), 0), result.returncode)
                    self.assertEqual([name for name, code in expected.items() if code],
                                     re.findall(r"IGINX_FAILED_TEST=(\w+)", result.stdout.decode()))
                    report = (data / "testResult.txt").read_text()
                    for name, code in expected.items():
                        self.assertIn(f"{name} exit={code}", report)

    def test_deadlines_cover_preparation_and_uploads_only_run_on_failure(self):
        for path in (REPO_ROOT / ".github/workflows").glob("*.yml"):
            text = path.read_text(encoding="utf-8")
            for job in re.split(r"^    [\w-]+:\s*$", text, flags=re.MULTILINE):
                if "run_bounded.py" not in job:
                    continue
                self.assertLess(job.index("IGINX_CI_DEADLINE"), job.index("actions/checkout"), path)
                self.assertIn("uses: ./.github/actions/testDiagnostics\n              if: failure() || cancelled()", job, path)

    def test_union_script_allows_long_running_it_and_preserves_exit_code(self):
        script = (REPO_ROOT / ".github/scripts/test/test_union.sh").read_text(encoding="utf-8")
        match = re.search(r'run_bounded\.py\s+--timeout\s+"?(?:\$\{IGINX_TEST_CLASS_TIMEOUT:-)?(\d+)', script)
        self.assertIsNotNone(match, "Expected --timeout on run_bounded.py in test_union.sh")
        self.assertEqual(int(match.group(1)), 1800)
        self.assertIn("rc=$?", script)
        self.assertIn("if [ $rc -ne 0 ]", script)


if __name__ == "__main__":
    unittest.main()
