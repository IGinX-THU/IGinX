import os
from pathlib import Path
import re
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

    def test_restart_workflow_wraps_every_maven_step_with_run_bounded(self):
        workflow = (REPO_ROOT / ".github/workflows/restart-test.yml").read_text(encoding="utf-8")
        mvn_lines = [line.strip() for line in workflow.splitlines() if re.search(r"\bmvn\b", line)]
        self.assertGreaterEqual(len(mvn_lines), 6)
        for line in mvn_lines:
            self.assertIn("run_bounded.py", line, f"Unwrapped mvn command in restart-test.yml: {line}")
            self.assertIn("--retry-downloads", line, f"Missing --retry-downloads in restart-test.yml: {line}")


if __name__ == "__main__":
    unittest.main()
