import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest


SCRIPTS = Path(__file__).resolve().parents[1] / "iginx"
READY = "IGinX is now in service......"


class IginxStartupTests(unittest.TestCase):
    def run_startup(self, name, mode, stale=False):
        bash = shutil.which("bash")
        if os.name == "nt":
            bash = str(Path(shutil.which("git")).resolve().parents[1] / "bin/bash.exe")
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "startup.sh").write_text(
                (SCRIPTS / name).read_text(encoding="utf-8"), encoding="utf-8")
            if stale:
                (root / "iginx-6889.log").write_text(READY + "\n", encoding="utf-8")
            # Replace only platform configuration/launch commands and real sleeps.
            # The production scripts perform their actual log and deadline checks.
            result = subprocess.run(
                [bash, "-c", """
                    sed() { :; }
                    python3() { :; }
                    sh() {
                        case "$2" in cat*) command sh "$@";; esac
                        return 0
                    }
                    tail() { command tail -n 20 iginx-6889.log; }
                    launch() {
                        case "$STARTUP_MODE" in
                          noisy)
                            echo 'IGinX is now in service......' > iginx-6889.log
                            for ((i=0; i<100; i++)); do
                                echo 'offline peer reconnect stack trace' >> iginx-6889.log
                            done;;
                          failed) echo 'startup failed' > iginx-6889.log;;
                        esac
                    }
                    bash() { launch; }
                    powershell() { launch; }
                    sleep() {
                        if [ "$STARTUP_MODE" = final ] &&
                           [ $((elapsed_time + interval)) -ge "$timeout" ]; then
                            echo 'IGinX is now in service......' >> iginx-6889.log
                        fi
                    }
                    source ./startup.sh 6889 7889 fake-install
                """],
                cwd=root, env={**os.environ, "STARTUP_MODE": mode, "IGINX_CONDA_FLAG": "false"},
                capture_output=True, text=True, encoding="utf-8", timeout=15,
            )
            return result

    def assert_startup(self, mode, code, stale=False):
        for name in ("iginx.sh", "iginx_macos.sh", "iginx_windows.sh"):
            with self.subTest(script=name):
                result = self.run_startup(name, mode, stale)
                self.assertEqual(code, result.returncode, result.stdout + result.stderr)

    def test_ready_marker_survives_reconnect_log_burst(self):
        self.assert_startup("noisy", 0)

    def test_startup_without_ready_marker_fails(self):
        self.assert_startup("failed", 1)

    def test_previous_process_ready_marker_cannot_pass_a_restart(self):
        self.assert_startup("silent", 1, stale=True)

    def test_ready_marker_during_the_final_interval_is_checked(self):
        self.assert_startup("final", 0)


if __name__ == "__main__":
    unittest.main()
