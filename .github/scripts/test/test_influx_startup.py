import http.server
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import threading
import unittest


SCRIPTS = Path(__file__).resolve().parents[1] / "dataSources/startup"


def bash_executable():
    if os.name == "nt":
        return str(Path(shutil.which("git")).resolve().parents[1] / "bin/bash.exe")
    return shutil.which("bash")


class InfluxStartupTests(unittest.TestCase):
    def run_startup(self, script, mode, budget="120"):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for name in (script, "wait_influxdb.sh"):
                shutil.copyfile(SCRIPTS / name, root / name)
            # Keep the actual health checks and setup ordering. Replace platform
            # launches, network responses and sleeps with a deterministic clock.
            result = subprocess.run(
                [bash_executable(), "-c", """
                    sh() {
                        if [[ "$2" == *'influx setup '* ]]; then
                            echo "$2" >> setup-calls.txt
                            if [ "$STARTUP_MODE" = late ] && [ "$SECONDS" -lt 32 ]; then
                                return 42
                            fi
                        fi
                    }
                    sudo() { :; }
                    powershell() { :; }
                    curl() {
                        case "$STARTUP_MODE" in
                          never) return 7;;
                          secondary) [[ "$*" == *':8087/health'* ]] && return 7;;
                          late) [ "$SECONDS" -lt 32 ] && return 7;;
                          final) [ "$SECONDS" -lt 4 ] && return 7;;
                        esac
                        echo '{"status": "pass"}'
                    }
                    sleep() { SECONDS=$((SECONDS + $1)); }
                    SECONDS=0
                    source "./$STARTUP_SCRIPT" 8086 8087
                """],
                cwd=root,
                env={**os.environ, "INFLUX_HOME": "fake-install", "STARTUP_SCRIPT": script,
                     "STARTUP_MODE": mode, "INFLUX_STARTUP_TIMEOUT": budget},
                capture_output=True, text=True, encoding="utf-8", timeout=15,
            )
            setup = root / "setup-calls.txt"
            calls = setup.read_text(encoding="utf-8").splitlines() if setup.exists() else []
            return result, calls

    def check_scripts(self, mode, code, setup_count, budget="120"):
        for script in ("influxdb.sh", "influxdb_macos.sh", "influxdb_windows.sh"):
            with self.subTest(script=script):
                result, calls = self.run_startup(script, mode, budget)
                self.assertEqual(code, result.returncode, result.stdout + result.stderr)
                self.assertEqual(setup_count, len(calls), calls)
                for call in calls:
                    self.assertIn("--host http://127.0.0.1:8086", call)

    def test_cold_start_waits_for_health_before_setup(self):
        self.check_scripts("late", 0, 1)

    def test_timeout_fails_without_initializing_an_unready_server(self):
        self.check_scripts("never", 1, 0, "4")

    def test_secondary_instance_must_also_be_ready(self):
        self.check_scripts("secondary", 1, 1, "4")

    def test_readiness_during_final_sleep_is_checked(self):
        self.check_scripts("final", 0, 1, "4")

    def test_invalid_timeout_fails_before_setup(self):
        self.check_scripts("ready", 1, 0, "invalid")

    def test_http_failure_cannot_pass_health_check(self):
        class HealthHandler(http.server.BaseHTTPRequestHandler):
            def do_GET(self):
                self.send_response(self.server.health_status)
                self.end_headers()
                self.wfile.write(b'{"status": "pass"}')

            def log_message(self, *args):
                pass

        for status, expected in ((200, 0), (503, 1)):
            with self.subTest(status=status), tempfile.TemporaryDirectory() as directory:
                shutil.copyfile(SCRIPTS / "wait_influxdb.sh", Path(directory) / "wait_influxdb.sh")
                with http.server.ThreadingHTTPServer(("127.0.0.1", 0), HealthHandler) as server:
                    server.health_status = status
                    thread = threading.Thread(target=server.serve_forever, daemon=True)
                    thread.start()
                    try:
                        result = subprocess.run(
                            [bash_executable(), "-c",
                             'source ./wait_influxdb.sh; wait_for_influxdb "$HEALTH_PORT" .'],
                            cwd=directory,
                            env={**os.environ, "HEALTH_PORT": str(server.server_port),
                                 "INFLUX_STARTUP_TIMEOUT": "1"},
                            capture_output=True, text=True, encoding="utf-8", timeout=15,
                        )
                        self.assertEqual(expected, result.returncode, result.stdout + result.stderr)
                    finally:
                        server.shutdown()
                        thread.join(timeout=5)


if __name__ == "__main__":
    unittest.main()
