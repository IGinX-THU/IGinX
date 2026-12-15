import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest

from test_influx_startup import bash_executable


INSTALLER = Path(__file__).resolve().parents[2] / "actions/setup/redis/install_macos.sh"


class RedisInstallTests(unittest.TestCase):
    def install(self, mode):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            shutil.copyfile(INSTALLER, root / "install.sh")
            result = subprocess.run([bash_executable(), "-c", r'''
                binary() {
                    mkdir -p "$(dirname "$1")"
                    printf '#!/usr/bin/env bash\necho "%s"\n' "$2" > "$1"
                    chmod +x "$1"
                }
                curl() { echo download >> calls; [ "$MODE" != download-failure ]; }
                shasum() { cat > checksum-input; [ "$MODE" != bad-checksum ]; }
                tar() { mkdir -p "$RUNNER_TEMP/iginx-redis-build-8.0.5/redis-8.0.5/src"; }
                make() {
                    echo build >> calls
                    [ "$MODE" != build-failure ] || return 17
                    local version=8.0.5
                    local malloc=jemalloc
                    [ "$MODE" != wrong-build ] || version=8.12.0
                    [ "$MODE" != wrong-allocator ] || malloc=libc
                    binary "$RUNNER_TEMP/iginx-redis-build-8.0.5/redis-8.0.5/src/redis-server" "Redis server v=$version sha=000 malloc=$malloc"
                    binary "$RUNNER_TEMP/iginx-redis-build-8.0.5/redis-8.0.5/src/redis-cli" "redis-cli $version"
                }
                if [ "$MODE" = cached ] || [ "$MODE" = stale-cache ]; then
                    version=8.0.5
                    [ "$MODE" != stale-cache ] || version=8.12.0
                    binary "$RUNNER_TEMP/iginx-redis-8.0.5/bin/redis-server" "Redis server v=$version sha=000 malloc=jemalloc"
                    binary "$RUNNER_TEMP/iginx-redis-8.0.5/bin/redis-cli" "redis-cli $version"
                fi
                source ./install.sh
            '''], cwd=root, capture_output=True, text=True, encoding="utf-8", timeout=20,
                env={**os.environ, "MODE": mode, "RUNNER_TEMP": (root / "runner temp").as_posix(),
                     "GITHUB_PATH": (root / "github-path").as_posix()})
            calls = (root / "calls").read_text().splitlines() if (root / "calls").exists() else []
            exported = (root / "github-path").read_text() if (root / "github-path").exists() else ""
            return result, calls, exported

    def test_cache_hit_requires_exact_server_and_cli_version(self):
        result, calls, exported = self.install("cached")
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertEqual([], calls)
        self.assertTrue(exported.endswith("/iginx-redis-8.0.5/bin\n"))

    def test_stale_cache_is_rebuilt_before_being_exported(self):
        result, calls, exported = self.install("stale-cache")
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertEqual(["download", "build"], calls)
        self.assertTrue(exported)

    def test_bad_download_or_checksum_cannot_reach_the_build(self):
        for mode in ("download-failure", "bad-checksum"):
            with self.subTest(mode=mode):
                result, calls, exported = self.install(mode)
                self.assertNotEqual(0, result.returncode)
                self.assertEqual(["download"], calls)
                self.assertEqual("", exported)

    def test_failed_or_wrong_version_build_is_not_exported(self):
        for mode in ("build-failure", "wrong-build", "wrong-allocator"):
            with self.subTest(mode=mode):
                result, calls, exported = self.install(mode)
                self.assertNotEqual(0, result.returncode)
                self.assertEqual(["download", "build"], calls)
                self.assertEqual("", exported)


if __name__ == "__main__":
    unittest.main()
