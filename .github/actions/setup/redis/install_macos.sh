#!/usr/bin/env bash
#
# IGinX - the polystore system with high performance
# Copyright (C) Tsinghua University
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU General Public License as published by
# the Free Software Foundation, either version 3 of the License, or
# (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU General Public License for more details.
#
# You should have received a copy of the GNU General Public License
# along with this program.  If not, see <http://www.gnu.org/licenses/>.
#

set -euo pipefail

# macOS Redis builds using the libc allocator (Homebrew 8.12.x and a source build of
# 8.10.3) intermittently segfault inside HSET/ZADD under the integration workload, while
# the Ubuntu runners pass the same workload with Redis 8.0.5 on jemalloc. Mirror that
# known-good configuration instead of changing the tested workload.
# SHA-256: https://github.com/redis/redis-hashes/blob/master/README
version=8.0.5
sha=012bca956fc7151abc2281950e69768ee9c53ce4b36588772041675bc95fd313
prefix="$RUNNER_TEMP/iginx-redis-$version"
valid_install() {
  [ -x "$prefix/bin/redis-server" ] && [ -x "$prefix/bin/redis-cli" ] &&
    [[ "$("$prefix/bin/redis-server" --version)" == "Redis server v=$version "* ]] &&
    [[ "$("$prefix/bin/redis-server" --version)" == *"malloc=jemalloc"* ]] &&
    [[ "$("$prefix/bin/redis-cli" --version)" == "redis-cli $version"* ]]
}
if ! valid_install; then
  build="$RUNNER_TEMP/iginx-redis-build-$version"
  rm -rf "$build"
  mkdir -p "$build" "$prefix/bin"
  archive="$build/redis.tar.gz"
  curl --fail --location --retry 3 --connect-timeout 15 --max-time 180 \
    "https://download.redis.io/releases/redis-$version.tar.gz" -o "$archive"
  echo "$sha  $archive" | shasum -a 256 -c -
  tar -xzf "$archive" -C "$build"
  # Explicit core targets avoid optional Redis modules and their toolchains.
  make -C "$build/redis-$version/src" -j2 MALLOC=jemalloc redis-server redis-cli
  install -m 755 "$build/redis-$version/src/redis-server" "$prefix/bin/redis-server"
  install -m 755 "$build/redis-$version/src/redis-cli" "$prefix/bin/redis-cli"
fi
valid_install
echo "$prefix/bin" >> "$GITHUB_PATH"
"$prefix/bin/redis-server" --version
