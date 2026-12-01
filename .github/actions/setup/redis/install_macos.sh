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

# Redis 8.12.0 crashes in zset_btree.c/ZADD and dictSdsKeyCompare/HSET in DB-CE.
# Pin the preceding maintained release instead of changing the tested workload.
# SHA-256: https://github.com/redis/redis-hashes/blob/master/README
version=8.10.3
sha=edde778f6bdee7581e42fc139ca9e07e2822212092f7501f99989656e3629d02
prefix="$RUNNER_TEMP/iginx-redis-$version"
valid_install() {
  [ -x "$prefix/bin/redis-server" ] && [ -x "$prefix/bin/redis-cli" ] &&
    [[ "$("$prefix/bin/redis-server" --version)" == "Redis server v=$version "* ]] &&
    [[ "$("$prefix/bin/redis-cli" --version)" == "redis-cli $version" ]]
}
if ! valid_install; then
  build="$RUNNER_TEMP/iginx-redis-build-$version"
  mkdir -p "$build" "$prefix/bin"
  archive="$build/redis.tar.gz"
  curl --fail --location --retry 3 --connect-timeout 15 --max-time 180 \
    "https://download.redis.io/releases/redis-$version.tar.gz" -o "$archive"
  echo "$sha  $archive" | shasum -a 256 -c -
  tar -xzf "$archive" -C "$build"
  # Explicit core targets avoid optional Redis Stack modules and their toolchains.
  make -C "$build/redis-$version/src" -j2 MALLOC=libc redis-server redis-cli
  install -m 755 "$build/redis-$version/src/redis-server" "$prefix/bin/redis-server"
  install -m 755 "$build/redis-$version/src/redis-cli" "$prefix/bin/redis-cli"
fi
valid_install
echo "$prefix/bin" >> "$GITHUB_PATH"
"$prefix/bin/redis-server" --version
