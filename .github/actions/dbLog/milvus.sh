#!/bin/sh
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


# Diagnostics must be available even after a test deadline; do not scan database volumes.
# A stalled Docker daemon must not consume the remaining job time or block report upload.
diagnose() {
    timeout --kill-after=2s 10s "$@"
    status=$?
    if [ "$status" -ne 0 ]; then
        printf 'Diagnostic command exited with status %s: %s\n' "$status" "$*" >&2
    fi
    return 0
}

mkdir -p .ci-diagnostics/services
for compose in 1953[0-2]/docker-compose-1953[0-2].yml; do
    [ -f "$compose" ] || continue
    port=${compose%%/*}
    log=".ci-diagnostics/services/milvus-$port.log"
    diagnose docker compose -f "$compose" ps --all > "$log" 2>&1
    diagnose docker compose -f "$compose" logs --no-color --tail 1000 >> "$log" 2>&1
    ids=$(diagnose docker compose -f "$compose" ps --all --quiet 2>> "$log")
    if [ -n "$ids" ]; then
        diagnose docker inspect --format '{{.Name}} {{json .State}}' $ids >> "$log" 2>&1
    fi
    diagnose docker stats --no-stream >> "$log" 2>&1
    tail -n 100 "$log"
done
