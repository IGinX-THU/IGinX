#!/usr/bin/env bash
#
# IGinX - the polystore system with high performance
# Copyright (C) Tsinghua University
# TSIGinX@gmail.com
#
# This program is free software; you can redistribute it and/or
# modify it under the terms of the GNU Lesser General Public
# License as published by the Free Software Foundation; either
# version 3 of the License, or (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the GNU
# Lesser General Public License for more details.
#
# You should have received a copy of the GNU Lesser General Public License
# along with this program; if not, write to the Free Software Foundation,
# Inc., 51 Franklin Street, Fifth Floor, Boston, MA  02110-1301, USA.
#

# The Windows runner starts Linux containers in WSL. Keep startup observable
# through the Actions console even if the VM goes away before artifact upload.
set -euo pipefail
mkdir -p .ci-diagnostics/services
exec > >(tee -a .ci-diagnostics/services/milvus-startup.log) 2>&1

diagnose() {
    date -u
    free -m || true
    df -h / . || true
    ps -eo pid,comm,rss,pcpu --sort=-rss | head -12 || true
    timeout -k 3 10 sudo -n docker stats --no-stream --format '{{.Name}} {{.CPUPerc}} {{.MemUsage}}' || true
}

fail_start() {
    echo "::error::Milvus on port $port did not start within the startup budget"
    diagnose
    timeout -k 3 12 sudo -n docker compose -f "$compose" ps -a || true
    timeout -k 3 15 sudo -n docker compose -f "$compose" logs --no-color --tail 100 || true
    exit 1
}

# Pull and initialize sequentially to avoid three simultaneous cold starts.
# The workflow step also bounds WSL installation and daemon failures.
deadline=$((SECONDS + 720))
for port in "$@"; do
    [[ "$port" =~ ^[0-9]{1,5}$ ]] || exit 2
    compose="$port/docker-compose-$port.yml"
    [[ -f "$compose" ]] || exit 2
    echo "Starting $compose"
    diagnose
    remaining=$((deadline - SECONDS))
    ((remaining > 0)) || fail_start
    timeout -k 10 "$remaining" sudo -n docker compose -f "$compose" up -d &
    launch=$!
    next_sample=$((SECONDS + 30))
    while kill -0 "$launch" 2>/dev/null; do
        sleep 3
        if (( SECONDS >= deadline )); then
            wait "$launch" || true
            fail_start
        fi
        if (( SECONDS >= next_sample )); then
            diagnose
            next_sample=$((SECONDS + 30))
        fi
    done
    wait "$launch" || fail_start
    ready=0
    next_sample=0
    while (( SECONDS < deadline )); do
        if timeout -k 2 8 sudo -n docker compose -f "$compose" exec -T standalone \
            curl -fsS --max-time 4 http://localhost:9091/healthz; then
            ready=1
            break
        fi
        if (( SECONDS >= next_sample )); then
            diagnose
            next_sample=$((SECONDS + 30))
        fi
        sleep 4
    done
    (( ready == 1 )) || fail_start
    echo "Milvus on $port is ready after ${SECONDS}s"
done
