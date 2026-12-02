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
container=$1
budget=${ORACLE_STARTUP_TIMEOUT:-600}
if ! [[ "$budget" =~ ^[1-9][0-9]*$ ]]; then
  echo 'ORACLE_STARTUP_TIMEOUT must be a positive integer' >&2
  exit 1
fi
deadline=$((SECONDS + budget))
command_budget() {
  local remaining=$((deadline - SECONDS))
  (( remaining > 0 )) || remaining=1
  (( remaining < 10 )) || remaining=10
  echo "$remaining"
}
diagnose() {
  local directory=".ci-diagnostics/oracle-$container"
  mkdir -p "$directory"
  timeout --kill-after=2s 10s docker inspect "$container" > "$directory/inspect.json" 2>&1 || true
  timeout --kill-after=2s 10s docker logs --tail 200 "$container" > "$directory/container.log" 2>&1 || true
  timeout --kill-after=2s 10s docker stats --no-stream "$container" > "$directory/stats.txt" 2>&1 || true
  cat "$directory/inspect.json" "$directory/container.log" "$directory/stats.txt"
}
while true; do
  if ! state=$(timeout --kill-after=2s "$(command_budget)s" docker inspect --format '{{.State.Status}}' "$container"); then
    echo "Cannot inspect Oracle container $container" >&2
    diagnose
    exit 1
  fi
  if [ "$state" = exited ] || [ "$state" = dead ]; then
    echo "Oracle container $container stopped before readiness: $state" >&2
    diagnose
    exit 1
  fi
  # Consume the whole bounded response so pipefail cannot turn grep's early
  # close into a false failure, or a tail window hide an earlier ready marker.
  if [ "$state" = running ] &&
     timeout --kill-after=2s "$(command_budget)s" docker logs "$container" 2>&1 |
       grep -F 'DATABASE IS READY TO USE' > /dev/null; then
    echo "Oracle container $container is ready"
    exit 0
  fi
  if (( SECONDS >= deadline )); then
    echo "Oracle container $container was not ready within ${budget}s" >&2
    diagnose
    exit 1
  fi
  remaining=$((deadline - SECONDS))
  (( remaining < 10 )) || remaining=10
  sleep "$remaining"
done
