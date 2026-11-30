#!/bin/bash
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

# Wait for health before running setup or handing the database to a test.
# Allow a bounded cold-start interval on shared CI runners.
wait_for_influxdb() {
  local port="$1" directory="$2"
  local budget="${INFLUX_STARTUP_TIMEOUT:-120}"
  if ! [[ "$budget" =~ ^[1-9][0-9]*$ ]]; then
    echo "INFLUX_STARTUP_TIMEOUT must be a positive number of seconds" >&2
    return 1
  fi
  local deadline=$((SECONDS + budget))
  local remaining probe_timeout delay
  while true; do
    remaining=$((deadline - SECONDS))
    probe_timeout=2
    if [ "$remaining" -lt 2 ]; then probe_timeout=1; fi
    # Also probe after the final sleep; the service may have become ready then.
    if curl --fail --silent --connect-timeout 1 --max-time "$probe_timeout" \
        "http://127.0.0.1:$port/health" | grep -q '"status"[[:space:]]*:[[:space:]]*"pass"'; then
      echo "InfluxDB on port $port is up!"
      return 0
    fi
    remaining=$((deadline - SECONDS))
    if [ "$remaining" -le 0 ]; then break; fi
    echo "Waiting for InfluxDB on port $port ($remaining seconds remaining)"
    delay=2
    if [ "$remaining" -lt 2 ]; then delay="$remaining"; fi
    sleep "$delay"
  done
  echo "InfluxDB on port $port did not become healthy within $budget seconds" >&2
  local logfile
  for logfile in "$directory/influxdb.log" "$directory"/logs/*.log; do
    if [ -f "$logfile" ]; then tail -n 100 "$logfile" >&2; fi
  done
  if [ -f "$directory/influxdb.pid" ]; then
    echo "InfluxDB PID: $(cat "$directory/influxdb.pid")" >&2
    ps -p "$(cat "$directory/influxdb.pid")" -o pid=,etime=,args= \
      >&2 || true
  fi
  return 1
}
