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
 

set -e

cd core/target/iginx-core-$1/

iginx_home_path=$PWD

cd ..

log_file="../../iginx-udf.log"
# Create the log synchronously and discard any previous process's ready marker.
# The background launcher may not open its redirected output before we poll it.
: > "$log_file"

if [ -n "$MSYSTEM" ]; then
    windows_path=$(cygpath -w "$iginx_home_path")

    export IGINX_HOME=$windows_path

    powershell -Command "Start-Process -FilePath 'iginx-core-$1/sbin/start_iginx.bat' -NoNewWindow -RedirectStandardOutput '../../iginx-udf.log' -RedirectStandardError '../../iginx-udf-error.log'"
else
    export IGINX_HOME=$iginx_home_path

    sh -c "chmod +x iginx-core-$1/sbin/start_iginx.sh"

    sh -c "nohup iginx-core-$1/sbin/start_iginx.sh > ../../iginx-udf.log 2>&1 &"
fi

timeout=${IGINX_START_TIMEOUT:-120}
if ! [ "$timeout" -ge 0 ] 2>/dev/null; then
  echo "Invalid IGinX startup timeout: $timeout" >&2
  exit 2
fi
interval=2

elapsed_time=0
while true; do
  if [ -f "$log_file" ] && grep -Fq "IGinX is now in service......" "$log_file"; then
    echo "IGinX started"
    exit 0
  fi
  # Check the marker once more after the final sleep, before reporting a timeout.
  if [ $elapsed_time -ge $timeout ]; then
    break
  fi
  sleep $interval
  echo "sleep $interval seconds,waiting iginx start complete"
  elapsed_time=$((elapsed_time + interval))
done
echo "IGinX not started"
if [ -f "$log_file" ]; then
  tail -n 100 "$log_file"
fi
exit 1
