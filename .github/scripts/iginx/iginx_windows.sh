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

sed -i "s/port=[0-9]\+/port=$1/g" $3/conf/config.properties

sed -i "s/#iginx_port=[0-9]\+#/#iginx_port=$1#/g" $3/conf/config.properties

sed -i "s/restPort=[0-9]\+/restPort=$2/g" $3/conf/config.properties

batPath="$3/sbin/start_iginx.bat"

sed -i 's/-Xmx%MAX_HEAP_SIZE% -Xms%MAX_HEAP_SIZE%/-Xmx4g -Xms4g -XX:MaxMetaspaceSize=512M/g' $batPath

echo "starting iginx on windows..."

log_file="iginx-$1.log"
# Truncate synchronously so a previous process cannot satisfy the readiness check.
: > "$log_file"
: > "iginx-$1-error.log"
if [[ "$IGINX_CONDA_FLAG" == "true" ]]; then
  powershell -Command "conda activate $IGINX_CONDA_ENV;Start-Process -FilePath '$batPath' -NoNewWindow -RedirectStandardOutput 'iginx-$1.log' -RedirectStandardError 'iginx-$1-error.log'"
else
  powershell -Command "Start-Process -FilePath '$batPath' -NoNewWindow -RedirectStandardOutput 'iginx-$1.log' -RedirectStandardError 'iginx-$1-error.log'"
fi

sh -c "sleep 3"

timeout=120
interval=4

elapsed_time=0
while true; do
  if grep -Fq "IGinX is now in service......" "$log_file"; then
    echo "IGinX started successfully"
    exit 0
  fi
  if [ $elapsed_time -ge $timeout ]; then
    break
  fi
  sleep $interval
  elapsed_time=$((elapsed_time + interval))
done

echo "cat iginx-$1.log start"

sh -c "cat iginx-$1.log"

echo "cat iginx-$1.log end"

echo "cat iginx-$1-error.log start"

sh -c "cat iginx-$1-error.log"

echo "cat iginx-$1-error.log end"

echo "Error: IGinX failed to start"
exit 1
