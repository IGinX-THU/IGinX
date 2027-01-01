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

# Java passes a literal version wildcard. Expand it once, without splitting spaces,
# and reject ambiguous distributions before modifying any of them.
shopt -s nullglob
saved_ifs=$IFS
IFS=''
configs=($7)
IFS=$saved_ifs
if [[ ${#configs[@]} != 1 || ! -f "${configs[0]}" ]]; then
  echo "Expected one IGinX configuration matching $7" >&2
  exit 1
fi
config=${configs[0]}

sed -i"" -e "s/^storageEngineList/#storageEngineList/" "$config"

sed -i"" -e "s/^#storageEngineList=127.0.0.1#[0-9]*#filesystem/storageEngineList=127.0.0.1#$1#filesystem/g" "$config"

sed -i"" -e "s/#iginx_port=[0-9]*/#iginx_port=$2/g" "$config"

sed -i"" -e "s/enablePushDown=[^#]*/enablePushDown=false/g" "$config"

sed -i"" -e "s|#dummy_dir=[^#]*|#dummy_dir=$3|g" "$config"

sed -i"" -e "s|#dir=[^#]*|#dir=$4|g" "$config"

sed -i"" -e "s/#has_data=[^#]*/#has_data=$5/g" "$config"

sed -i"" -e "s/#is_read_only=[^#]*/#is_read_only=$6/g" "$config"

sed -i"" -e "s/#data.config.db.memtable.capacity=[0-9]*/#data.config.db.memtable.capacity=1048576/g" "$config"
sed -i"" -e "s/#data.config.db.memtable.timeout=[0-9]*s/#data.config.db.memtable.timeout=0s/g" "$config"
sed -i"" -e "s/#dummy.struct=[^#]*/#dummy.struct=FileLsm/g" "$config"

case "$IGINX_FS_HISTORY_FORMAT" in
  DEFAULT)
    sed -i"" -e "s/#data.struct=FileLsm//g" "$config"
    ;;
  PARQUET|ARROW|TSFILE|MIXED)
    write_format=$IGINX_FS_HISTORY_FORMAT
    if [[ "$write_format" == MIXED ]]; then write_format=PARQUET; fi
    sed -i"" -e "s/#data.struct=FileLsm/#data.struct=FileLsm#data.config.db.storage.fileFormat=$write_format/g" "$config"
    ;;
esac

sed -i"" -e "s/#client.connectPool.maxTotal=[0-9]*/#client.connectPool.maxTotal=2/g" "$config"

sed -i"" -e "s|pythonCMD=python3|pythonCMD=$8|g" "$config"

if [ "$9" = "etcd" ]; then
  sed -i"" -e 's/^metaStorage=.*$/metaStorage=etcd/g' "$config"
  sed -i"" -e 's/^zookeeperConnectionString=/#zookeeperConnectionString=/g' "$config"
  sed -i"" -e 's/^#etcdEndpoints=/etcdEndpoints=/g' "$config"
fi
