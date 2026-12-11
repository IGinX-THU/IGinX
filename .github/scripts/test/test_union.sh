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
 
python -VV
pwd

cd .. || exit 1

task_file=${IGINX_CI_TASK_FILE:-./test/src/test/resources/testTask.txt}
cat "$task_file" || exit 1

i=0

while IFS= read -r line || [ -n "$line" ]
do
  line=${line%$'\r'}
  [ -z "$line" ] && continue
  LISTS[$i]="$line"
  let i+=1
done < "$task_file"

if [ "$i" -eq 0 ]; then
  echo "No integration tests were selected" >&2
  exit 1
fi

echo "test IT name list : "${LISTS[*]}

echo "test IT name list : "${LISTS[*]} > ./test/src/test/resources/testResult.txt

maven_projects=()
if [ -n "${IGINX_CI_MAVEN_PROJECTS:-}" ]; then
  maven_projects=(-pl "$IGINX_CI_MAVEN_PROJECTS" -am)
fi

for line in "${LISTS[@]}"
do
   echo "test IT name : "$line
   echo "test IT name : "$line >> ./test/src/test/resources/testResult.txt
   python .github/scripts/test/run_bounded.py --timeout "${IGINX_CI_IT_TIMEOUT:-3600}" --label "$line" --retry-downloads 2 -- mvn test -q "${maven_projects[@]}" "-Dtest=$line" -DfailIfNoTests=false -P-format
   rc=$?

   if [ $rc -ne 0 ];then
     echo " test  -- Faile  : "$rc
     echo " test  -- Faile  : "$rc >> ./test/src/test/resources/testResult.txt
     exit "$rc"
   else
     echo " test  -- Success !"
     echo " test  -- Success !" >> ./test/src/test/resources/testResult.txt
   fi
done

cd test
