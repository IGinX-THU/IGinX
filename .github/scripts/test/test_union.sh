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
 
set -u
python -VV
cd .. || exit 1
plan=./test/src/test/resources/testTask.txt
if [ ! -f "$plan" ] || [ ! -r "$plan" ]; then
  echo "Missing or unreadable integration test plan: $plan" >&2
  exit 1
fi
tests=()
while IFS= read -r line || [ -n "$line" ]; do
  line=${line%$'\r'}
  [[ "$line" =~ [^[:space:]] ]] && tests+=("$line")
done < "$plan"
if [ ${#tests[@]} -eq 0 ]; then
  echo "Empty integration test plan: $plan" >&2
  exit 1
fi
result=./test/src/test/resources/testResult.txt
printf 'Tests: %s\n' "${tests[*]}" > "$result" || exit 1
failed=0
for test in "${tests[@]}"; do
  printf 'Starting %s\n' "$test" | tee -a "$result"
  # Each class has its own deadline; run_bounded also caps it by the Controller's IGINX_CI_DEADLINE.
  python .github/scripts/test/run_bounded.py --timeout "${IGINX_TEST_CLASS_TIMEOUT:-1800}" --label "$test" --retry-downloads 2 -- mvn test -q "-Dtest=$test" -Dsurefire.failIfNoSpecifiedTests=false -P-format
  rc=$?
  if [ $rc -eq 0 ] && { [ "$test" != "LegacyBehaviorIT" ] || [ "${IGINX_TEST_SECURITY:-false}" != "true" ]; }; then
    for report in test/target/surefire-reports/TEST-*."$test".xml; do
      python .github/scripts/test/assert_test_reports.py "$report:1" || rc=1
    done
  fi
  printf '%s exit=%s\n' "$test" "$rc" | tee -a "$result"
  # Retain all failures and run the remaining classes, rather than hiding them
  # behind the first assertion failure. The outer deadline still bounds the suite.
  if [ $rc -ne 0 ]; then
    # Keep every class/exit pair in the log. ShellRunner uses the first marker with this exit code.
    if [ "$failed" -eq 0 ]; then
      failed=$rc
    fi
    echo "IGINX_FAILED_TEST=$test"
  fi
done
exit "$failed"
