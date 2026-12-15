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

param([Parameter(Mandatory=$true)][int]$Port, [switch]$Initialize)
$ErrorActionPreference = 'Stop'
$instance = (Resolve-Path "./neo4j_instances/$Port").Path
$env:JAVA_HOME = (Resolve-Path './jdk17').Path
$env:PATH = "$env:JAVA_HOME\bin;$env:PATH"
if ($Initialize) {
    & "$instance/bin/neo4j-admin.bat" dbms set-initial-password neo4jtest
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
}
$prefix = Join-Path (Get-Location) "neo4j$Port"
# Redirect inside the detached child. Start-Process's RedirectStandard* options
# disable ShellExecute and let descendants inherit the CI step's pipe handles.
$arguments = '/d /s /c ""{0}\bin\neo4j.bat" console > "{1}.log" 2> "{1}-error.log""' -f $instance, $prefix
$process = Start-Process -FilePath $env:ComSpec -ArgumentList $arguments -WindowStyle Hidden -PassThru
$process.Id | Set-Content -LiteralPath "$prefix.pid"
