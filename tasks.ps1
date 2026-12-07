<#
.SYNOPSIS
    RoboStream task runner for Windows. Usage: .\tasks.ps1 <task>
.DESCRIPTION
    setup    create .venv, install dev tools, install pre-commit hooks
    lint     run all pre-commit checks on every file
    test     run unit and contract tests
    up       start the local stack
    inspect  print row counts and samples from the lake
    logs     follow Spark logs
    down     stop the local stack (data is kept)
    clean    stop the stack and delete local lake data
#>
param([Parameter(Position = 0)][string]$Task = "help")
$ErrorActionPreference = "Stop"
$venvPython = ".\.venv\Scripts\python.exe"

switch ($Task) {
    "setup" {
        if (!(Test-Path .venv)) { python -m venv .venv }
        & $venvPython -m pip install --upgrade pip
        & $venvPython -m pip install -r requirements-dev.txt
        & .\.venv\Scripts\pre-commit.exe install
        Write-Host "Setup complete. Activate with: .\.venv\Scripts\Activate.ps1"
    }
    "lint"    { & .\.venv\Scripts\pre-commit.exe run --all-files }
    "test"    { & $venvPython -m pytest }
    "up"      { docker compose up -d --build }
    "inspect" { docker compose run --rm inspect }
    "logs"    { docker compose logs -f spark }
    "down"    { docker compose down }
    "clean"   {
        docker compose down
        if (Test-Path data) { Remove-Item -Recurse -Force data }
        Write-Host "Local lake data removed."
    }
    default   { Get-Help $PSCommandPath -Detailed }
}
