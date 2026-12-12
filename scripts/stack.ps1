<#
.SYNOPSIS
    Start, stop or check the whole local stack: the root Docker Compose project (warehouse
    Postgres, Superset and its metadata Postgres) and the Astro Airflow project.

.DESCRIPTION
    Order matters. Airflow's DAGs connect to the warehouse, so on start the warehouse comes up
    first and Airflow after it; on stop Airflow goes down first.

    Data is always kept. This script never removes volumes (no "docker compose down -v") and
    never runs "astro dev kill", which deletes Airflow's metadata and run history. "stop" stops
    the containers; the next "start" brings back the same containers with the same data.

.PARAMETER Action
    start    Start compose, wait for the warehouse to accept connections, then start Airflow.
    stop     Stop Airflow, then stop compose.
    restart  stop, then start.
    status   Show the containers of both projects.

.EXAMPLE
    .\scripts\stack.ps1 start
    .\scripts\stack.ps1 status
    .\scripts\stack.ps1 stop
#>

param(
    [Parameter(Mandatory = $true, Position = 0)]
    [ValidateSet("start", "stop", "restart", "status")]
    [string]$Action
)

$ErrorActionPreference = "Stop"

# The project root is the folder above scripts/, so the script works from any directory
$ProjectRoot = Split-Path -Parent $PSScriptRoot
$AirflowDir = Join-Path $ProjectRoot "airflow"
$WarehouseContainer = "warehouse_db"
$WarehouseWaitSeconds = 60
$AirflowWait = "5m"           # how long astro waits for the Airflow API server to be healthy
# --no-proxy keeps Airflow on its fixed ports (UI on 8080, its Postgres on 5434 from
# airflow/.astro/config.yaml). Without it, newer Astro CLIs pick random ports and expect a
# proxy that does not run on Windows.


function Invoke-Step {
    <# Run a native command and stop the script if it fails (PowerShell does not do this by itself). #>
    param([string]$Description, [scriptblock]$Command)
    Write-Host "==> $Description" -ForegroundColor Cyan
    & $Command
    if ($LASTEXITCODE -ne 0) {
        throw "Failed: $Description (exit code $LASTEXITCODE)"
    }
}


function Test-Docker {
    <# Stop early with a clear message if Docker Desktop is not running. #>
    docker info *> $null
    if ($LASTEXITCODE -ne 0) {
        throw "Docker is not running. Start Docker Desktop and try again."
    }
}


function Wait-Warehouse {
    <# Wait until the warehouse Postgres accepts connections (it has no compose health check). #>
    Write-Host "==> Waiting for the warehouse database to accept connections" -ForegroundColor Cyan
    for ($second = 0; $second -lt $WarehouseWaitSeconds; $second += 2) {
        docker exec $WarehouseContainer pg_isready -q *> $null
        if ($LASTEXITCODE -eq 0) {
            Write-Host "    warehouse is ready"
            return
        }
        Start-Sleep -Seconds 2
    }
    throw "The warehouse did not become ready within $WarehouseWaitSeconds seconds. Check: docker logs $WarehouseContainer"
}


function Start-Stack {
    Test-Docker
    Push-Location $ProjectRoot
    try {
        # -d returns once the containers are started; Superset waits for its own init container
        Invoke-Step "Starting warehouse and Superset (docker compose)" { docker compose up -d }
    }
    finally {
        Pop-Location
    }
    Wait-Warehouse

    Push-Location $AirflowDir
    try {
        Invoke-Step "Starting Airflow (astro dev start)" { astro dev start --no-browser --no-proxy --wait $AirflowWait }
    }
    finally {
        Pop-Location
    }

    Write-Host ""
    Write-Host "Stack is up:" -ForegroundColor Green
    Write-Host "  Airflow   http://localhost:8080"
    Write-Host "  Superset  http://localhost:8088"
    Write-Host "  Warehouse localhost:5433"
}


function Stop-Stack {
    Test-Docker
    # Airflow first: its tasks may be using the warehouse
    Push-Location $AirflowDir
    try {
        Invoke-Step "Stopping Airflow (astro dev stop)" { astro dev stop }
    }
    finally {
        Pop-Location
    }

    Push-Location $ProjectRoot
    try {
        # "stop" keeps containers, networks and volumes; nothing is deleted
        Invoke-Step "Stopping warehouse and Superset (docker compose stop)" { docker compose stop }
    }
    finally {
        Pop-Location
    }
    Write-Host ""
    Write-Host "Stack is stopped. All data is kept." -ForegroundColor Green
}


function Show-Status {
    Test-Docker
    Push-Location $ProjectRoot
    try {
        Invoke-Step "Warehouse and Superset (docker compose ps)" { docker compose ps --all }
    }
    finally {
        Pop-Location
    }
    Push-Location $AirflowDir
    try {
        Invoke-Step "Airflow (astro dev ps)" { astro dev ps }
    }
    finally {
        Pop-Location
    }
}


switch ($Action) {
    "start"   { Start-Stack }
    "stop"    { Stop-Stack }
    "restart" { Stop-Stack; Start-Stack }
    "status"  { Show-Status }
}
