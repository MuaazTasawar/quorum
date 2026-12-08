<#
.SYNOPSIS
    The leader-crash demo: start the 5-node Docker Compose cluster, write a key through
    the leader, kill the leader's container outright, and show that the newly elected
    leader still serves the write.

.DESCRIPTION
    Runs from the repository root (or from scripts/). Needs Docker with Compose v2.
    Works in Windows PowerShell 5.1 and PowerShell 7.

    Steps:
      1. docker compose up -d --build
      2. wait until exactly one node reports role Leader
      3. PUT a key through the leader and read it back
      4. docker kill the leader's container (no graceful shutdown)
      5. wait for a different node to become leader at a higher term
      6. read the key from the new leader and compare

    The killed container stays down (the compose file sets restart: "no"). Bring it
    back with:  docker compose start node<ID>
    Its data lives in a named volume, so it rejoins with its log intact.

.PARAMETER Ports
    Host ports of the nodes' HTTP API, in node-id order (node 1 first).

.PARAMETER TimeoutSeconds
    How long to wait for a leader at each step.

.PARAMETER NoBuild
    Skip `docker compose up --build` and use the cluster that is already running.

.EXAMPLE
    .\scripts\demo.ps1
.EXAMPLE
    .\scripts\demo.ps1 -NoBuild -Key greeting -Value hello
#>
[CmdletBinding()]
param(
    [int[]]  $Ports = @(18001, 18002, 18003, 18004, 18005),
    [int]    $TimeoutSeconds = 60,
    [string] $Key = "demo",
    [string] $Value = "quorum-works",
    [switch] $NoBuild
)

$ErrorActionPreference = "Stop"

$repoRoot = Split-Path -Parent $PSScriptRoot
if (-not (Test-Path (Join-Path $repoRoot "docker-compose.yml"))) {
    $repoRoot = (Get-Location).Path
}

function Write-Step([string] $Text) {
    Write-Host ""
    Write-Host "==> $Text" -ForegroundColor Cyan
}

# Returns the /health document of every node that answers, tagged with its port.
function Get-ClusterHealth {
    $result = @()
    foreach ($port in $Ports) {
        try {
            $h = Invoke-RestMethod -Uri "http://localhost:$port/health" -TimeoutSec 2
            $h | Add-Member -NotePropertyName port -NotePropertyValue $port -Force
            $result += $h
        } catch {
            # node down or not started yet
        }
    }
    return ,$result
}

function Show-Cluster {
    $rows = Get-ClusterHealth
    $rows | Sort-Object node_id |
        Format-Table node_id, role, current_term, commit_index, last_applied, leader_hint, port -AutoSize |
        Out-String | Write-Host
}

# Waits for exactly one leader whose term is at least $MinTerm and whose id is not
# $ExcludeId. Returns its /health document.
function Wait-Leader([int] $ExcludeId = -1, [long] $MinTerm = 0) {
    $deadline = (Get-Date).AddSeconds($TimeoutSeconds)
    while ((Get-Date) -lt $deadline) {
        $leaders = @(Get-ClusterHealth | Where-Object {
            $_.role -eq "Leader" -and $_.node_id -ne $ExcludeId -and $_.current_term -ge $MinTerm
        })
        if ($leaders.Count -eq 1) {
            return $leaders[0]
        }
        Start-Sleep -Milliseconds 250
    }
    throw "no single leader within $TimeoutSeconds s"
}

function Invoke-Put([int] $Port, [string] $K, [string] $V) {
    $body = @{ value = $V } | ConvertTo-Json -Compress
    return Invoke-RestMethod -Method Put -Uri "http://localhost:$Port/kv/$K" `
        -ContentType "application/json" -Body $body -TimeoutSec 10
}

function Invoke-Get([int] $Port, [string] $K) {
    return Invoke-RestMethod -Uri "http://localhost:$Port/kv/$K" -TimeoutSec 10
}

Push-Location $repoRoot
try {
    if (-not $NoBuild) {
        Write-Step "Starting the 5-node cluster (docker compose up -d --build)"
        docker compose up -d --build
        if ($LASTEXITCODE -ne 0) { throw "docker compose up failed" }
    }

    Write-Step "Waiting for a leader"
    $leader = Wait-Leader
    Show-Cluster
    Write-Host ("Leader: node {0} (term {1}, port {2})" -f $leader.node_id, $leader.current_term, $leader.port)

    Write-Step "Writing $Key = $Value through the leader"
    $put = Invoke-Put -Port $leader.port -K $Key -V $Value
    if (-not $put.applied) {
        throw "write was not applied: $($put | ConvertTo-Json -Compress)"
    }
    $read = Invoke-Get -Port $leader.port -K $Key
    Write-Host ("Read back from node {0}: {1}" -f $leader.node_id, $read.value)

    $container = "quorum-node$($leader.node_id)"
    Write-Step "Killing the leader's container ($container) with no graceful shutdown"
    docker kill $container | Out-Null
    if ($LASTEXITCODE -ne 0) { throw "docker kill $container failed" }
    $killedAt = Get-Date

    Write-Step "Waiting for the survivors to elect a new leader"
    $newLeader = Wait-Leader -ExcludeId $leader.node_id -MinTerm ($leader.current_term + 1)
    $elapsed = ((Get-Date) - $killedAt).TotalSeconds
    Show-Cluster
    Write-Host ("New leader: node {0} (term {1}) after {2:N1} s" -f $newLeader.node_id, $newLeader.current_term, $elapsed)

    Write-Step "Reading $Key from the new leader"
    $after = Invoke-Get -Port $newLeader.port -K $Key
    if ($after.found -and $after.value -eq $Value) {
        Write-Host "OK: '$Key' = '$($after.value)' survived the leader crash" -ForegroundColor Green
    } else {
        Write-Host "FAILED: expected '$Value', got $($after | ConvertTo-Json -Compress)" -ForegroundColor Red
        exit 1
    }

    Write-Host ""
    Write-Host "Bring the old leader back with:  docker compose start node$($leader.node_id)"
    Write-Host "Stop everything with:            docker compose down   (add -v to delete the data volumes)"
} finally {
    Pop-Location
}
