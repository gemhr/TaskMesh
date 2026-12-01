param([switch]$Pilot, [switch]$Verification)

if ($Pilot -and $Verification) { throw 'Select either -Pilot or -Verification' }

$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $true
Push-Location (Join-Path $PSScriptRoot '..')
$id = [Guid]::NewGuid().ToString('N').Substring(0, 12)
$project = "taskmesh-wp3-$id"
$parent = New-Item -ItemType Directory -Force '.ai/wp3'
$log = Join-Path $parent.FullName "$project.log"
$previous = @{}
$secrets = @()

function Set-BenchmarkEnv([string]$Name, [string]$Value) {
    $previous[$Name] = [Environment]::GetEnvironmentVariable($Name, 'Process')
    [Environment]::SetEnvironmentVariable($Name, $Value, 'Process')
}

function Write-BenchmarkLog([string]$Line) {
    foreach ($secret in $secrets) { $Line = $Line.Replace($secret, '[redacted]') }
    $Line | Add-Content -LiteralPath $log -Encoding utf8
    Write-Host $Line
}

try {
    $venv = (Resolve-Path .ai/wp3-venv/Scripts/python.exe).Path
    foreach ($name in 'TASKMESH_MYSQL_PASSWORD','TASKMESH_MYSQL_ROOT_PASSWORD','TASKMESH_AMQP_PASSWORD') {
        $secret = [Guid]::NewGuid().ToString('N')
        $secrets += $secret
        Set-BenchmarkEnv $name $secret
    }
    $listeners = @()
    try {
        foreach ($name in 'TASKMESH_MYSQL_PORT','TASKMESH_AMQP_PORT','TASKMESH_RABBITMQ_UI_PORT') {
            $listener = [Net.Sockets.TcpListener]::new([Net.IPAddress]::Loopback, 0)
            $listener.Start()
            $listeners += $listener
            Set-BenchmarkEnv $name "$($listener.LocalEndpoint.Port)"
        }
    } finally {
        foreach ($listener in $listeners) { $listener.Stop() }
    }
    Set-BenchmarkEnv TASKMESH_MYSQL_ADDR "127.0.0.1:$env:TASKMESH_MYSQL_PORT"
    Set-BenchmarkEnv TASKMESH_AMQP_ADDR "127.0.0.1:$env:TASKMESH_AMQP_PORT"
    Set-BenchmarkEnv TASKMESH_MYSQL_USER taskmesh
    Set-BenchmarkEnv TASKMESH_MYSQL_DATABASE taskmesh
    Set-BenchmarkEnv TASKMESH_AMQP_USER taskmesh
    Set-BenchmarkEnv TASKMESH_MYSQL_TIMEOUT 3s
    Set-BenchmarkEnv TASKMESH_MYSQL_MAX_OPEN 1
    Set-BenchmarkEnv TASKMESH_MYSQL_MAX_IDLE 1
    go build -o .ai/wp3/taskmesh-benchmark.exe ./cmd/taskmesh-benchmark
    docker compose -p $project config --quiet
    docker compose -p $project up -d --pull never --wait --wait-timeout 150 mysql rabbitmq 2>&1 |
        ForEach-Object { Write-BenchmarkLog "$_" }
    ./scripts/migrate.ps1 -Project $project | ForEach-Object { Write-BenchmarkLog "$_" }
    $ids = @('mysql','rabbitmq' | ForEach-Object { docker compose -p $project ps -q $_ })
    if ($ids.Count -ne 2) { throw 'Expected two running containers' }
    $arguments = @('benchmarks/serial/run.py', (Join-Path $parent.FullName $project), '.ai/wp3/taskmesh-benchmark.exe') + $ids
    if ($Pilot) { $arguments += '--pilot' }
    if ($Verification) { $arguments += '--verification' }
    & $venv @arguments 2>&1 | ForEach-Object { Write-BenchmarkLog "$_" }
} finally {
    try {
        docker compose -p $project down --volumes --timeout 20 2>&1 |
            ForEach-Object { Write-BenchmarkLog "$_" }
    } finally {
        foreach ($name in $previous.Keys) {
            [Environment]::SetEnvironmentVariable($name, $previous[$name], 'Process')
        }
        Pop-Location
        Write-Host "Evidence $log"
    }
}
