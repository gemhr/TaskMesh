param([switch]$SkipBuild)

$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $true
Push-Location (Join-Path $PSScriptRoot '..')
$id = [Guid]::NewGuid().ToString('N').Substring(0, 12)
$project = "taskmesh-wp2-$id"
$log = Join-Path (New-Item -ItemType Directory -Force ".ai/wp2-check/$project").FullName 'smoke.log'
$previous = @{}
$secrets = @()
$compose = @('compose', '--project-name', $project, '--profile', 'smoke')

function Set-SmokeEnv([string]$Name, [string]$Value) {
    $previous[$Name] = [Environment]::GetEnvironmentVariable($Name, 'Process')
    [Environment]::SetEnvironmentVariable($Name, $Value, 'Process')
}

function Write-Evidence([string]$Line) {
    foreach ($secret in $secrets) { $Line = $Line.Replace($secret, '[redacted]') }
    $Line | Add-Content -LiteralPath $log -Encoding utf8
    Write-Host $Line
}

function Invoke-Compose {
    param([string[]]$Command, [int]$ExpectedExit = 0, [string]$ExpectedLog)
    $PSNativeCommandUseErrorActionPreference = $false
    Write-Evidence "docker $($compose -join ' ') $($Command -join ' ')"
    $matched = $false
    docker @compose @Command 2>&1 | ForEach-Object {
        if ($ExpectedLog -and "$_" -match $ExpectedLog) { $matched = $true }
        Write-Evidence "$_"
    }
    if ($LASTEXITCODE -ne $ExpectedExit) { throw "Compose exit $LASTEXITCODE, expected $ExpectedExit for $($Command -join ' ')" }
    if ($ExpectedLog -and !$matched) { throw "Expected log missing for $($Command -join ' ')" }
}

function Assert-HTTP([string]$Path, [int]$Code, [string]$Status) {
    $deadline = [DateTime]::UtcNow.AddSeconds(15)
    do {
        try {
            $response = Invoke-WebRequest "http://127.0.0.1:$env:TASKMESH_API_PORT/$Path" -TimeoutSec 5 -SkipHttpErrorCheck
            $body = $response.Content | ConvertFrom-Json
            if ($response.StatusCode -eq $Code -and $body.status -eq $Status -and
                ($Path -ne 'readyz' -or $body.scope -eq 'http+mysql')) {
                Write-Evidence "HTTP $Path $($response.StatusCode) $($response.Content)"
                return
            }
        } catch {
            if ([DateTime]::UtcNow -ge $deadline) { throw }
        }
        Start-Sleep -Milliseconds 500
    } until ([DateTime]::UtcNow -ge $deadline)
    throw "Expected HTTP $Path $Code $Status"
}

function Assert-ExecutorReady {
    $deadline = [DateTime]::UtcNow.AddSeconds(15)
    do {
        $latest = @(docker @compose logs --no-color --no-log-prefix executor | Where-Object { $_ -match '"msg":"service_' }) | Select-Object -Last 1
        if ($latest -match '"msg":"service_started"' -and $latest -match '"controller":"taskmesh-controller"' -and
            $latest -match '"journal_mode":"wal"' -and $latest -match '"synchronous":2') {
            Write-Evidence "Executor startup RPC and SQLite settings $latest"
            return
        }
        Start-Sleep -Milliseconds 500
    } until ([DateTime]::UtcNow -ge $deadline)
    throw 'Executor startup evidence missing'
}

try {
    foreach ($name in 'TASKMESH_MYSQL_PASSWORD', 'TASKMESH_MYSQL_ROOT_PASSWORD', 'TASKMESH_AMQP_PASSWORD') {
        $secret = [Guid]::NewGuid().ToString('N')
        $secrets += $secret
        Set-SmokeEnv $name $secret
    }
    $listeners = @()
    try {
        foreach ($name in 'TASKMESH_API_PORT', 'TASKMESH_MYSQL_PORT', 'TASKMESH_AMQP_PORT', 'TASKMESH_RABBITMQ_UI_PORT', 'TASKMESH_GRPC_PORT') {
            $listener = [Net.Sockets.TcpListener]::new([Net.IPAddress]::Loopback, 0)
            $listener.Start()
            $listeners += $listener
            Set-SmokeEnv $name "$($listener.LocalEndpoint.Port)"
        }
    } finally {
        foreach ($listener in $listeners) { $listener.Stop() }
    }
    Invoke-Compose @('config', '--quiet')
    if (!$SkipBuild) { Invoke-Compose @('build') }
    Invoke-Compose @('up', '-d', '--wait', '--wait-timeout', '150', 'mysql', 'rabbitmq')
    Invoke-Compose @('exec','-T','rabbitmq','rabbitmq-diagnostics','-q','server_version')
    & ./scripts/migrate.ps1 -Project $project | ForEach-Object { Write-Evidence "$_" }
    Invoke-Compose @('up', '-d', '--no-build', '--wait', '--wait-timeout', '40', 'api', 'controller', 'executor')
    Assert-HTTP healthz 200 alive
    Assert-HTTP readyz 200 ready
    Assert-ExecutorReady
    Invoke-Compose @('run', '--rm', '--no-deps', 'smoke', 'mysql-before', $id)
    $mysqlID = docker @compose ps -q mysql
    Invoke-Compose @('stop', 'mysql')
    Assert-HTTP healthz 200 alive
    Assert-HTTP readyz 503 not_ready
    Invoke-Compose -Command @('run', '--rm', '--no-deps', 'api') -ExpectedExit 1 -ExpectedLog 'service_failed.*ping MySQL'
    Invoke-Compose @('start', '--wait', '--wait-timeout', '120', 'mysql')
    if ((docker @compose ps -q mysql) -ne $mysqlID) { throw 'MySQL container was replaced' }
    Write-Evidence 'MySQL stopped and started with the same container and volume'
    Invoke-Compose @('run', '--rm', '--no-deps', 'smoke', 'mysql-after', $id)
    Assert-HTTP readyz 200 ready

    Invoke-Compose @('stop', 'executor', 'controller')
    Invoke-Compose @('run', '--rm', '--no-deps', 'smoke', 'rpc-unavailable', $id)
    Invoke-Compose -Command @('run', '--rm', '--no-deps', 'executor') -ExpectedExit 1 -ExpectedLog 'service_failed.*identify Controller.*DeadlineExceeded'
    Invoke-Compose @('run', '--rm', '--no-deps', 'smoke', 'rabbit-before', $id)
    Invoke-Compose @('exec','-T','rabbitmq','rabbitmq-queues','quorum_status',"taskmesh.executor.smoke-$id.commands.v1")
    $rabbitID = docker @compose ps -q rabbitmq
    Invoke-Compose @('restart', 'rabbitmq')
    Invoke-Compose @('up', '-d', '--wait', '--wait-timeout', '120', 'rabbitmq')
    if ((docker @compose ps -q rabbitmq) -ne $rabbitID) { throw 'RabbitMQ container was replaced' }
    Invoke-Compose @('run', '--rm', '--no-deps', 'smoke', 'rabbit-after', $id)

    Invoke-Compose @('run', '--rm', '--no-deps', 'smoke', 'journal-before', $id)
    Invoke-Compose @('start', 'controller', 'executor')
    Assert-ExecutorReady
    $executorID = docker @compose ps -q executor
    Invoke-Compose @('restart', 'executor')
    if ((docker @compose ps -q executor) -ne $executorID) { throw 'Executor container was replaced' }
    Assert-ExecutorReady
    Invoke-Compose @('stop', 'executor', 'controller', 'api')
    Invoke-Compose @('run', '--rm', '--no-deps', 'smoke', 'journal-after', $id)

    $ids = @(docker @compose ps -a -q api controller executor)
    $exitCodes = @(docker inspect --format '{{.State.ExitCode}}' @ids)
    if (($exitCodes -join ',') -ne '0,0,0') { throw "Expected three successful exits, got $exitCodes" }
    Write-Evidence "TaskMesh exit codes $exitCodes"
    Invoke-Compose @('logs', '--no-color', 'api', 'controller', 'executor')
    Write-Evidence 'WP2 smoke passed'
} catch {
    Write-Evidence "WP2 smoke failed: $_"
    try { Invoke-Compose @('logs', '--no-color', '--tail', '80', 'mysql', 'rabbitmq', 'api', 'controller', 'executor') } catch {
        Write-Evidence "Could not collect logs: $_"
    }
    throw
} finally {
    try {
        Invoke-Compose @('down', '--volumes', '--timeout', '20')
    } finally {
        foreach ($name in $previous.Keys) {
            [Environment]::SetEnvironmentVariable($name, $previous[$name], 'Process')
        }
        Pop-Location
        Write-Host "Evidence $log"
    }
}
