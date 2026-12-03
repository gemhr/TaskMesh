param([ValidateSet("Functional","Capacity","Reporter")][string]$Phase="Functional",[string]$Run="")

$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $true
Push-Location (Join-Path $PSScriptRoot '..')
$project = 'tm-stage7-wp3-' + [Guid]::NewGuid().ToString('N').Substring(0,8)
$out = (New-Item -ItemType Directory -Force ".ai/stage7-wp3/$project").FullName
$ports = @()
$listeners = @()
try {
    for ($i = 0; $i -lt 4; $i++) {
        $listener = [Net.Sockets.TcpListener]::new([Net.IPAddress]::Loopback,0)
        $listener.Start()
        $listeners += $listener
        $ports += $listener.LocalEndpoint.Port
    }
} finally { foreach ($listener in $listeners) { $listener.Stop() } }
$moduleCache = (go env GOMODCACHE).Trim()
$vars = @{
    TASKMESH_MYSQL_PORT = "$($ports[0])"
    TASKMESH_MYSQL_ADDR = "127.0.0.1:$($ports[0])"
    TASKMESH_MYSQL_USER = 'taskmesh'
    TASKMESH_MYSQL_DATABASE = 'taskmesh'
    TASKMESH_MYSQL_PASSWORD = [Guid]::NewGuid().ToString('N')
    TASKMESH_MYSQL_ROOT_PASSWORD = [Guid]::NewGuid().ToString('N')
    TASKMESH_AMQP_PORT = "$($ports[1])"
    TASKMESH_AMQP_ADDR = "127.0.0.1:$($ports[1])"
    TASKMESH_RABBITMQ_UI_PORT = "$($ports[2])"
    TASKMESH_AMQP_USER = 'taskmesh'
    TASKMESH_AMQP_PASSWORD = [Guid]::NewGuid().ToString('N')
    TASKMESH_SESSION_EVIDENCE = $out
    TASKMESH_SESSION_BROKER = "$project-rabbitmq-1"
    TASKMESH_GRPC_ADDR = "127.0.0.1:$($ports[3])"
    TASKMESH_CONTROLLER_TARGET = "127.0.0.1:$($ports[3])"
    GOCACHE = 'D:/dev-cache/go/build'
    GOMODCACHE = 'D:/dev-cache/go/mod'
    GOPROXY = "file:///$($moduleCache.Replace('\','/'))/cache/download,https://proxy.golang.org,direct"
    TEMP = (New-Item -ItemType Directory -Force '.ai/tmp').FullName
    TMP = (Resolve-Path '.ai/tmp').Path
}
$saved = @{}
try {
    foreach ($name in $vars.Keys) {
        $saved[$name] = [Environment]::GetEnvironmentVariable($name)
        [Environment]::SetEnvironmentVariable($name,$vars[$name])
    }
    docker compose -p $project config --quiet
    docker compose -p $project up -d --wait mysql rabbitmq
    & ./scripts/migrate.ps1 -Project $project
    & ./scripts/migrate.ps1 -Project $project
    docker compose -p $project exec -T mysql sh -ec 'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql -uroot -e "GRANT PROCESS ON *.* TO \"taskmesh\"@\"%\""'
    docker compose -p $project exec -T rabbitmq rabbitmq-diagnostics -q server_version | Set-Content -Encoding utf8 (Join-Path $out 'rabbitmq-version.txt')
    docker compose -p $project exec -T rabbitmq rabbitmqctl list_policies | Set-Content (Join-Path $out 'policy.txt')
    docker compose -p $project exec -T rabbitmq rabbitmqctl list_operator_policies | Set-Content (Join-Path $out 'operator-policy.txt')
    docker compose -p $project exec -T rabbitmq rabbitmq-diagnostics environment | Select-String 'max_message_size|consumer_timeout' | Set-Content (Join-Path $out 'broker-limits.txt')
    $binary=Join-Path $out 'stage7-wp3.test.exe'
    $mysqlFlags = docker compose -p $project exec -T mysql sh -ec 'MYSQL_PWD="$MYSQL_PASSWORD" mysql -u "$MYSQL_USER" -Nse "SELECT VERSION(),@@transaction_isolation,@@innodb_flush_log_at_trx_commit,@@log_bin,@@sync_binlog"'
    $mysqlFlags | Set-Content -Encoding utf8 (Join-Path $out 'mysql-persistence.tsv')
    if ($mysqlFlags -notmatch 'REPEATABLE-READ	1	1	1$') { throw 'MySQL 持久配置不符合实验口径' }
    go build -o (Join-Path $out 'api.exe') ./cmd/taskmesh-api
    go build -o (Join-Path $out 'controller.exe') ./cmd/taskmesh-controller
    go build -o (Join-Path $out 'executor.exe') ./cmd/taskmesh-executor
    $env:GOOS='linux'
    $env:GOARCH='amd64'
    $env:CGO_ENABLED='0'
    try { go build -o (Join-Path $out 'executor-linux') ./cmd/taskmesh-executor }
    finally { Remove-Item Env:GOOS,Env:GOARCH,Env:CGO_ENABLED -ErrorAction SilentlyContinue }
    $env:TASKMESH_WP3_LINUX='1'
    $raceFlags = @()
    if ($Phase -eq "Functional") { $raceFlags = @('-race') }
    if ($Phase -eq "Reporter") { go test -c -o $binary ./internal/executor }
    elseif ($Phase -eq "Capacity") { go test -c -o $binary ./internal/controller/session }
    else { go test @raceFlags -c -o $binary ./internal/controller/session }
    Get-FileHash -LiteralPath $binary,(Join-Path $out 'controller.exe'),(Join-Path $out 'executor.exe') |
        ForEach-Object { "$($_.Hash) $($_.Path)" } | Set-Content (Join-Path $out 'binary-sha256.txt')
    $match = $(if ($Phase -eq "Capacity") {'^TestAggregationScale$'} else {'^TestCommandExecutionE2E$'})
    if ($Phase -eq "Reporter") { $match = '^TestResultReporterMultiVolume$' }
    if ($Run) { $match = $Run }
    $sampling=Start-Job -ArgumentList "$project-mysql-1","$project-rabbitmq-1",(Join-Path $out 'timeline.jsonl') -ScriptBlock {
        param($mysql,$rabbit,$path)
        docker stats --format '{{json .}}' $mysql $rabbit | ForEach-Object {
            if ($_ -match '\{.*\}') {
                @{utc=[DateTime]::UtcNow.ToString('o');docker=$Matches[0] | ConvertFrom-Json} |
                    ConvertTo-Json -Compress | Add-Content -Encoding utf8 $path
            }
        }
    }
    try {
        & $binary "-test.v" "-test.run=$match" | Tee-Object -FilePath (Join-Path $out "$Phase.log")
    } finally {
        Stop-Job $sampling
        Receive-Job $sampling
        Remove-Job $sampling
    }
    docker stats --no-stream --format '{{json .}}' "$project-mysql-1" "$project-rabbitmq-1" |
        Set-Content -Encoding utf8 (Join-Path $out 'post-run-docker-stats.jsonl')
    "原始证据 $out"
} finally {
    try { docker compose -p $project down -v }
    finally {
        foreach ($name in $saved.Keys) { [Environment]::SetEnvironmentVariable($name,$saved[$name]) }
        Pop-Location
    }
}
