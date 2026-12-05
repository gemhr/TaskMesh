param([ValidateSet("Capacity","Recovery")][string]$Phase="Capacity",[switch]$Repeat,[string]$RunPattern,[switch]$Race,[switch]$ConsumerRegression,[ValidateSet("stage5-wp3","stage11-wp2")][string]$Evidence="stage5-wp3")

$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $true
Push-Location (Join-Path $PSScriptRoot '..')
$project = 'tm-stage5-wp3-' + [Guid]::NewGuid().ToString('N').Substring(0,8)
$out = (New-Item -ItemType Directory -Force ".ai/$Evidence/$project").FullName
$ports = @()
$listeners = @()
try {
    for ($i = 0; $i -lt 3; $i++) {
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
    TASKMESH_DISPATCH_EVIDENCE = $out
    TASKMESH_DISPATCH_BROKER = "$project-rabbitmq-1"
    TASKMESH_STAGE5_E2E = '1'
    TASKMESH_STAGE11_WP2_MODEL_A_METRICS = if($Evidence -eq 'stage11-wp2'){'1'}else{''}
    TASKMESH_CONSUMER_EVIDENCE = $out
    TASKMESH_CONSUMER_BROKER = "$project-rabbitmq-1"
    TASKMESH_OUTBOX_INTEGRATION = '1'
    TASKMESH_WP3_REPEAT = "$([int]$Repeat.IsPresent)"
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
    $binary=Join-Path $out 'outbox-wp3.test.exe'
    $mysqlFlags = docker compose -p $project exec -T mysql sh -ec 'MYSQL_PWD="$MYSQL_PASSWORD" mysql -u "$MYSQL_USER" -Nse "SELECT VERSION(),@@transaction_isolation,@@innodb_flush_log_at_trx_commit,@@log_bin,@@sync_binlog"'
    $mysqlFlags | Set-Content -Encoding utf8 (Join-Path $out 'mysql-persistence.tsv')
    if ($mysqlFlags -notmatch 'REPEATABLE-READ	1	1	1$') { throw 'MySQL 持久配置不符合实验口径' }
    $raceFlags = @()
    if ($Race) { $raceFlags = @('-race') }
    go test @raceFlags -c -o $binary ./internal/controller/outbox
    Get-FileHash -LiteralPath $binary |
        ForEach-Object { "$($_.Hash) $($_.Path)" } |
        Set-Content -Encoding utf8 (Join-Path $out 'binary-sha256.txt')
    $match = $(if ($Phase -eq "Capacity") {'^TestWP3Capacity$'} else {'^TestStage5Recovery$'})
    if ($RunPattern) { $match = $RunPattern }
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
    if ($ConsumerRegression) {
        go test -race -count=1 -v ./internal/platform/broker -run '^TestConsumerReal' |
            Tee-Object -FilePath (Join-Path $out 'consumer-regression.log')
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
