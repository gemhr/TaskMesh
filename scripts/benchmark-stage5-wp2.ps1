param([switch]$ValidationOnly)

$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $true
Push-Location (Join-Path $PSScriptRoot '..')
$project = 'tm-stage5-wp2-' + [Guid]::NewGuid().ToString('N').Substring(0,8)
$out = (New-Item -ItemType Directory -Force ".ai/stage5-wp2/$project").FullName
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
    TASKMESH_CONSUMER_EVIDENCE = $out
    TASKMESH_CONSUMER_BROKER = "$project-rabbitmq-1"
    TASKMESH_OUTBOX_INTEGRATION = '1'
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
    docker compose -p $project exec -T rabbitmq rabbitmq-diagnostics -q server_version | Set-Content (Join-Path $out 'broker-version.txt')
    docker compose -p $project exec -T rabbitmq rabbitmqctl list_policies | Set-Content (Join-Path $out 'policy.txt')
    docker compose -p $project exec -T rabbitmq rabbitmqctl list_operator_policies | Set-Content (Join-Path $out 'operator-policy.txt')
    docker compose -p $project exec -T rabbitmq rabbitmq-diagnostics environment | Select-String 'max_message_size|consumer_timeout' | Set-Content (Join-Path $out 'broker-limits.txt')
    if (!$ValidationOnly) {
        go test -count=1 -v ./internal/platform/broker -run '^TestConsumerCapacity$' |
            Tee-Object -FilePath (Join-Path $out 'performance.log')
    }
    go test -race -count=1 -v ./internal/platform/broker -run '^TestConsumerReal' |
        Tee-Object -FilePath (Join-Path $out 'integration.log')
    go test -race -count=1 -v ./internal/executor -run '^TestConsumerStage4Link$' |
        Tee-Object -FilePath (Join-Path $out 'stage4-link.log')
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
