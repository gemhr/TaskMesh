$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $true
Push-Location (Join-Path $PSScriptRoot '..')
$project = 'tm-stage4-wp1-' + [Guid]::NewGuid().ToString('N').Substring(0,8)
$out = (New-Item -ItemType Directory -Force ".ai/stage4-wp1/$project").FullName
$listener = [Net.Sockets.TcpListener]::new([Net.IPAddress]::Loopback,0)
$listener.Start()
$port = $listener.LocalEndpoint.Port
$listener.Stop()
$moduleCache = (go env GOMODCACHE).Trim()
$vars = @{
    TASKMESH_MYSQL_PORT = "$port"
    TASKMESH_MYSQL_ADDR = "127.0.0.1:$port"
    TASKMESH_MYSQL_USER = 'taskmesh'
    TASKMESH_MYSQL_DATABASE = 'taskmesh'
    TASKMESH_MYSQL_PASSWORD = [Guid]::NewGuid().ToString('N')
    TASKMESH_MYSQL_ROOT_PASSWORD = [Guid]::NewGuid().ToString('N')
    TASKMESH_AMQP_PASSWORD = [Guid]::NewGuid().ToString('N')
    TASKMESH_GENERATION_INTEGRATION = '1'
    TASKMESH_OUTBOX_INTEGRATION = '1'
    TASKMESH_OUTBOX_EVIDENCE = $out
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
    docker compose -p $project up -d --wait mysql
    # 先在历史 DDL 上写入正式命令，再执行现行迁移。
    docker compose -p $project exec -T mysql sh -ec 'for f in /taskmesh-migrations/00[1-5]_*.sql; do MYSQL_PWD="$MYSQL_PASSWORD" mysql -u "$MYSQL_USER" "$MYSQL_DATABASE" < "$f"; done'
    go run ./cmd/taskmesh-generation -units 4 -batch 4 -key wp1-upgrade -workers 1 -queue 1 -pool 2 -control-pool 1 |
        Tee-Object -FilePath (Join-Path $out 'upgrade-before.json')
    & ./scripts/migrate.ps1 -Project $project
    & ./scripts/migrate.ps1 -Project $project
    # 空库确认全序列可执行，独立于上述有历史记录的升级路径。
    docker compose -p $project exec -T mysql sh -ec 'export MYSQL_PWD="$MYSQL_ROOT_PASSWORD"; mysql -uroot -e "CREATE DATABASE taskmesh_fresh; GRANT PROCESS ON *.* TO \"taskmesh\"@\"%\"; GRANT SELECT ON performance_schema.* TO \"taskmesh\"@\"%\""; for f in /taskmesh-migrations/*.sql; do mysql -uroot taskmesh_fresh < "$f"; done; mysql -uroot taskmesh_fresh -e "SHOW CREATE TABLE outbox_events"' |
        Set-Content -Encoding utf8 (Join-Path $out 'fresh-schema.tsv')
    go test -count=1 -v ./internal/controller/outbox -run '^TestOutboxPerformance$' |
        Tee-Object -FilePath (Join-Path $out 'performance.log')
    go test -race -count=1 -v ./internal/controller/outbox -skip '^TestOutboxPerformance$' |
        Tee-Object -FilePath (Join-Path $out 'mysql-integration.log')
    # 生成回归会创建新的可投递事实，必须在全局扫描测试结束后运行。
    go test -race -count=1 -v ./internal/controller/generation |
        Tee-Object -FilePath (Join-Path $out 'generation-integration.log')
    "原始证据 $out"
} finally {
    try { docker compose -p $project down -v }
    finally {
        foreach ($name in $saved.Keys) { [Environment]::SetEnvironmentVariable($name,$saved[$name]) }
        Pop-Location
    }
}
