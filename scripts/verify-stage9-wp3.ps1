param([ValidateSet("Matrix","Linux","Capacity","ModelA","ReleaseBoundary","WP1","StopOrder","WP2","Mixed")][string]$Phase="Matrix")

$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $true
Push-Location (Join-Path $PSScriptRoot '..')
$project = 'tm-stage9-wp3-' + [Guid]::NewGuid().ToString('N').Substring(0,8)
$out = (New-Item -ItemType Directory -Force ".ai/stage9-wp3/$project").FullName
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
    TASKMESH_WP2_LINUX = '1'
    TASKMESH_WP3_T10 = '1'
    TASKMESH_LOG_LEVEL = 'DEBUG'
    TASKMESH_GENERATION_INTEGRATION = '1'
    TASKMESH_OUTBOX_INTEGRATION = '1'
    GOCACHE = 'D:/dev-cache/go/build'
    GOMODCACHE = 'D:/dev-cache/go/mod'
    TEMP = (New-Item -ItemType Directory -Force '.ai/tmp').FullName
    TMP = (Resolve-Path '.ai/tmp').Path
}
$saved = @{}
try {
    foreach ($name in $vars.Keys) {
        $saved[$name] = [Environment]::GetEnvironmentVariable($name)
        [Environment]::SetEnvironmentVariable($name,$vars[$name])
    }
    $env:GOOS='linux'
    $env:GOARCH='amd64'
    $env:CGO_ENABLED='0'
    try {
        go build -o (Join-Path $out 'executor-linux') ./cmd/taskmesh-executor
    } finally { Remove-Item Env:GOOS,Env:GOARCH,Env:CGO_ENABLED -ErrorAction SilentlyContinue }
    docker compose -p $project config --quiet
    docker compose -p $project up -d --wait mysql rabbitmq
    & ./scripts/migrate.ps1 -Project $project
    & ./scripts/migrate.ps1 -Project $project
    docker compose -p $project exec -T mysql sh -ec 'MYSQL_PWD="$MYSQL_PASSWORD" mysql -u "$MYSQL_USER" -Nse "SELECT VERSION(),@@transaction_isolation,@@innodb_flush_log_at_trx_commit,@@log_bin,@@sync_binlog"' |
        Set-Content -Encoding utf8 (Join-Path $out 'mysql-persistence.tsv')
    docker compose -p $project exec -T rabbitmq rabbitmq-diagnostics -q server_version | Set-Content -Encoding utf8 (Join-Path $out 'rabbitmq-version.txt')

    go build -o (Join-Path $out 'api.exe') ./cmd/taskmesh-api
    go build -o (Join-Path $out 'controller.exe') ./cmd/taskmesh-controller
    $binary=Join-Path $out 'stage9-wp3.test.exe'
    $match='^TestEnvironmentSequenceMatrix$'
    if ($Phase -eq 'StopOrder') { $match='^TestControlledResourceStopOrder$' }
    if ($Phase -eq 'Linux') { $match='^TestEnvironmentSequenceLinux$' }
    if ($Phase -eq 'Capacity') { $match='^TestEnvironmentSequenceCapacity$' }
    if ($Phase -eq 'ModelA') { $match='^TestExecutorStopRealLinux$' }
    if ($Phase -eq 'ReleaseBoundary') { $match='^Test(ExecutionT10RealMatrix|JobStopRealCommitOrder)$' }
    if ($Phase -eq 'Mixed') { $match='^TestEnvironmentSequenceMixed$' }
    if ($Phase -eq 'WP2') { $match='^TestControlledResourceMatrix$' }
    if ($Phase -eq 'WP1') { $match='^TestSchedulerWP1(Real|StopOrder|UnknownCommit)$' }
    go test -race -c -o $binary ./internal/controller/session
    & $binary '-test.v' "-test.run=$match" '-test.timeout=20m' | Tee-Object -FilePath (Join-Path $out "$Phase.log")
    "原始证据 $out"
} finally {
    try { docker compose -p $project down -v }
    finally {
        foreach ($name in $saved.Keys) { [Environment]::SetEnvironmentVariable($name,$saved[$name]) }
        Pop-Location
    }
}
