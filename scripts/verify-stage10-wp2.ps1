param([ValidateSet("Active","Matrix","Linux","ModelA","ReleaseBoundary","Control","StopCommit","StopOrder","WP2","LeaseFault","Admission")][string]$Phase="Active",[ValidateSet("GateOnly","Pool","Final","Priority")][string]$Mode="Final",[switch]$Small)

$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $true
Push-Location (Join-Path $PSScriptRoot '..')
# 保留既有真实集成测试的隔离项目名前缀，产物写入 Stage10 独立目录。
$project = 'tm-stage9-wp3-' + [Guid]::NewGuid().ToString('N').Substring(0,8)
$out = (New-Item -ItemType Directory -Force ".ai/stage10-wp2/$project").FullName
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
    TASKMESH_WP4_LIMITED_RESOURCES = if ($Small) {'1'} else {'0'}
    TASKMESH_STAGE10_WP2_MODE = $Mode
    TASKMESH_STAGE10_PROBE = if ($Phase -eq 'Active') {'1'} else {'0'}
    TASKMESH_MYSQL_MAX_OPEN = '8'
    TASKMESH_MYSQL_MAX_IDLE = '4'
    TASKMESH_MYSQL_TIMEOUT = '3s'
    TASKMESH_MYSQL_LIFETIME = '5m'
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
    docker compose -p $project exec -T mysql sh -ec 'MYSQL_PWD="$MYSQL_PASSWORD" mysql -u "$MYSQL_USER" -Nse "SELECT VERSION(),@@transaction_isolation,@@innodb_flush_log_at_trx_commit,@@log_bin,@@sync_binlog,@@max_connections"' |
        Set-Content -Encoding utf8 (Join-Path $out 'mysql-persistence.tsv')
    docker compose -p $project exec -T rabbitmq rabbitmq-diagnostics -q server_version | Set-Content -Encoding utf8 (Join-Path $out 'rabbitmq-version.txt')

    go build -o (Join-Path $out 'api.exe') ./cmd/taskmesh-api
    go build -o (Join-Path $out 'controller.exe') ./cmd/taskmesh-controller
    $match='^TestEnvironmentSequenceMatrix$'
    if ($Phase -eq 'StopOrder') { $match='^TestControlledResourceStopOrder$' }
    if ($Phase -eq 'Linux') { $match='^TestEnvironmentSequenceLinux$' }
    if ($Phase -eq 'ModelA') { $match='^TestExecutorStopRealLinux$' }
    if ($Phase -eq 'ReleaseBoundary') { $match='^TestExecutionT10RealMatrix$' }
    if ($Phase -eq 'Control') { $match='^Test(JobStopRealIdleControlTransition|Stage10BoundedControl)$' }
    if ($Phase -eq 'StopCommit') { $match='^TestJobStopRealCommitOrder$' }
    if ($Phase -eq 'WP2') { $match='^TestControlledResourceMatrix$' }
    if ($Phase -eq 'LeaseFault') { $match='^TestStage10ResourceLeaseLinux$' }
    if ($Phase -eq 'Admission') { $match='^TestStage10AdmissionIsolation$' }
    if ($Phase -eq 'Active') { $match='^TestActiveResourceRenewalWP4$' }
    $binary=Join-Path $out 'stage10-wp2.test.exe'
    go test -c -o $binary ./internal/controller/session
    "phase=$Phase mode=$Mode small=$Small" | Set-Content (Join-Path $out 'experiment.txt')
    $testLog=Join-Path $out "$Phase.log"
    & $binary '-test.v' "-test.run=$match" '-test.timeout=20m' | Tee-Object -FilePath $testLog
    if (!(Select-String -Quiet -LiteralPath $testLog -Pattern '^--- PASS:')) {
        throw "没有通过实测的匹配用例 $match"
    }
    "原始证据 $out"
} finally {
    try { docker compose -p $project down -v }
    finally {
        foreach ($name in $saved.Keys) { [Environment]::SetEnvironmentVariable($name,$saved[$name]) }
        Pop-Location
    }
}
