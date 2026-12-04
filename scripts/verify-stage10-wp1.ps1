param([ValidateSet("Active","Matrix","Linux","ModelA","ReleaseBoundary","Control","StopCommit","WP1","StopOrder","WP2","Mixed")][string]$Phase="Active",[switch]$Small,[switch]$Profile,[switch]$Stage9,[switch]$NoControl)

$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $true
if ($Phase -ne 'Active' -and ($Stage9 -or $Small -or $Profile -or $NoControl)) {
    throw 'Stage9、Small、Profile 和 NoControl 仅用于 Active 对照。'
}
Push-Location (Join-Path $PSScriptRoot '..')
# 保留既有真实集成测试的隔离项目名前缀，产物写入 Stage10 独立目录。
$project = 'tm-stage9-wp3-' + [Guid]::NewGuid().ToString('N').Substring(0,8)
$out = (New-Item -ItemType Directory -Force ".ai/stage10-wp1/$project").FullName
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
    TASKMESH_STAGE10_PROBE = if ($Phase -eq 'Active') {'1'} else {'0'}
    TASKMESH_STAGE10_PROFILE = if ($Profile) {'1'} else {'0'}
    TASKMESH_STAGE10_NO_CONTROL = if ($NoControl) {'1'} else {'0'}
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
    docker compose -p $project exec -T mysql sh -ec 'MYSQL_PWD="$MYSQL_PASSWORD" mysql -u "$MYSQL_USER" -Nse "SELECT VERSION(),@@transaction_isolation,@@innodb_flush_log_at_trx_commit,@@log_bin,@@sync_binlog"' |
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
    if ($Phase -eq 'Mixed') { $match='^TestEnvironmentSequenceMixed$' }
    if ($Phase -eq 'WP2') { $match='^TestControlledResourceMatrix$' }
    if ($Phase -eq 'WP1') { $match='^TestSchedulerWP1(Real|StopOrder|UnknownCommit)$' }
    $baseRevision='5438ae7e092ec5b4a35384cfadbd0326ad69167f'
    $binary=Join-Path $out 'stage10.test.exe'
    if ($Phase -eq 'Active') { $match='^TestActiveResourceRenewalWP4$' }
    $argsProfile=@()
    if($Profile){$argsProfile=@("-test.cpuprofile=$out/cpu.pprof","-test.memprofile=$out/heap.pprof","-test.blockprofile=$out/block.pprof","-test.blockprofilerate=1000000")}
    if($Stage9){
        $source=Join-Path $out 'baseline-source'
        New-Item -ItemType Directory -Path $source | Out-Null
        $archive=Join-Path $out 'baseline.tar'
        git archive --format=tar -o $archive $baseRevision
        tar -xf $archive -C $source
        Push-Location $source
        try {
            foreach ($file in @('stage10_probe_test.go','active_resources_wp4_test.go','control_fleet_wp3_test.go')) {
                Copy-Item -LiteralPath (Join-Path $PSScriptRoot "../internal/controller/session/$file") "internal/controller/session/$file"
            }
            go test -c -o $binary ./internal/controller/session
        } finally { Pop-Location }
    } else {go test -c -o $binary ./internal/controller/session}
    "phase=$Phase baseline=$Stage9 small=$Small profile=$Profile no_control=$NoControl sealed=$baseRevision" | Set-Content (Join-Path $out 'experiment.txt')
    $measuredSource=if($Stage9){$source}else{(Get-Location).Path}
    foreach ($name in @('control_idle.go','control_intent.go','active_resources_wp4_test.go','control_fleet_wp3_test.go','stage10_probe_test.go')) {
        $hash=(Get-FileHash -LiteralPath (Join-Path $measuredSource "internal/controller/session/$name") -Algorithm SHA256).Hash
        "$hash $name" | Add-Content (Join-Path $out 'experiment.txt')
    }
    & $binary '-test.v' "-test.run=$match" '-test.timeout=20m' @argsProfile | Tee-Object -FilePath (Join-Path $out "$Phase.log")
    "原始证据 $out"
} finally {
    try { docker compose -p $project down -v }
    finally {
        foreach ($name in $saved.Keys) { [Environment]::SetEnvironmentVariable($name,$saved[$name]) }
        Pop-Location
    }
}
