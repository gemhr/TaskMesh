param([ValidateSet("Matrix","Functional","Capacity","Sweep","Reporter","Fleet","Legacy","Linux","DataRegression","Projection")][string]$Phase="Matrix")

$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $true
Push-Location (Join-Path $PSScriptRoot '..')
$project = 'tm-stage8-wp3-' + [Guid]::NewGuid().ToString('N').Substring(0,8)
$out = (New-Item -ItemType Directory -Force ".ai/stage8-wp3/$project").FullName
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
        if ($Phase -eq 'Linux') { go test -c -o (Join-Path $out 'executor-linux.test') ./internal/executor }
    } finally { Remove-Item Env:GOOS,Env:GOARCH,Env:CGO_ENABLED -ErrorAction SilentlyContinue }
    if ($Phase -eq 'Linux') {
        docker run --init --rm --network none --name "$project-linux" --mount "type=bind,src=$out,dst=/evidence" python:3.12.6-slim /bin/sh -ec 'cp /evidence/executor-linux.test /tmp/executor-test; chmod +x /tmp/executor-test; /tmp/executor-test -test.v -test.run "Test(StopGateUsesLiveLinuxStartBoundary|LinuxRunnerLifecycle|ExecutionGateRejectsInvalidatedAuthorization|LinuxCrashWindows|LinuxStopEvidenceSlots|LinuxStopEvidenceCrashWindows)"' | Tee-Object -FilePath (Join-Path $out 'Linux.log')
        "原始证据 $out"
        return
    }
    docker compose -p $project config --quiet
    docker compose -p $project up -d --wait mysql rabbitmq
    & ./scripts/migrate.ps1 -Project $project
    & ./scripts/migrate.ps1 -Project $project
    docker compose -p $project exec -T mysql sh -ec 'MYSQL_PWD="$MYSQL_PASSWORD" mysql -u "$MYSQL_USER" -Nse "SELECT VERSION(),@@transaction_isolation,@@innodb_flush_log_at_trx_commit,@@log_bin,@@sync_binlog"' |
        Set-Content -Encoding utf8 (Join-Path $out 'mysql-persistence.tsv')
    docker compose -p $project exec -T rabbitmq rabbitmq-diagnostics -q server_version | Set-Content -Encoding utf8 (Join-Path $out 'rabbitmq-version.txt')

    if ($Phase -eq 'DataRegression') {
        go test -count=1 -v -run '^TestOutbox(LeaseAndLifecycle|EligibilityAndRollback|LockCompetition)$' ./internal/controller/outbox | Tee-Object -FilePath (Join-Path $out 'outbox-regression.log')
        go test -count=1 -v -run '^Test(Generation|ConcurrentClaim|Pipeline|SharedJobLock|PermanentInvalidRange)' ./internal/controller/generation | Tee-Object -FilePath (Join-Path $out 'generation-regression.log')
        "原始证据 $out"
        return
    }
    go build -o (Join-Path $out 'api.exe') ./cmd/taskmesh-api
    go build -o (Join-Path $out 'controller.exe') ./cmd/taskmesh-controller
    $binary=Join-Path $out 'stage8-wp3.test.exe'
    $race=@('-race')
    $match='^TestExecutionT10RealMatrix$'
    if ($Phase -eq 'Functional') { $match='^TestExecutorStopRealLinux$' }
    if ($Phase -eq 'Sweep') { $race=@(); $match='^TestLifecycle105000Sweep$' }
    if ($Phase -eq 'Fleet') { $race=@(); $match='^TestControlFleetWP3$' }
    if ($Phase -eq 'Reporter') { $race=@(); $match='^TestSafetyReporterVolumesWP3$' }
    if ($Phase -eq 'Capacity') { $race=@(); $match='^TestExecutionT10Capacity$' }
    if ($Phase -eq 'Projection') { $match='^TestAggregationRealProjection$' }
    if ($Phase -eq 'Legacy') { $match='^Test(JobStopReal|CommandRealAuthorities|ResultRealSettlement|ResultRealStartRace)' }
    if ($Phase -eq 'Reporter') { go test @race -c -o $binary ./internal/executor }
    else { go test @race -c -o $binary ./internal/controller/session }
    & $binary '-test.v' "-test.run=$match" '-test.timeout=8m' | Tee-Object -FilePath (Join-Path $out "$Phase.log")
    "原始证据 $out"
} finally {
    try { if($Phase -ne 'Linux') {docker compose -p $project down -v} }
    finally {
        foreach ($name in $saved.Keys) { [Environment]::SetEnvironmentVariable($name,$saved[$name]) }
        Pop-Location
    }
}

