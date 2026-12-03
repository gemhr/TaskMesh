param([ValidateSet("Functional","Capacity","Admission","Regression")][string]$Phase="Functional", [string]$Run="")

$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $true
Push-Location (Join-Path $PSScriptRoot '..')
$project = 'tm-stage8-wp1-' + [Guid]::NewGuid().ToString('N').Substring(0,8)
$out = (New-Item -ItemType Directory -Force ".ai/stage8-wp1/$project").FullName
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
    GOCACHE = 'D:/dev-cache/go/build'
    GOMODCACHE = 'D:/dev-cache/go/mod'
    TEMP = (New-Item -ItemType Directory -Force '.ai/tmp').FullName
    TMP = (Resolve-Path '.ai/tmp').Path
    TASKMESH_GENERATION_INTEGRATION = '0'
    TASKMESH_OUTBOX_INTEGRATION = '0'
    TASKMESH_DISPATCH_BROKER = "$project-rabbitmq-1"
    TASKMESH_WP1_ADMISSION_ONLY = $(if ($Phase -eq "Admission") {"1"} else {"0"})
}
$saved = @{}
try {
    foreach ($name in $vars.Keys) {
        $saved[$name] = [Environment]::GetEnvironmentVariable($name)
        [Environment]::SetEnvironmentVariable($name,$vars[$name])
    }
    docker compose -p $project config --quiet
    docker compose -p $project up -d --wait mysql rabbitmq
    # 先应用旧 Schema 并保留一份升级前记录，再执行完整正式迁移两次。
    docker compose -p $project exec -T mysql sh -ec 'export MYSQL_PWD="$MYSQL_PASSWORD"; for f in /taskmesh-migrations/0[01][01-9]_*.sql; do case "$f" in */012_*) continue;; esac; mysql -u "$MYSQL_USER" "$MYSQL_DATABASE" < "$f"; done; mysql -u "$MYSQL_USER" "$MYSQL_DATABASE" -e "INSERT INTO jobs(caller_scope,request_key,request_digest) VALUES (0x737461676538,0x6c6567616379,REPEAT(0x30,64))"'
    & ./scripts/migrate.ps1 -Project $project
    & ./scripts/migrate.ps1 -Project $project
    docker compose -p $project exec -T mysql sh -ec 'export MYSQL_PWD="$MYSQL_ROOT_PASSWORD"; mysql -uroot -Nse "UPDATE performance_schema.setup_consumers SET ENABLED=\"YES\" WHERE NAME IN (\"events_statements_current\",\"events_statements_history_long\"); GRANT SELECT ON performance_schema.* TO \"taskmesh\"@\"%\"; GRANT PROCESS ON *.* TO \"taskmesh\"@\"%\";"'
    docker compose -p $project exec -T mysql sh -ec 'MYSQL_PWD="$MYSQL_PASSWORD" mysql -u "$MYSQL_USER" "$MYSQL_DATABASE" -Nse "SELECT VERSION(),@@transaction_isolation,@@innodb_flush_log_at_trx_commit,@@log_bin,@@sync_binlog; SELECT status,stop_reason,(SELECT COUNT(*) FROM job_stops) FROM jobs WHERE request_key=0x6c6567616379;"' |
        Set-Content -Encoding utf8 (Join-Path $out 'mysql-migration-persistence.tsv')
    docker compose -p $project exec -T rabbitmq rabbitmq-diagnostics -q server_version | Set-Content -Encoding utf8 (Join-Path $out 'rabbitmq-version.txt')

    go build -o (Join-Path $out 'api.exe') ./cmd/taskmesh-api
    go build -o (Join-Path $out 'controller.exe') ./cmd/taskmesh-controller
    $binary = Join-Path $out 'stage8-wp1.test.exe'
    $race = @('-race')
    $match = '^TestJobStopReal'
    if ($Phase -in @('Capacity', 'Admission')) { $race = @(); $match = '^TestJobStopCapacity$' }
    if ($Phase -eq 'Regression') { $match = '^Test(SessionRealTransactions|CommandRealAuthorities|ResultRealSettlement|ResultRealStartRace|AggregationRealProjection)$' }
    if ($Run) { $match = $Run }
    if ($Phase -eq "Regression") {
        $env:TASKMESH_GENERATION_INTEGRATION = "1"
        $env:TASKMESH_OUTBOX_INTEGRATION = "1"
        go test -race -v ./internal/controller/outbox -run '^Test(OutboxLeaseAndLifecycle|OutboxEligibilityAndRollback|OutboxLockCompetition|DispatchRealReturnAndStop)$' | Tee-Object -FilePath (Join-Path $out "Outbox.log")
    }
    go test @race -c -o $binary ./internal/controller/session
    & $binary '-test.v' "-test.run=$match" '-test.timeout=7m' | Tee-Object -FilePath (Join-Path $out "$Phase.log")
    if ($Phase -eq "Regression") {
        go test -race -v ./internal/controller/generation -run '^Test(ProjectedManifestPreservesPlanReferences|PipelineBackpressureAndResume|PipelineFailureDoesNotUndoCompletedBatch|SharedJobLockCompetesWithStop|PermanentInvalidRangeUsesT11)$' | Tee-Object -FilePath (Join-Path $out "Generation.log")
    }
    "原始证据 $out"
} finally {
    try { docker compose -p $project down -v }
    finally {
        foreach ($name in $saved.Keys) { [Environment]::SetEnvironmentVariable($name,$saved[$name]) }
        Pop-Location
    }
}

