param(
    [ValidateSet('Capacity','ModelA','FaultModelA','Stack','Runner','LeaseFault','Operations','BrokerFault','DualBudget','StopAuth','History','Control','Archive','Sequence','LateResult','LateSafety','Shared','Handoff','SharedCapacity','SharedAging','MCP')][string]$Phase='Stack',
    [ValidateSet('Off','On')][string]$Monitoring='On',
    [ValidateSet(1000,3000)][int]$Resources=1000,
    [switch]$Deployment,
    [switch]$Interpolate,
    [switch]$Prepared,
    [switch]$ArchiveEnabled,
    [switch]$SharedSmoke,
    [string]$HistoryBaselineBinary,
    [ValidateRange(0,240)][int]$SoakMinutes=0,
    [ValidateSet(0,4,8)][int]$MainIdle=0,
    [ValidateSet('stage11-wp1','stage11-wp2','stage11-wp3','stage11-wp4','stage12-wp1')][string]$Evidence='stage11-wp1'
)
$ErrorActionPreference='Stop'
$PSNativeCommandUseErrorActionPreference=$true
if($Interpolate -and $Prepared){throw '客户端协议参数互斥'}
Push-Location (Join-Path $PSScriptRoot '..')
$project='tm-stage9-wp3-'+[Guid]::NewGuid().ToString('N').Substring(0,8)
$out=(New-Item -ItemType Directory -Force ".ai/$Evidence/$project").FullName
$ports=@()
$listeners=@()
try {
    foreach ($i in 1..12) {
        $listener=[Net.Sockets.TcpListener]::new([Net.IPAddress]::Loopback,0)
        $listener.Start()
        $listeners += $listener
        $ports += $listener.LocalEndpoint.Port
    }
} finally { foreach($listener in $listeners){$listener.Stop()} }
$prom="http://127.0.0.1:$($ports[4])"
$graf="http://127.0.0.1:$($ports[5])"
$withMonitoring=$Monitoring -eq 'On'
if($Phase -eq 'FaultModelA' -and -not $withMonitoring){throw '故障注入需要先启动监控栈'}
$vars=@{
    TASKMESH_MYSQL_PORT="$($ports[0])"; TASKMESH_MYSQL_ADDR="127.0.0.1:$($ports[0])"
    TASKMESH_MYSQL_USER='taskmesh'; TASKMESH_MYSQL_DATABASE='taskmesh'
    TASKMESH_MYSQL_PASSWORD=[Guid]::NewGuid().ToString('N'); TASKMESH_MYSQL_ROOT_PASSWORD=[Guid]::NewGuid().ToString('N')
    TASKMESH_AMQP_PORT="$($ports[1])"; TASKMESH_AMQP_ADDR="127.0.0.1:$($ports[1])"
    TASKMESH_RABBITMQ_UI_PORT="$($ports[2])"; TASKMESH_AMQP_USER='taskmesh'; TASKMESH_AMQP_PASSWORD=[Guid]::NewGuid().ToString('N')
    TASKMESH_GRPC_PORT="$($ports[3])"; TASKMESH_GRPC_ADDR="127.0.0.1:$($ports[3])"
    TASKMESH_CONTROLLER_TARGET="127.0.0.1:$($ports[3])"
    TASKMESH_PROMETHEUS_PORT="$($ports[4])"; TASKMESH_GRAFANA_PORT="$($ports[5])"; TASKMESH_API_PORT="$($ports[8])"
    TASKMESH_GRAFANA_ADMIN_PASSWORD=[Guid]::NewGuid().ToString('N'); TASKMESH_MYSQL_EXPORTER_PASSWORD=[Guid]::NewGuid().ToString('N')
    TASKMESH_SESSION_EVIDENCE=$out; TASKMESH_SESSION_BROKER="$project-rabbitmq-1"
    TASKMESH_WP3_T10='1'; TASKMESH_WP2_LINUX='1'; TASKMESH_WP3_LINUX='1'; TASKMESH_STAGE11_WP1='1'
    TASKMESH_CASE_HISTORY_ARCHIVE=if($ArchiveEnabled){'1'}else{'0'}
    TASKMESH_STAGE11_HISTORY_PROBE=if($Phase -eq 'History'){'1'}else{'0'}
    TASKMESH_STAGE11_ARCHIVE_VERIFY=if($Phase -in @('Archive','Sequence')){'1'}else{'0'}
    TASKMESH_WP3_SMALL_CAPACITY=if($Phase -eq 'Archive' -or ($Phase -eq 'Capacity' -and $Evidence -eq 'stage11-wp3')){'1'}else{'0'}
    TASKMESH_STAGE11_ARCHIVE_COMPETE=if($Phase -eq 'Capacity' -and $Evidence -eq 'stage11-wp3'){if($ArchiveEnabled){'on'}else{'off'}}else{''}
    TASKMESH_STAGE10_WP3='1'; TASKMESH_STAGE10_WP2_MODE='Priority'; TASKMESH_STAGE10_SOAK_MINUTES="$SoakMinutes"
    TASKMESH_STAGE10_DEPLOYMENT=if($Deployment){'1'}else{'0'}
    TASKMESH_CONTROLLER_MYSQL_INTERPOLATE=if($Interpolate){'1'}elseif($Prepared){'0'}else{''}
    TASKMESH_STAGE11_WP2_RUNNER=if($Phase -eq 'Runner'){'1'}else{'0'}
    TASKMESH_STAGE11_WP2_OPERATIONS=if($Phase -eq 'Operations'){'1'}else{'0'}
    TASKMESH_STAGE11_WP2_FAULT_OPS=if($Phase -eq 'LeaseFault'){'1'}else{'0'}
    TASKMESH_STAGE11_WP2_BROKER_FAULT=if($Phase -eq 'BrokerFault'){'1'}else{'0'}
    TASKMESH_WP4_CAPACITY_SMALL=if($SharedSmoke){'1'}else{'0'}
    TASKMESH_SHARED_SUBMIT_TOKEN=[Guid]::NewGuid().ToString('N')
    TASKMESH_JOB_READ_TOKEN=if($Phase -eq 'MCP'){[Guid]::NewGuid().ToString('N')}else{$env:TASKMESH_JOB_READ_TOKEN}
    TASKMESH_JOB_STOP_TOKEN=if($Phase -eq 'MCP'){[Guid]::NewGuid().ToString('N')}else{$env:TASKMESH_JOB_STOP_TOKEN}
    TASKMESH_OPS_READ_TOKEN=[Guid]::NewGuid().ToString('N')
    TASKMESH_HTTP_ADDR="127.0.0.1:$($ports[8])"
    TASKMESH_STAGE11_WP2_DUAL=if($Phase -eq 'DualBudget'){'1'}else{'0'}
    TASKMESH_STAGE11_SECOND_GRPC="127.0.0.1:$($ports[9])"
    TASKMESH_STAGE11_SECOND_METRICS="0.0.0.0:$($ports[10])"
    TASKMESH_STAGE11_API_METRICS="0.0.0.0:$($ports[11])"
    TASKMESH_STAGE10_RUNNER=if($Phase -eq 'Runner'){'1'}else{'0'}
    TASKMESH_WP4_LIMITED_RESOURCES=if($Resources -eq 1000){'1'}else{'0'}
    TASKMESH_MYSQL_MAX_OPEN='8'; TASKMESH_MYSQL_MAX_IDLE=if($MainIdle){"$MainIdle"}else{$null}; TASKMESH_MYSQL_TIMEOUT='3s'; TASKMESH_MYSQL_LIFETIME='5m'
    TASKMESH_METRICS_ADDR=if($withMonitoring){"0.0.0.0:$($ports[6])"}else{''}
    TASKMESH_METRICS_DB_USER=if($Phase -eq 'Stack'){'taskmesh_observer'}else{''}
    TASKMESH_METRICS_DB_PASSWORD=[Guid]::NewGuid().ToString('N')
    TASKMESH_METRICS_DB_SAMPLE=if($withMonitoring){'1'}else{'0'}
    TASKMESH_STAGE11_CONTROLLER_METRICS=if($withMonitoring){"0.0.0.0:$($ports[7])"}else{''}
    TASKMESH_STAGE11_EXECUTOR_METRICS=if($withMonitoring){'0.0.0.0:9100'}else{''}
    TASKMESH_METRICS_TARGETS_FILE=if($Phase -eq 'Stack'){'./configs/monitoring/targets.json'}else{Join-Path $out 'targets.json'}
    GOCACHE='D:/dev-cache/go/build'; GOMODCACHE='D:/dev-cache/go/mod'
}
$base=@('compose','-p',$project)
$compose=$base+@('-f','compose.yaml')
if($withMonitoring){$compose+=@('-f','compose.monitoring.yaml','--profile','monitoring')}
$saved=@{}
$observer=$null
function Wait-For([scriptblock]$Predicate,[int]$Seconds=90) {
    $until=[DateTime]::UtcNow.AddSeconds($Seconds)
    while([DateTime]::UtcNow -lt $until) {
        try { if (& $Predicate) { return } } catch { }
        Start-Sleep -Seconds 2
    }
    throw "等待条件超时 $Predicate"
}
function Snapshot([string]$File,[scriptblock]$Action) {
    & $Action | ConvertTo-Json -Depth 40 | Set-Content -LiteralPath (Join-Path $out "$File.json")
}
function Query([string]$Expression) {
    Invoke-RestMethod "$prom/api/v1/query?query=$([uri]::EscapeDataString($Expression))" -TimeoutSec 6
}
try {
    foreach($key in $vars.Keys) {
        $saved[$key]=[Environment]::GetEnvironmentVariable($key)
        if($null -eq $vars[$key]){
            Remove-Item -LiteralPath "Env:$key" -ErrorAction SilentlyContinue
        }else{
            [Environment]::SetEnvironmentVariable($key,$vars[$key])
        }
    }
    "phase=$Phase monitoring=$Monitoring resources=$Resources project=$project deployment=$Deployment soak_minutes=$SoakMinutes main_idle=$MainIdle interpolate=$Interpolate prepared=$Prepared prometheus=$prom grafana=$graf" | Set-Content "$out/experiment.txt"
    "原始证据 $out"
    if($Phase -ne 'Stack') {
        $target=if($Deployment -or $Phase -in @('Runner','LeaseFault','DualBudget','Shared','SharedCapacity')){"host.docker.internal:$($ports[7])"}else{"host.docker.internal:$($ports[6])"}
        $targets=@(@{targets=@($target);labels=@{component=if($Phase -in @('Capacity','Runner','LeaseFault','DualBudget','Shared','SharedCapacity')){'controller'}else{'generation'}}})
        if($Phase -in @('DualBudget','Shared','SharedCapacity')){
            $targets+=@{targets=@("host.docker.internal:$($ports[10])");labels=@{component='controller'}}
            $targets+=@{targets=@("host.docker.internal:$($ports[11])");labels=@{component='api'}}
        }
        if($Phase -in @('ModelA','FaultModelA','BrokerFault')) {
            $targets+=@{targets=@("host.docker.internal:$($ports[7])");labels=@{component='controller'}}
            $targets+=@{targets=@("$project-model-a`:9100");labels=@{component='executor'}}
        }
        ConvertTo-Json -InputObject $targets -Depth 6 | Set-Content "$out/targets.json"
    }
    docker @compose config --quiet
    docker @compose up -d --wait mysql rabbitmq
    if($Phase -eq 'SharedAging'){
        & ./scripts/migrate.ps1 -Project $project -Through 21
        @(
            "INSERT INTO jobs(id,caller_scope,request_key,request_digest,status) VALUES (1,'upgrade','wp3',REPEAT('1',64),'COMPLETED');"
            "INSERT INTO manifests(job_id,digest,snapshot,item_count,batch_size) VALUES (1,REPEAT('1',64),JSON_OBJECT(),1,1);"
            "INSERT INTO job_batches(job_id,batch_no,range_start,range_end,status) VALUES (1,0,0,1,'DONE');"
            "INSERT INTO environment_runs(job_id,batch_no,environment_plan_key,first_plan_key,version_count,resource_type,capability,source,status) VALUES (1,0,0,0,1,'controlled-sql','upgrade','CI','COMPLETED');"
        ) | docker @compose exec -T mysql sh -ec 'MYSQL_PWD="$MYSQL_PASSWORD" mysql -u"$MYSQL_USER" "$MYSQL_DATABASE"'
    }
    & ./scripts/migrate.ps1 -Project $project
    & ./scripts/migrate.ps1 -Project $project
    if($Phase -eq 'SharedAging'){
        $upgrade = 'SELECT COUNT(*) FROM environment_runs WHERE job_id=1 AND status="COMPLETED" AND base_priority IS NULL AND resource_wait_started_at IS NULL AND legacy_policy_at IS NULL;' |
            docker @compose exec -T mysql sh -ec 'MYSQL_PWD="$MYSQL_PASSWORD" mysql -u"$MYSQL_USER" "$MYSQL_DATABASE" -BN'
        if($upgrade -ne '1'){throw '历史环境升级未保留未知时间和优先级'}
        'populated_wp3_upgrade=pass; unknown_history_preserved=1' | Set-Content "$out/upgrade.txt"
    }
    if($withMonitoring){
        if($Phase -eq 'Stack'){
            @(
                "CREATE USER 'taskmesh_observer'@'%' IDENTIFIED BY '$($vars.TASKMESH_METRICS_DB_PASSWORD)' WITH MAX_USER_CONNECTIONS 1;"
                "GRANT SELECT ON taskmesh.outbox_events TO 'taskmesh_observer'@'%';"
                "GRANT SELECT ON taskmesh.environment_runs TO 'taskmesh_observer'@'%';"
                "GRANT SELECT ON taskmesh.environment_resources TO 'taskmesh_observer'@'%';"
            ) | docker @compose exec -T mysql sh -ec 'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysql -uroot'
        }
        "CREATE USER 'taskmesh_metrics'@'%' IDENTIFIED BY '$($vars.TASKMESH_MYSQL_EXPORTER_PASSWORD)' WITH MAX_USER_CONNECTIONS 1;" |
            docker @compose exec -T mysql sh -ec 'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysql -uroot'
        docker @compose up -d prometheus grafana mysql-exporter
        Wait-For { (Invoke-WebRequest "$prom/-/ready" -TimeoutSec 4).StatusCode -eq 200 }
        Wait-For { (Invoke-RestMethod "$graf/api/health" -TimeoutSec 4).database -eq 'ok' }
        $token=[Convert]::ToBase64String([Text.Encoding]::UTF8.GetBytes("admin:$($vars.TASKMESH_GRAFANA_ADMIN_PASSWORD)"))
        $headers=@{Authorization="Basic $token"}
        Wait-For { (Query 'mysql_up').data.result[0].value[1] -eq '1' }
        Snapshot 'grafana-dashboard' { Invoke-RestMethod "$graf/api/dashboards/uid/taskmesh-wp1" -Headers $headers -TimeoutSec 5 }
    }

    if($Phase -ne 'Stack'){
        if($Deployment -or $Phase -in @('ModelA','FaultModelA','Runner','LeaseFault','BrokerFault','DualBudget','StopAuth','LateResult','Shared','SharedCapacity')){
            go build -o "$out/controller.exe" ./cmd/taskmesh-controller
        }
        if($Phase -eq 'MCP'){
            go build -o "$out/api.exe" ./cmd/taskmesh-api
            go build -o "$out/mcp.exe" ./cmd/taskmesh-mcp
            go build -o "$out/controller.exe" ./cmd/taskmesh-controller
        }
        if($Phase -in @('BrokerFault','LeaseFault','DualBudget','StopAuth','Shared','SharedCapacity')){
            go build -o "$out/api.exe" ./cmd/taskmesh-api
        }
        if($Phase -in @('ModelA','FaultModelA','Runner','LeaseFault','BrokerFault','MCP')) {
            $linux=@{GOOS=$env:GOOS;GOARCH=$env:GOARCH;CGO_ENABLED=$env:CGO_ENABLED}
            $env:GOOS='linux';$env:GOARCH='amd64';$env:CGO_ENABLED='0'
            try { go build -o "$out/executor-linux" ./cmd/taskmesh-executor }
            finally {foreach($key in $linux.Keys){[Environment]::SetEnvironmentVariable($key,$linux[$key])}}
        }
        $package=if($Phase -eq 'Operations'){'./internal/api'}elseif($Phase -eq 'SharedAging'){'./internal/controller/scheduler'}else{'./internal/controller/session'}
        if($Phase -eq 'History' -and $HistoryBaselineBinary){
            Copy-Item -LiteralPath $HistoryBaselineBinary -Destination "$out/wp1.test.exe"
        } else {
            go test -c -o "$out/wp1.test.exe" $package
        }
        $observer=Start-Job -ArgumentList $out,$project,$prom,$graf,$headers,$withMonitoring -ScriptBlock {
            param($folder,$tag,$promURL,$grafURL,$auth,$enabled)
            while($true){
                if($enabled){
                    try {
                        $target=Invoke-RestMethod "$promURL/api/v1/targets" -TimeoutSec 4
                        $target | ConvertTo-Json -Depth 40 | Set-Content "$folder/targets-live.json"
                        $expr=[uri]::EscapeDataString('{__name__=~"prometheus_tsdb_head_series|prometheus_tsdb_head_samples_appended_total|scrape_duration_seconds|scrape_samples_scraped|up|mysql_global_status_(connections|threads_connected|threads_running)|process_(cpu_seconds_total|resident_memory_bytes)|go_(goroutines|memstats_heap_alloc_bytes|memstats_heap_inuse_bytes|gc_duration_seconds_count)|taskmesh_db_pool_.*"}')
                        $body=Invoke-RestMethod "$promURL/api/v1/query?query=$expr" -TimeoutSec 4
                        @{at=Get-Date -AsUTC -Format o; values=$body.data.result} | ConvertTo-Json -Depth 15 -Compress | Add-Content "$folder/prometheus-windows.jsonl"
                        $graph=Invoke-RestMethod "$grafURL/api/datasources/proxy/uid/taskmesh-prometheus/api/v1/query?query=up" -Headers $auth -TimeoutSec 5
                        $graph | ConvertTo-Json -Depth 20 | Set-Content "$folder/grafana-query.json"
                        $windows=Join-Path $folder 'windows.jsonl'
                        $queriesPath=Join-Path $folder 'promql-workload.json'
                        if((Test-Path $windows) -and -not (Test-Path $queriesPath)){
                            $window=Get-Content -LiteralPath $windows -Tail 1 | ConvertFrom-Json
                            if($window.elapsed_s -ge 30){
                                $queries=@(
                                    'sum by(operation,outcome)(rate(taskmesh_requests_total{transport="grpc_server"}[1m]))'
                                    'histogram_quantile(0.99,sum by(operation,le)(rate(taskmesh_request_duration_seconds_bucket{transport="grpc_server",outcome="ok"}[1m])))'
                                    '{__name__=~"taskmesh_sample_value|taskmesh_sample_ok|taskmesh_sample_fresh|taskmesh_db_pool_in_use|taskmesh_db_pool_wait_total|taskmesh_db_pool_max_idle_closed_total"}'
                                    'histogram_quantile(0.95,sum by(le)(rate(taskmesh_operation_duration_seconds_bucket{operation="sample_mysql",outcome="ok"}[1m])))'
                                    '{__name__=~"rabbitmq_queue_messages_(ready|unacked)|rabbitmq_channel_messages_(published|acked|delivered|confirmed)_total|rabbitmq_connections|rabbitmq_channels|mysql_global_status_(connections|threads_connected|threads_running)"}'
                                )
                                $responses=foreach($query in $queries){
                                    @{expression=$query; response=Invoke-RestMethod "$promURL/api/v1/query?query=$([uri]::EscapeDataString($query))" -TimeoutSec 4}
                                }
                                ConvertTo-Json -InputObject @($responses) -Depth 30 | Set-Content -LiteralPath $queriesPath
                            }
                        }
                    } catch { "$_" | Add-Content "$folder/observe-warnings.log" }
                }
                $process=Get-Process -Name 'wp1.test' -ErrorAction SilentlyContinue | Where-Object Path -EQ (Join-Path $folder 'wp1.test.exe') | Select-Object -First 1
                if($process){
                    $stats=docker stats --no-stream --format '{{.Name}} {{.CPUPerc}} {{.MemUsage}}' | Where-Object { $_.StartsWith("$tag-") }
                    @{at=Get-Date -AsUTC -Format o; cpu_seconds=$process.CPU; rss_bytes=$process.WorkingSet64; containers=@($stats)} |
                        ConvertTo-Json -Depth 10 -Compress | Add-Content "$folder/runtime-windows.jsonl"
                }
                Start-Sleep -Seconds 10
            }
        }
        $match=switch($Phase){
            'History' {'^TestStage10HistoryPressure$'}
            'Control' {'^(TestStage10BoundedControl|TestStage10ControlSnapshotStopCommit)$'}
            'Archive' {'^TestEnvironmentSequenceCapacity$'}
            'MCP' {'^TestStage12MCP$'}
            'SharedAging' {'^TestSharedAgingMySQL$'}
            'Shared' {'^TestSharedSchedulingMySQL$'}
            'SharedCapacity' {'^TestSharedSchedulingCapacity$'}
            'Handoff' {'^TestEnvironmentSequenceMatrix$'}
            'LateResult' {'^TestResultRealSettlement$'}
            'LateSafety' {'^TestExecutionT10RealMatrix$'}
            'Sequence' {'^TestEnvironmentSequenceCapacity$'}
            'Capacity' {'^TestActiveResourceRenewalWP4$'}
            {$_ -in @('Runner','LeaseFault')} {'^TestStage10ResourceLeaseLinux$'}
            'Operations' {'^TestOperationsMySQL$'}
            'DualBudget' {'^TestStage11DualBudget$'}
            'StopAuth' {'^TestJobStopRealAdmission$'}
            default {'^TestStage10ModelACapacity$'}
        }
        if($Phase -eq 'FaultModelA'){
            docker @compose stop prometheus grafana mysql-exporter
            docker @compose ps -a --format json prometheus grafana mysql-exporter | Set-Content "$out/monitor-off-during-business.jsonl"
        }
        & "$out/wp1.test.exe" '-test.v' "-test.run=$match" "-test.timeout=$([Math]::Max(22,$SoakMinutes+10))m" | Tee-Object -FilePath "$out/business.log"
        if(-not (Select-String -Quiet -Path "$out/business.log" -Pattern '^--- PASS:')) { throw '业务用例没有真实执行通过' }
        if(($Phase -eq 'Capacity' -and $Evidence -eq 'stage11-wp3' -or $Phase -in @('Shared','SharedCapacity')) -and $withMonitoring){
            Snapshot 'archive-promql' { Query 'last_over_time({__name__=~"taskmesh_events_total|taskmesh_operation_duration_seconds_count|taskmesh_work",operation=~"case_history_.*|execution_control_empty_page|scheduler_.*"}[5m])' }
            if($Phase -in @('Shared','SharedCapacity')){
                Snapshot 'scheduler-wait-promql' { Query 'last_over_time(taskmesh_scheduler_wait_seconds_count[5m])' }
            }
        }
        if($Phase -eq 'FaultModelA'){
            docker @compose start prometheus grafana mysql-exporter
            Wait-For { (Query 'mysql_up').data.result[0].value[1] -eq '1' }
            Snapshot 'monitor-recovered-after-business' { Query 'up or mysql_up' }
        }
    } else {
        if(-not $withMonitoring){throw 'Stack 实验需要监控服务'}
        docker @compose up -d --build api controller executor
        Wait-For { @((Query 'up{job="taskmesh"}').data.result | Where-Object {$_.value[1] -eq '1'}).Count -eq 3 } 150
        foreach($name in 'api','controller','executor'){
            docker @compose exec -T prometheus wget -qO- "http://${name}:9100/metrics" | Set-Content "$out/$name.metrics"
        }
        Snapshot 'targets' {Invoke-RestMethod "$prom/api/v1/targets" -TimeoutSec 6}
        Snapshot 'grafana-query' {Invoke-RestMethod "$graf/api/datasources/proxy/uid/taskmesh-prometheus/api/v1/query?query=up" -Headers $headers -TimeoutSec 5}
        Snapshot 'series' {Invoke-RestMethod "$prom/api/v1/status/tsdb" -TimeoutSec 5}
        if($env:TASKMESH_STAGE11_SCREENSHOT_TOOL) {
            $env:STAGE11_GRAFANA_BASIC=$token
            try { node $env:TASKMESH_STAGE11_SCREENSHOT_TOOL "$graf/d/taskmesh-wp1/taskmesh" "$out/dashboard.png" }
            finally {Remove-Item Env:STAGE11_GRAFANA_BASIC}
        }
        Wait-For { (Query 'taskmesh_sample_ok{source="mysql"}').data.result[0].value[1] -eq '1' }
        "REVOKE SELECT ON taskmesh.outbox_events FROM 'taskmesh_observer'@'%';" |
            docker @compose exec -T mysql sh -ec 'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysql -uroot'
        Wait-For { (Query 'taskmesh_sample_ok{source="mysql"}').data.result[0].value[1] -eq '0' }
        Snapshot 'sampler-failed' { Query 'taskmesh_sample_ok{source="mysql"} or taskmesh_sample_last_success_timestamp_seconds{source="mysql"} or taskmesh_sample_value{kind="outbox_unsettled"}' }
        "GRANT SELECT ON taskmesh.outbox_events TO 'taskmesh_observer'@'%';" |
            docker @compose exec -T mysql sh -ec 'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysql -uroot'
        Wait-For { (Query 'taskmesh_sample_ok{source="mysql"}').data.result[0].value[1] -eq '1' }
        Snapshot 'sampler-recovered' {Query 'taskmesh_sample_ok{source="mysql"} or taskmesh_sample_last_success_timestamp_seconds{source="mysql"}'}
        # 等待初始化时的缺席告警先复位，再注入新的独立故障。
        Wait-For { @( (Invoke-RestMethod "$prom/api/v1/alerts" -TimeoutSec 5).data.alerts | Where-Object { $_.labels.alertname -eq 'TaskMeshControllerDown' }).Count -eq 0 }
        docker @compose stop controller
        Wait-For {
            $alerts=(Invoke-RestMethod "$prom/api/v1/alerts" -TimeoutSec 5).data.alerts
            $pending=@($alerts|Where-Object { $_.labels.alertname -eq 'TaskMeshControllerDown' -and $_.state -eq 'pending' })
            if($pending){Snapshot 'alert-pending' { $pending }}
            @($alerts|Where-Object { $_.labels.alertname -eq 'TaskMeshControllerDown' -and $_.state -eq 'firing' }).Count -eq 1
        } 100
        if(-not (Test-Path -LiteralPath "$out/alert-pending.json")){throw '没有观测到真实 Pending 状态'}
        Snapshot 'alert-firing' {Invoke-RestMethod "$prom/api/v1/alerts" -TimeoutSec 5}
        docker @compose start controller executor
        Wait-For { @( (Invoke-RestMethod "$prom/api/v1/alerts" -TimeoutSec 6).data.alerts | Where-Object { $_.labels.alertname -eq 'TaskMeshControllerDown' }).Count -eq 0 }
        Snapshot 'alert-resolved' {Invoke-RestMethod "$prom/api/v1/alerts" -TimeoutSec 5}
        docker @compose stop prometheus grafana mysql-exporter
        # Prometheus 停止期间，API 和 Controller/Executor 活性由直连业务入口及指标验证。
        Invoke-WebRequest "http://127.0.0.1:$($ports[8])/readyz" | Select-Object StatusCode,Content | ConvertTo-Json | Set-Content "$out/api-offline-monitor.json"
        docker @compose start prometheus
        Wait-For { @((Query 'up{job="taskmesh",component="controller"}').data.result | Where-Object {$_.value[1] -eq '1'}).Count -eq 1 }
        Wait-For { @((Query 'up{job="mysql"}').data.result | Where-Object {$_.value[1] -eq '0'}).Count -eq 1 }
        Snapshot 'exporter-down' { Query 'up{job="mysql"}' }
        docker @compose start mysql-exporter grafana
        Wait-For { (Query 'mysql_up').data.result[0].value[1] -eq '1' }
        Snapshot 'exporter-recovered' {Query 'mysql_up'}
    }
    if($withMonitoring){
        Snapshot 'prometheus-state' {Invoke-RestMethod "$prom/api/v1/status/tsdb" -TimeoutSec 10}
        docker @compose exec -T prometheus du -sh /prometheus | Set-Content "$out/tsdb-size.txt"
    }
} finally {
    if($observer){Stop-Job $observer;Remove-Job $observer}
    try {
        if($withMonitoring){docker @compose logs --no-color prometheus mysql-exporter grafana *> "$out/monitoring.log"}
        docker @compose down -v
    } finally {
        foreach($key in $saved.Keys){
            if($null -eq $saved[$key]){
                Remove-Item -LiteralPath "Env:$key" -ErrorAction SilentlyContinue
            }else{
                [Environment]::SetEnvironmentVariable($key,$saved[$key])
            }
        }
        Pop-Location
    }
}
