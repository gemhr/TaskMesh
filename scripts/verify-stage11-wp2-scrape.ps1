param(
    [ValidateSet(100,500,1000,3000)][int]$Targets=1000,
    [ValidateSet(15,30)][int]$Interval=15,
    [Parameter(Mandatory)][string]$Sample
)
$ErrorActionPreference='Stop'
$PSNativeCommandUseErrorActionPreference=$true
Push-Location (Join-Path $PSScriptRoot '..')
$name='tm-wp2-scrape-'+[Guid]::NewGuid().ToString('N').Substring(0,8)
$network="$name-net"
$fixtureContainer="$name-fixture"
$out=(New-Item -ItemType Directory -Force ".ai/stage11-wp2/$name").FullName
$fixture=(Resolve-Path -LiteralPath $Sample).Path
$listener=[Net.Sockets.TcpListener]::new([Net.IPAddress]::Loopback,0)
try {
    $listener.Start()
    $port=$listener.LocalEndpoint.Port
} finally {$listener.Stop()}
$networkCreated=$false
try {
    Copy-Item -LiteralPath $fixture -Destination "$out/sample.metrics"
    Copy-Item -LiteralPath 'scripts/stage11-metrics-fixture.py' -Destination "$out/server.py"
    $groups=@(for($i=0;$i -lt $Targets;$i++){ @{targets=@('fixture:9100');labels=@{instance="synthetic-$i";__metrics_path__="/metrics/$i"}} })
    ConvertTo-Json -Depth 6 -InputObject $groups | Set-Content -LiteralPath "$out/targets.json"
    @"
global:
  scrape_interval: ${Interval}s
  scrape_timeout: 5s
scrape_configs:
  - job_name: synthetic_executor_wp2
    file_sd_configs:
      - files: [/cfg/targets.json]
    sample_limit: 6000
  - job_name: prometheus
    static_configs:
      - targets: [localhost:9090]
"@ | Set-Content -LiteralPath "$out/prometheus.yml"
    docker network create $network
    $networkCreated=$true
    docker run -d --name $fixtureContainer --network $network --network-alias fixture --memory 128m --cpus 1 --mount "type=bind,src=$out,dst=/cfg,readonly" python:3.12.6-slim python /cfg/server.py 9100 /cfg/sample.metrics
    docker run -d --name $name --network $network -p "127.0.0.1:${port}:9090" --memory 2g --cpus 2 --mount "type=bind,src=$out,dst=/cfg,readonly" prom/prometheus:v3.16.0 --config.file=/cfg/prometheus.yml --storage.tsdb.path=/prometheus --storage.tsdb.retention.time=1d
    $url="http://127.0.0.1:$port"
    "project=$name targets=$Targets interval_seconds=$Interval sample=$fixture" | Set-Content "$out/experiment.txt"
    for($i=0;$i -lt 5;$i++){
        Start-Sleep -Seconds $Interval
        $expression='{__name__=~"up|prometheus_tsdb_head_series|prometheus_tsdb_head_samples_appended_total|scrape_duration_seconds|process_cpu_seconds_total|process_resident_memory_bytes|prometheus_tsdb_wal_storage_size_bytes"}'
        $timer=[Diagnostics.Stopwatch]::StartNew()
        $series=Invoke-RestMethod "$url/api/v1/query?query=$([uri]::EscapeDataString($expression))" -TimeoutSec 10
        $timer.Stop()
        $usage=docker stats --no-stream --format '{{.CPUPerc}} {{.MemUsage}}' $name
        @{utc=Get-Date -AsUTC -Format o;query_ms=$timer.Elapsed.TotalMilliseconds;container=$usage;result=$series.data.result} | ConvertTo-Json -Compress -Depth 15 | Add-Content "$out/windows.jsonl"
    }
    Invoke-RestMethod "$url/api/v1/targets" -TimeoutSec 15 | ConvertTo-Json -Depth 20 | Set-Content "$out/targets-final.json"
    Invoke-RestMethod "$url/api/v1/status/tsdb" -TimeoutSec 15 | ConvertTo-Json -Depth 18 | Set-Content "$out/tsdb-status.json"
    @((docker exec $name du -sk /prometheus); (docker exec $name du -sk /prometheus/wal)) | Set-Content "$out/disk.tsv"
    docker logs $name *> "$out/prometheus.log"
    docker logs $fixtureContainer *> "$out/fixture.log"
    $up=@($series.data.result | Where-Object { $_.metric.__name__ -eq 'up' -and $_.metric.job -eq 'synthetic_executor_wp2' -and $_.value[1] -eq '1' })
    if($up.Count -ne $Targets){throw "正常抓取 $($up.Count)/$Targets"}
} finally {
    foreach($container in $name,$fixtureContainer){
        if((docker ps -a --filter "name=^/${container}$" --format '{{.Names}}') -eq $container){docker rm -f -v $container}
    }
    if($networkCreated){docker network rm $network}
    Pop-Location
}
