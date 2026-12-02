param([switch]$SkipRace)
$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $true
Push-Location (Join-Path $PSScriptRoot '..')
$project = 'tm-stage2-wp1-' + [Guid]::NewGuid().ToString('N').Substring(0, 8)
$directory = Join-Path (Get-Location) ".ai/stage2-wp1/$project"
$listening = [Net.Sockets.TcpListener]::new([Net.IPAddress]::Loopback, 0)
$listening.Start()
$port = $listening.LocalEndpoint.Port
$listening.Stop()
$vars = @{
    TASKMESH_MYSQL_PORT = "$port"
    TASKMESH_MYSQL_ADDR = "127.0.0.1:$port"
    TASKMESH_MYSQL_USER = 'taskmesh'
    TASKMESH_MYSQL_DATABASE = 'taskmesh'
    TASKMESH_MYSQL_PASSWORD = [Guid]::NewGuid().ToString('N')
    TASKMESH_MYSQL_ROOT_PASSWORD = [Guid]::NewGuid().ToString('N')
    TASKMESH_AMQP_PASSWORD = [Guid]::NewGuid().ToString('N')
    TASKMESH_GENERATION_INTEGRATION = '1'
}
$saved = @{}
foreach ($name in $vars.Keys) {
    $saved[$name] = [Environment]::GetEnvironmentVariable($name)
    [Environment]::SetEnvironmentVariable($name, $vars[$name])
}
try {
    New-Item -ItemType Directory -Path $directory | Out-Null
    docker compose -p $project up -d --wait mysql
    # 用现有迁移入口在独立 MySQL 上运行两轮，确认 Stage1 和 Stage2 的迁移可重复应用。
    & ./scripts/migrate.ps1 -Project $project
    & ./scripts/migrate.ps1 -Project $project
    $race = @()
    if (-not $SkipRace) { $race += '-race' }
    go test @race -count=1 -v ./internal/controller/generation | Tee-Object -FilePath (Join-Path $directory 'integration.log')
    $binary = Join-Path $directory 'taskmesh-generation.exe'
    go build -o $binary ./cmd/taskmesh-generation
    $rounds = @(@{size=25;key='warmup'})
    foreach ($size in @(1000,10000)) {
        foreach ($round in 1..3) { $rounds += @{size=$size;key="$size-$round"} }
    }
    foreach ($round in $rounds) {
        $result = Join-Path $directory ($round.key + '.json')
        $stderr = Join-Path $directory ($round.key + '.stderr.log')
        $worker = Start-Process -FilePath $binary -ArgumentList @('-units', $round.size, '-batch', '500', '-key', $round.key, '-mode', 'row-default') -WindowStyle Hidden -PassThru -RedirectStandardOutput $result -RedirectStandardError $stderr
        $observedCPU = 0.0
        $observedRSS = 0
        $samples = 0
        while (-not $worker.WaitForExit(100)) {
            $worker.Refresh()
            if (-not $worker.HasExited) {
                $observedCPU = [Math]::Max($observedCPU, [double]$worker.CPU)
                $observedRSS = [Math]::Max($observedRSS, [long]$worker.WorkingSet64)
                $samples++
            }
        }
        if ($worker.ExitCode -ne 0) {
            Get-Content -LiteralPath $stderr
            throw "生成实验失败 $($round.key)"
        }
        @{key=$round.key; samples=$samples; cpu_seconds_lower_bound=$observedCPU; rss_mib_observed_max=$observedRSS/1MB} |
            ConvertTo-Json -Compress | Add-Content -Encoding utf8 (Join-Path $directory 'worker-resources.jsonl')
        Get-Content -LiteralPath $result
        docker stats --no-stream --format '{{json .}}' "$project-mysql-1" |
            Add-Content -Encoding utf8 (Join-Path $directory 'mysql-post-round-stats.jsonl')
    }
    Write-Output "证据目录 $directory"
} finally {
    try {
        docker compose -p $project down -v
    } finally {
        foreach ($name in $saved.Keys) { [Environment]::SetEnvironmentVariable($name, $saved[$name]) }
        Pop-Location
    }
}
