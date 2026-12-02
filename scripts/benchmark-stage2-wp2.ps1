param([ValidateSet('Protocol','Bulk','All')][string]$Phase = 'All')
$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $true
Push-Location (Join-Path $PSScriptRoot '..')
$project = 'tm-stage2-wp2-' + [Guid]::NewGuid().ToString('N').Substring(0, 8)
$directory = Join-Path (Get-Location) ".ai/stage2-wp2/$project"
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
    if ($Phase -ne 'Protocol') {
        go test -race -count=1 -v ./internal/controller/generation | Tee-Object -FilePath (Join-Path $directory 'integration.log')
    }
    $binary = Join-Path $directory 'taskmesh-generation.exe'
    go build -o $binary ./cmd/taskmesh-generation
    $source = @('internal/controller/generation/*.go','internal/platform/mysql/mysql.go','internal/platform/mysql/mysqlquery/*.go',
                'cmd/taskmesh-generation/*.go','sql/mysql/generation.sql','migrations/mysql/*.sql','go.mod','go.sum',
                'compose.yaml','scripts/benchmark-stage2-wp2.ps1')
    Get-FileHash -Path $source | Select-Object Hash,Path | ConvertTo-Json | Set-Content -Encoding utf8 (Join-Path $directory 'source-sha256.json')
    Get-FileHash -LiteralPath $binary | Select-Object Hash,Path | ConvertTo-Json | Set-Content -Encoding utf8 (Join-Path $directory 'binary-sha256.json')
    @('Go: ' + (go version), 'Docker: ' + (docker version --format '{{.Server.Version}}'), 'Compose: ' + (docker compose version --short)) |
        Set-Content -Encoding utf8 (Join-Path $directory 'environment.txt')
    $rounds = @()
    if ($Phase -ne 'Bulk') {
        foreach ($mode in @('row-text','row-prepared')) {
            foreach ($size in @(25,1000,10000)) {
                $rounds += @{size=$size;batch=500;mode=$mode;key="$mode-$size"}
            }
        }
    }
    if ($Phase -ne 'Protocol') {
        $rounds += @{size=25;batch=500;mode='bulk';key='bulk-warmup'}
        foreach ($size in @(1000,10000)) {
            foreach ($round in 1..3) {
                $rounds += @{size=$size;batch=500;mode='bulk';key="bulk-$size-$round"}
            }
        }
        foreach ($batch in @(100,250,1000,2000)) {
            $rounds += @{size=10000;batch=$batch;mode='bulk';key="batch-$batch"}
        }
    }
    $sql = "SHOW GLOBAL STATUS WHERE Variable_name IN ('Innodb_row_lock_time','Innodb_row_lock_waits','Innodb_data_fsyncs','Innodb_data_written','Innodb_os_log_written')"
    foreach ($round in $rounds) {
        docker compose -p $project exec -T mysql sh -ec 'MYSQL_PWD="$MYSQL_PASSWORD" mysql -u "$MYSQL_USER" -Nse "$1"' sh $sql |
            Set-Content -Encoding utf8 (Join-Path $directory ($round.key + '.before-status.tsv'))
        $result = Join-Path $directory ($round.key + '.json')
        $stderr = Join-Path $directory ($round.key + '.stderr.log')
        $worker = Start-Process -FilePath $binary -ArgumentList @('-units', $round.size, '-batch', $round.batch, '-key', $round.key, '-mode', $round.mode) -WindowStyle Hidden -PassThru -RedirectStandardOutput $result -RedirectStandardError $stderr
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
        docker compose -p $project exec -T mysql sh -ec 'MYSQL_PWD="$MYSQL_PASSWORD" mysql -u "$MYSQL_USER" -Nse "$1"' sh $sql |
            Set-Content -Encoding utf8 (Join-Path $directory ($round.key + '.after-status.tsv'))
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
