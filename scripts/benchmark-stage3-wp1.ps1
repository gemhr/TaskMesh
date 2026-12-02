$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $true
Push-Location (Join-Path $PSScriptRoot '..')
$project = 'tm-stage3-wp1-' + [Guid]::NewGuid().ToString('N').Substring(0,8)
$directory = (New-Item -ItemType Directory -Force ".ai/stage3-wp1/$project").FullName
$moduleCache = (go env GOMODCACHE).Trim()
$installedGo = Join-Path (go env GOROOT).Trim() 'bin/go.exe'
Set-Alias -Name go -Value $installedGo -Scope Local
$listeners = @()
$ports = @()
try {
    foreach ($i in 1..2) {
        $listener = [Net.Sockets.TcpListener]::new([Net.IPAddress]::Loopback,0)
        $listener.Start()
        $listeners += $listener
        $ports += $listener.LocalEndpoint.Port
    }
} finally {
    foreach ($listener in $listeners) { $listener.Stop() }
}
$vars = @{
    TASKMESH_MYSQL_PASSWORD = [Guid]::NewGuid().ToString('N')
    TASKMESH_MYSQL_ROOT_PASSWORD = [Guid]::NewGuid().ToString('N')
    TASKMESH_AMQP_PASSWORD = [Guid]::NewGuid().ToString('N')
    TASKMESH_AMQP_ADDR = "127.0.0.1:$($ports[0])"
    TASKMESH_AMQP_USER = 'taskmesh'
    TASKMESH_AMQP_PORT = "$($ports[0])"
    TASKMESH_RABBITMQ_UI_PORT = "$($ports[1])"
    TASKMESH_RABBIT_INTEGRATION = '1'
    GOCACHE = 'D:/dev-cache/go/build'
    GOMODCACHE = 'D:/dev-cache/go/mod'
    GOPROXY = "file:///$($moduleCache.Replace('\','/'))/cache/download,https://proxy.golang.org,direct"
    TEMP = (New-Item -ItemType Directory -Force '.ai/tmp').FullName
    TMP = (Resolve-Path '.ai/tmp').Path
}
$saved = @{}
foreach ($name in $vars.Keys) {
    $saved[$name] = [Environment]::GetEnvironmentVariable($name)
    [Environment]::SetEnvironmentVariable($name,$vars[$name])
}
try {
    docker compose -p $project config --quiet
    docker compose -p $project up -d --wait rabbitmq
    docker compose -p $project exec -T rabbitmq rabbitmq-diagnostics -q server_version |
        Set-Content -Encoding utf8 (Join-Path $directory 'rabbitmq-version.txt')
    docker compose -p $project exec -T rabbitmq rabbitmq-diagnostics -q status |
        Set-Content -Encoding utf8 (Join-Path $directory 'rabbitmq-status.txt')
    go version | Set-Content -Encoding utf8 (Join-Path $directory 'go-version.txt')
    go list -m github.com/rabbitmq/amqp091-go | Add-Content -Encoding utf8 (Join-Path $directory 'go-version.txt')
    go test -race -count=1 -v ./internal/platform/broker | Tee-Object -FilePath (Join-Path $directory 'integration.log')
    $checks=Join-Path $directory 'engineering.log'
    foreach ($command in @('build ./...','test -count=1 ./...','vet ./...','test -race -count=1 ./...','mod verify','mod tidy -diff')) {
        "go $command" | Add-Content -Encoding utf8 $checks
        $argsList=$command.Split(' ')
        go @argsList 2>&1 | Tee-Object -Append -FilePath $checks
        'PASS' | Add-Content -Encoding utf8 $checks
    }
    $binary=Join-Path $directory 'taskmesh-mq-bench.exe'
    go build -o $binary ./cmd/taskmesh-mq-bench
    Get-FileHash $binary,internal/platform/broker/async.go,internal/platform/broker/broker.go,cmd/taskmesh-mq-bench/main.go,internal/platform/broker/async_test.go,scripts/benchmark-stage3-wp1.ps1,compose.yaml,go.mod |
        Format-List | Out-File -Encoding utf8 (Join-Path $directory 'sha256.txt')
    $rounds=@(@{ key='small'; count=33; window=16 },@{key='medium'; count=1000; window=64})
    foreach ($window in @(1,16,32,64,128,256)) { $rounds+=@{key="w$window";count=10000;window=$window} }
    foreach ($i in 1..3) {
        $rounds+=@{key="sync-$i";count=10000;window=1;sync=$true}
        $rounds+=@{key="async-$i";count=10000;window=128}
    }
    foreach ($round in $rounds) {
        $path=Join-Path $directory ($round.key+'.json')
        $errPath=Join-Path $directory ($round.key+'.stderr.log')
        $cli=@('-count',$round.count,'-window',$round.window,'-key',$round.key)
        if ($round.sync) { $cli+='-sync' }
        $cli -join ' ' | Add-Content -Encoding utf8 (Join-Path $directory 'commands.txt')
        $sample=Start-Process -WindowStyle Hidden -PassThru -FilePath $binary -ArgumentList $cli -RedirectStandardOutput $path -RedirectStandardError $errPath
        $peak=0
        $cpu=0.0
        $num=0
        while (-not $sample.WaitForExit(100)) {
            $sample.Refresh()
            if (-not $sample.HasExited) {
                $peak=[Math]::Max($peak,[long]$sample.WorkingSet64)
                $cpu=[Math]::Max($cpu,[double]$sample.CPU)
                $num++
            }
        }
        if($sample.ExitCode -ne 0){Get-Content $errPath; throw "实验失败 $($round.key)"}
        @{key=$round.key; samples=$num; rss_mib_max=$peak/1MB; cpu_seconds_lower_bound=$cpu} | ConvertTo-Json -Compress |
            Add-Content -Encoding utf8 (Join-Path $directory 'resources.jsonl')
        docker stats --no-stream --format '{{json .}}' "$project-rabbitmq-1" |
            Add-Content -Encoding utf8 (Join-Path $directory 'broker-post-round.jsonl')
        Get-Content $path
    }
    "证据 $directory"
} finally {
    try { docker compose -p $project down -v }
    finally {
        foreach ($name in $saved.Keys) { [Environment]::SetEnvironmentVariable($name,$saved[$name]) }
        Pop-Location
    }
}
