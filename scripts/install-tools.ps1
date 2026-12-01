# 在仓库内安装固定版本的 Windows amd64 生成工具。
$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $true
Push-Location (Join-Path $PSScriptRoot '..')
$previousGoBin = $env:GOBIN
try {
    $toolsDir = (New-Item -ItemType Directory -Force .tools).FullName
    $env:GOBIN = (New-Item -ItemType Directory -Force (Join-Path $toolsDir 'bin')).FullName
    go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.12
    go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.6.2
    go install github.com/sqlc-dev/sqlc/cmd/sqlc@v1.31.1

    $archive = Join-Path $toolsDir 'protoc-34.1-win64.zip'
    Invoke-WebRequest 'https://github.com/protocolbuffers/protobuf/releases/download/v34.1/protoc-34.1-win64.zip' -OutFile $archive
    $checksum = '6d7ebdc75e9c1f0026d4fb28f17ef1d0aae77d36744d83a9e052d79ba493724f'
    if ((Get-FileHash -Algorithm SHA256 $archive).Hash -ne $checksum) {
        throw 'protoc archive SHA-256 mismatch'
    }
    $protocDir = Join-Path $toolsDir 'protoc-34.1'
    Expand-Archive -LiteralPath $archive -DestinationPath $protocDir -Force
    & (Join-Path $protocDir 'bin/protoc.exe') --version
    & (Join-Path $env:GOBIN 'protoc-gen-go.exe') --version
    & (Join-Path $env:GOBIN 'protoc-gen-go-grpc.exe') --version
    & (Join-Path $env:GOBIN 'sqlc.exe') version
} finally {
    $env:GOBIN = $previousGoBin
    Pop-Location
}
