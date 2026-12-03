$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $true
Push-Location (Join-Path $PSScriptRoot '..')
try {
    New-Item -ItemType Directory -Force gen | Out-Null
    $plugins = (Resolve-Path .tools/bin).Path
    $protoc = (Resolve-Path .tools/protoc-34.1).Path
    & "$protoc/bin/protoc.exe" -I proto -I "$protoc/include" "--plugin=protoc-gen-go=$plugins/protoc-gen-go.exe" "--plugin=protoc-gen-go-grpc=$plugins/protoc-gen-go-grpc.exe" --go_out=gen --go_opt=paths=source_relative --go-grpc_out=gen --go-grpc_opt=paths=source_relative taskmesh/control/v1/probe.proto taskmesh/control/v1/executor.proto
    & "$plugins/sqlc.exe" generate -f sqlc.yaml
} finally {
    Pop-Location
}
