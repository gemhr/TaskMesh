$ErrorActionPreference='Stop'
$PSNativeCommandUseErrorActionPreference=$true
Push-Location (Join-Path $PSScriptRoot '..')
$cache=(go env GOMODCACHE).Trim()
$directory=(New-Item -ItemType Directory -Force ('.ai/stage5-wp1/capacity-'+[Guid]::NewGuid().ToString('N').Substring(0,8))).FullName
$vars=@{
 GOMODCACHE='D:/dev-cache/go/mod'
 GOCACHE='D:/dev-cache/go/build'
 GOPROXY="file:///$($cache.Replace('\','/'))/cache/download,https://proxy.golang.org,direct"
 TEMP=(New-Item -ItemType Directory -Force '.ai/tmp').FullName
 TMP=(Resolve-Path '.ai/tmp').Path
 TASKMESH_JOURNAL_EVIDENCE=$directory
}
$old=@{}
try {
 foreach ($name in $vars.Keys) {
  $old[$name]=[Environment]::GetEnvironmentVariable($name)
  [Environment]::SetEnvironmentVariable($name,$vars[$name])
 }
 go test -count=1 -v ./internal/platform/journal -run '^TestJournalCapacity$' |
  Tee-Object -FilePath (Join-Path $directory 'capacity.log')
 Get-ChildItem $directory -Filter '*.json' | ForEach-Object { Get-Content $_ -Raw | ConvertFrom-Json } |
  Select-Object round,inputs,batch,unique,duplicate,wall_seconds,unique_rate,input_rate,sql,transactions,commit_ms,db_bytes,wal_bytes |
  Export-Csv -Encoding utf8 -NoTypeInformation (Join-Path $directory 'capacity.csv')
 "SQLite 原始证据 $directory"
} finally {
 foreach ($name in $old.Keys) { [Environment]::SetEnvironmentVariable($name,$old[$name]) }
 Pop-Location
}
