param([string]$Project)

$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $true
Push-Location (Join-Path $PSScriptRoot '..')
try {
    $compose = @('compose')
    if ($Project) { $compose += @('--project-name', $Project) }
    docker @compose exec -T mysql sh -ec 'for f in /taskmesh-migrations/*.sql; do MYSQL_PWD="$MYSQL_PASSWORD" mysql -u "$MYSQL_USER" "$MYSQL_DATABASE" < "$f"; done'
    'MySQL migrations applied'
} finally {
    Pop-Location
}
