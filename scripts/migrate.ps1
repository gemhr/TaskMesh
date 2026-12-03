param([string]$Project)

$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $true
Push-Location (Join-Path $PSScriptRoot '..')
try {
    $compose = @('compose')
    if ($Project) { $compose += @('--project-name', $Project) }
    $migrationScript = @'
        export MYSQL_PWD="$MYSQL_PASSWORD"
        run_mysql() { mysql -u "$MYSQL_USER" "$MYSQL_DATABASE" "$@"; }
        for f in /taskmesh-migrations/*.sql; do
            case "$f" in
                */006_outbox_claim.sql)
                    applied=$(run_mysql -Nse "SELECT COUNT(*) FROM information_schema.STATISTICS WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=\"outbox_events\" AND INDEX_NAME=\"outbox_due\" AND SEQ_IN_INDEX=1")
                    if [ "$applied" = 1 ]; then continue; fi ;;
                */008_outbox_retry.sql)
                    applied=$(run_mysql -Nse "SELECT COUNT(*) FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=\"outbox_events\" AND COLUMN_NAME=\"retry_count\"")
                    if [ "$applied" = 1 ]; then continue; fi ;;
                */013_execution_safety.sql)
                    applied=$(run_mysql -Nse "SELECT COUNT(*) FROM information_schema.STATISTICS WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=\"jobs\" AND INDEX_NAME=\"lifecycle_job_status\" AND SEQ_IN_INDEX=1")
                    if [ "$applied" = 1 ]; then continue; fi ;;
            esac
            run_mysql < "$f"
        done
'@
    docker @compose exec -T mysql sh -ec ($migrationScript -replace [char]13, '')
    'MySQL migrations applied'
} finally {
    Pop-Location
}
