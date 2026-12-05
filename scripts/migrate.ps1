param([string]$Project,[ValidateRange(1,999)][int]$Through=999)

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
            file=${f##*/}
            if [ "${file%%_*}" -gt __THROUGH__ ]; then break; fi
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
                */015_version_units.sql)
                    applied=$(run_mysql -Nse "SELECT COUNT(*) FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=\"execution_units\" AND COLUMN_NAME=\"environment_run_id\"")
                    if [ "$applied" = 1 ]; then continue; fi ;;
                */016_resource_attempt_binding.sql)
                    applied=$(run_mysql -Nse "SELECT COUNT(*) FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=\"execution_attempts\" AND COLUMN_NAME=\"resource_id\"")
                    if [ "$applied" = 1 ]; then continue; fi ;;
                */018_resource_outbox_index.sql)
                    applied=$(run_mysql -Nse "SELECT COUNT(*) FROM information_schema.STATISTICS WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=\"outbox_events\" AND INDEX_NAME=\"outbox_resource_due\" AND SEQ_IN_INDEX=1")
                    if [ "$applied" = 1 ]; then continue; fi ;;
                */022_shared_scheduling.sql)
                    applied=$(run_mysql -Nse "SELECT COUNT(*) FROM information_schema.STATISTICS WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=\"environment_runs\" AND INDEX_NAME=\"environment_priority_due\" AND SEQ_IN_INDEX=1")
                    if [ "$applied" = 1 ]; then continue; fi ;;
            esac
            run_mysql < "$f"
        done
'@
    docker @compose exec -T mysql sh -ec (($migrationScript -replace [char]13, '').Replace('__THROUGH__',[string]$Through))
    'MySQL migrations applied'
} finally {
    Pop-Location
}
