param(
    [string]$ApiUrl = "http://localhost:8080",
    [string]$MockReceiverUrl = "http://localhost:8090",
    [string]$JwtToken = $env:JWT_TOKEN,
    [int]$EventCount = 100,
    [int]$KillAtIndex = 30,
    [int]$MaxWaitSeconds = 120,
    [string]$WorkerContainer = "eventrelay-worker-1",
    [string]$PostgresContainer = "eventrelay-postgres",
    [string]$PgUser = "eventrelay",
    [string]$PgDb = "eventrelay",
    [string]$EventType = "order.created",
    [string]$SubscriberUrl = "http://mockreceiver:8090/webhook"
)

$ErrorActionPreference = "Stop"

if (-not $JwtToken) {
    Write-Error "JwtToken parameter or JWT_TOKEN environment variable is required."
    exit 1
}

$ApiBase = $ApiUrl.TrimEnd("/")
$ReceiverBase = $MockReceiverUrl.TrimEnd("/")
$Headers = @{
    Authorization = "Bearer $JwtToken"
    "Content-Type" = "application/json"
}

$RunId = "chaos-" + ([guid]::NewGuid().ToString("N").Substring(0, 8))
Write-Host "=== EventRelay Worker Chaos Test ($RunId) ==="
Write-Host "Sending $EventCount events; killing $WorkerContainer at event #$KillAtIndex"

# 1. Ensure worker container is running before test starts
Write-Host "[1/6] Ensuring $WorkerContainer is running..."
docker start $WorkerContainer | Out-Null
Start-Sleep -Seconds 3

# 2. Reset mockreceiver counters and configure zero fault injection
Write-Host "[2/6] Resetting mockreceiver stats..."
Invoke-RestMethod -Method Post -Uri "$ReceiverBase/reset" | Out-Null
$ReceiverCfg = @{ status_code = 200; latency_ms = 50; fail_rate = 0.0 } | ConvertTo-Json
try {
    Invoke-RestMethod -Method Post -Uri "$ReceiverBase/config" -ContentType "application/json" -Body $ReceiverCfg | Out-Null
} catch {
    Write-Warning "Could not post /config to mockreceiver (continuing with defaults): $($_.Exception.Message)"
}

# 3. Ensure a subscriber points at mockreceiver
Write-Host "[3/6] Ensuring subscriber exists for $EventType -> $SubscriberUrl ..."
$SubBody = @{
    name           = "chaos-receiver-$RunId"
    url            = $SubscriberUrl
    event_patterns = @($EventType)
    max_in_flight  = 16
    timeout_ms     = 5000
} | ConvertTo-Json
$Sub = Invoke-RestMethod -Method Post -Uri "$ApiBase/subscribers" -Headers $Headers -Body $SubBody
$SubscriberId = if ($Sub.id) { $Sub.id } elseif ($Sub.subscriber.id) { $Sub.subscriber.id } else { $null }
if (-not $SubscriberId) {
    Write-Error "Failed to read subscriber ID from response: $($Sub | ConvertTo-Json -Depth 5)"
    exit 1
}
Write-Host "Created subscriber: $SubscriberId"

# 4. Send N events, killing worker-1 mid-run with docker kill (SIGKILL)
$SentEventIds = [System.Collections.Generic.List[string]]::new()
$Killed = $false
Write-Host "[4/6] Sending $EventCount events..."
for ($i = 1; $i -le $EventCount; $i++) {
    $Body = @{
        event_type = $EventType
        payload    = @{
            run_id   = $RunId
            sequence = $i
        }
    } | ConvertTo-Json -Compress
    $ReqHeaders = @{
        Authorization     = "Bearer $JwtToken"
        "Content-Type"    = "application/json"
        "Idempotency-Key" = "$RunId-$i"
    }
    $Resp = Invoke-RestMethod -Method Post -Uri "$ApiBase/events" -Headers $ReqHeaders -Body $Body
    $EventId = if ($Resp.event_id) { $Resp.event_id } elseif ($Resp.id) { $Resp.id } else { "" }
    if ($EventId) {
        $SentEventIds.Add($EventId)
    }

    if (-not $Killed -and $i -eq $KillAtIndex) {
        Write-Host ">>> Executing: docker kill $WorkerContainer (at event #$i)"
        docker kill $WorkerContainer | Out-Null
        $Killed = $true
    }
}

Write-Host "Sent $($SentEventIds.Count) events (expected=$EventCount)."

# 5. Wait for worker-2 to finish all deliveries + lease recovery
Write-Host "[5/6] Waiting up to ${MaxWaitSeconds}s for worker-2 recovery and completion..."
$Deadline = (Get-Date).AddSeconds($MaxWaitSeconds)
$DeliveredRows = 0
$PendingOrInFlight = $EventCount

while ((Get-Date) -lt $Deadline) {
    $StatusSql = "SELECT status, COUNT(*) FROM deliveries WHERE subscriber_id = '$SubscriberId' GROUP BY status;"
    $StatusOut = docker exec $PostgresContainer psql -U $PgUser -d $PgDb -At -F "," -c $StatusSql 2>$null
    $Counts = @{ pending = 0; in_flight = 0; delivered = 0; dead = 0 }
    foreach ($line in $StatusOut) {
        if ($line -match "^([^,]+),(\d+)$") {
            $Counts[$matches[1]] = [int]$matches[2]
        }
    }
    $DeliveredRows = $Counts.delivered
    $PendingOrInFlight = $Counts.pending + $Counts.in_flight
    Write-Host ("  delivered={0} pending={1} in_flight={2} dead={3}" -f $Counts.delivered, $Counts.pending, $Counts.in_flight, $Counts.dead)

    if (($Counts.delivered + $Counts.dead) -ge $EventCount -and $PendingOrInFlight -eq 0) {
        break
    }
    Start-Sleep -Seconds 3
}

# 6. Query Postgres and mockreceiver /stats for honest duplicate & loss measurement
Write-Host "[6/6] Collecting delivery accuracy report..."

$DbDeliveredSql = "SELECT COUNT(*) FROM deliveries WHERE subscriber_id = '$SubscriberId' AND status = 'delivered';"
$DbUniqueDeliveredSql = "SELECT COUNT(DISTINCT event_id) FROM deliveries WHERE subscriber_id = '$SubscriberId' AND status = 'delivered';"
$DbDupDeliveriesSql = "SELECT COALESCE(SUM(cnt - 1), 0) FROM (SELECT event_id, COUNT(*) AS cnt FROM deliveries WHERE subscriber_id = '$SubscriberId' GROUP BY event_id HAVING COUNT(*) > 1) t;"
$DbAttemptTotalSql = "SELECT COUNT(*) FROM delivery_attempts da JOIN deliveries d ON d.id = da.delivery_id WHERE d.subscriber_id = '$SubscriberId';"
$DbExtraAttemptsSql = "SELECT COALESCE(SUM(GREATEST(attempt_count - 1, 0)), 0) FROM deliveries WHERE subscriber_id = '$SubscriberId';"
$DbDeadSql = "SELECT COUNT(*) FROM deliveries WHERE subscriber_id = '$SubscriberId' AND status = 'dead';"

$DeliveredRows = [int](docker exec $PostgresContainer psql -U $PgUser -d $PgDb -At -c $DbDeliveredSql).Trim()
$DbUniqueDelivered = [int](docker exec $PostgresContainer psql -U $PgUser -d $PgDb -At -c $DbUniqueDeliveredSql).Trim()
$DbDupDeliveries = [int](docker exec $PostgresContainer psql -U $PgUser -d $PgDb -At -c $DbDupDeliveriesSql).Trim()
$DbTotalAttempts = [int](docker exec $PostgresContainer psql -U $PgUser -d $PgDb -At -c $DbAttemptTotalSql).Trim()
$DbExtraAttempts = [int](docker exec $PostgresContainer psql -U $PgUser -d $PgDb -At -c $DbExtraAttemptsSql).Trim()
$DbDeadRows = [int](docker exec $PostgresContainer psql -U $PgUser -d $PgDb -At -c $DbDeadSql).Trim()
$LostEvents = $EventCount - $DbUniqueDelivered

$Stats = Invoke-RestMethod -Method Get -Uri "$ReceiverBase/stats"

# Support flexible JSON field naming from mockreceiver /stats
$ReceiverUnique = if ($null -ne $Stats.unique_events) {
    [int]$Stats.unique_events
} elseif ($null -ne $Stats.unique_event_ids) {
    [int]$Stats.unique_event_ids
} elseif ($null -ne $Stats.event_ids) {
    @($Stats.event_ids | Select-Object -Unique).Count
} else {
    -1
}

$ReceiverTotal = if ($null -ne $Stats.total_received) {
    [int]$Stats.total_received
} elseif ($null -ne $Stats.received) {
    [int]$Stats.received
} elseif ($null -ne $Stats.total_requests) {
    [int]$Stats.total_requests
} else {
    -1
}

$ReceiverDuplicates = if ($null -ne $Stats.duplicate_deliveries) {
    [int]$Stats.duplicate_deliveries
} elseif ($null -ne $Stats.duplicates) {
    [int]$Stats.duplicates
} elseif ($ReceiverTotal -ge 0 -and $ReceiverUnique -ge 0) {
    $ReceiverTotal - $ReceiverUnique
} else {
    -1
}

$Report = [ordered]@{
    run_id                        = $RunId
    subscriber_id                 = $SubscriberId
    worker_killed                 = $WorkerContainer
    expected_events               = $EventCount
    delivered_rows                = $DeliveredRows
    dead_rows                     = $DbDeadRows
    lost_events                   = $LostEvents
    db_duplicate_deliveries       = $DbDupDeliveries
    db_total_attempts             = $DbTotalAttempts
    db_extra_attempts             = $DbExtraAttempts
    receiver_total_received       = $ReceiverTotal
    receiver_unique_events        = $ReceiverUnique
    receiver_duplicate_deliveries = $ReceiverDuplicates
    raw_receiver_stats            = $Stats
}

Write-Host ""
Write-Host "=== CHAOS TEST REPORT ==="
$Report | ConvertTo-Json -Depth 6

# Cleanup: restart killed worker so stack returns healthy
Write-Host "Restarting $WorkerContainer..."
docker start $WorkerContainer | Out-Null

# Deactivate temporary chaos subscriber (DELETE returns 409 when deliveries exist due to FK constraint)
try {
    $DeactivateBody = @{ active = $false } | ConvertTo-Json -Compress
    Invoke-RestMethod -Method Put -Uri "$ApiBase/subscribers/$SubscriberId" -Headers $Headers -Body $DeactivateBody | Out-Null
    Write-Host "Deactivated chaos subscriber $SubscriberId."
} catch {
    Write-Warning "Could not deactivate chaos subscriber ${SubscriberId}: $($_.Exception.Message)"
}

if ($LostEvents -gt 0) {
    Write-Error "Chaos test detected $LostEvents lost event(s)!"
    exit 1
}
Write-Host "PASS: 0 lost events (at-least-once delivery verified; receiver_duplicate_deliveries=$ReceiverDuplicates)."
