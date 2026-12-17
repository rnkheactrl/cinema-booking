param([int]$Step = 0, [switch]$Auto)
$ErrorActionPreference = 'Continue'
[Console]::OutputEncoding = [Text.Encoding]::UTF8
Set-Location $PSScriptRoot
$API = 'http://localhost:9000/api'
$run = Get-Random -Maximum 999999

function Say($t) { Write-Host "  $t" -ForegroundColor DarkGray }
function Cmd($t) { Write-Host "  > $t" -ForegroundColor Yellow }
function Title($t) { Write-Host "`n$('=' * 88)`n  $t`n$('=' * 88)" -ForegroundColor Magenta }
function Tool { docker compose run --rm tools @args 2>$null }
function Dc { docker compose @args 2>$null | Out-Null }
function Get-Free($show, $n) {
    $free = @((Invoke-RestMethod "$API/booking/showtimes/$show/seats") | Where-Object status -eq 'AVAILABLE')
    @($free | Select-Object -First $n | ForEach-Object seat_code)
}
function New-Booking($name, $show, $seats, $key = [guid]::NewGuid().ToString()) {
    $body = @{ customer_name = $name; customer_email = "$name$run@example.com"; showtime_id = $show; seats = @($seats) } | ConvertTo-Json
    try {
        $r = Invoke-RestMethod -Method Post "$API/booking/bookings" -ContentType 'application/json' -Headers @{ 'Idempotency-Key' = $key } -Body $body -TimeoutSec 20
        Write-Host "  202 $name -> $($r.booking_id) $($r.status), шард $($r.shard), места $($seats -join ','), $($r.amount) KZT, repeated=$($r.repeated)" -ForegroundColor Green
        return $r
    } catch {
        $code = if ($_.Exception.Response) { [int]$_.Exception.Response.StatusCode } else { 'нет ответа' }
        Write-Host "  $code $name -> $($_.ErrorDetails.Message)" -ForegroundColor Red
    }
}
function Show-Booking($b) {
    $r = Invoke-RestMethod "$API/booking/bookings/$($b.booking_id)" -Headers @{ 'X-Read-Token' = $b.read_token }
    Write-Host "  $($r.id): $($r.status) $($r.cancel_reason)  (прочитано с $($r.read_from))" -ForegroundColor Cyan
}
function Show-Wallet($name) {
    try { Write-Host "  кошелёк ${name}: $((Invoke-RestMethod "$API/payment/accounts/$name$run@example.com").balance) KZT" -ForegroundColor Cyan } catch { Say "кошелька $name ещё нет" }
}
function Show-Cluster {
    foreach ($s in (Invoke-RestMethod "$API/booking/cluster").shards) {
        Write-Host "  шард $($s.shard): primary=$($s.primary)  replica=$($s.replicas.name) $($s.replicas.state)  ждут в outbox=$($s.outbox_waiting)" -ForegroundColor Cyan
    }
}
function Get-Primary($i) { (Invoke-RestMethod "$API/booking/cluster").shards[$i].primary }

$steps = @(
    @{ t = '1. Успешная бронь: PENDING -> CONFIRMED, билет в MongoDB, деньги в кошельке'; f = {
        $b = New-Booking 'aruzhan' 1 (Get-Free 1 2)
        Start-Sleep 2; Show-Booking $b; Show-Wallet 'aruzhan'
        Cmd "GET /api/ticket/tickets/$($b.booking_id)"
        Invoke-RestMethod "$API/ticket/tickets/$($b.booking_id)" | ConvertTo-Json -Depth 5 } },
    @{ t = '2. Идемпотентность и занятое место'; f = {
        $seat = Get-Free 1 1; $key = [guid]::NewGuid().ToString()
        Say 'Один и тот же запрос дважды с одним Idempotency-Key: бронь одна'
        [void](New-Booking 'timur' 1 $seat $key); [void](New-Booking 'timur' 1 $seat $key)
        Say 'Другой покупатель хочет то же место'
        [void](New-Booking 'dana' 1 $seat) } },
    @{ t = '3. Компенсация в саге: денег не хватает -> места снова свободны'; f = {
        $seats = Get-Free 3 6
        $b = New-Booking 'madina' 3 $seats
        Start-Sleep 2; Show-Booking $b
        Say "статусы мест: $(((Invoke-RestMethod "$API/booking/showtimes/3/seats") | Where-Object { $seats -contains $_.seat_code } | ForEach-Object status) -join ', ')" } },
    @{ t = '4. Изоляция транзакций: write skew вживую'; f = { Tool python -m tools.isolation_demo } },
    @{ t = '5. Шарды и репликация'; f = {
        Show-Cluster
        Say 'Сеансы распределены по шардам, у каждого шарда свои строки:'
        foreach ($i in 0, 1) { $n = Get-Primary $i; Cmd "${n}: SELECT id FROM showtimes"
            docker compose exec -T $n psql -U booking -d booking_db -tAc "SELECT string_agg(id::text, ', ' ORDER BY id) FROM showtimes" }
        Say 'Реплика только для чтения:'
        $r = (Invoke-RestMethod "$API/booking/cluster").shards[0].replicas.name
        Cmd "${r}: DELETE FROM bookings"; docker compose exec -T $r psql -U booking -d booking_db -c 'DELETE FROM bookings' 2>&1 | ForEach-Object { "  $_" } } },
    @{ t = '6. Формат событий: Avro в Kafka'; f = { Tool python -m tools.peek booking-events 2 } },
    @{ t = '7. Падает один брокер Kafka из трёх'; f = {
        Cmd 'docker compose kill kafka-2'; Dc kill kafka-2; Start-Sleep 8
        docker compose exec -T kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:9092 --describe --topic booking-events | Select-Object -Skip 1
        Say 'Лидеры партиций переехали, Isr = 2 реплики. Бронь проходит:'
        $b = New-Booking 'yerlan' 9 (Get-Free 9 1); Start-Sleep 4; Show-Booking $b
        Dc start kafka-2 } },
    @{ t = '8. Лежит payment: бронь ждёт, истекает, потом деньги возвращаются'; f = {
        Dc stop payment
        $b = New-Booking 'saule' 9 (Get-Free 9 1); Show-Booking $b
        Say 'Событие лежит в Kafka. Ждём 65 секунд, пока истечёт удержание места (HOLD_TTL_SEC=60)'
        Start-Sleep 65; Show-Booking $b
        Say 'Запускаем payment: он прочитает BookingCreated (спишет деньги), затем BookingCancelled (вернёт их)'
        Dc start payment
        for ($i = 0; $i -lt 30; $i++) {
            Start-Sleep 2
            try { if ((Invoke-RestMethod "$API/payment/accounts/saule$run@example.com").ledger.kind -contains 'REFUND') { break } } catch { } }
        Show-Wallet 'saule'
        (Invoke-RestMethod "$API/payment/accounts/saule$run@example.com").ledger | Format-Table kind, amount, created_at | Out-Host } },
    @{ t = '9. Падает primary шарда: переключение на реплику'; f = {
        $old = Get-Primary 0; $new = if ($old -eq 'shard0-a') { 'shard0-b' } else { 'shard0-a' }
        Cmd "docker compose kill $old"; Dc kill $old; Start-Sleep 2
        Say 'Запись в шард 0 недоступна, шард 1 работает:'
        [void](New-Booking 'nurlan' 9 'T1'); [void](New-Booking 'kamila' 10 (Get-Free 10 1))
        Cmd "${new}: SELECT pg_promote()"; docker compose exec -T $new psql -U booking -d booking_db -tAc 'SELECT pg_promote()' | Out-Null
        Start-Sleep 6; $b = New-Booking 'nurlan' 9 (Get-Free 9 1)
        Say "Старый primary возвращается уже репликой:"; Dc start $old
        for ($i = 0; $i -lt 30 -and -not (Invoke-RestMethod "$API/booking/cluster").shards[0].replicas; $i++) { Start-Sleep 2 }
        Show-Cluster } },
    @{ t = '10. Аналитика пересобирается из журнала событий'; f = {
        Invoke-RestMethod "$API/analytics/sales" | Format-Table | Out-Host
        Say 'Удаляем данные, сдвигаем consumer group analytics в начало топика'
        Dc stop analytics
        docker compose exec -T analytics-db psql -U analytics -d analytics_db -qc 'TRUNCATE events, sales_by_movie'
        for ($i = 0; $i -lt 10; $i++) {
            $o = docker compose exec -T kafka-1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka-1:9092 --group analytics --topic booking-events --reset-offsets --to-earliest --execute 2>&1
            if ("$o" -notmatch 'Error') { break }; Start-Sleep 3 }
        Dc start analytics; Start-Sleep 15
        Invoke-RestMethod "$API/analytics/sales" | Format-Table | Out-Host } },
    @{ t = '11. Нагрузка'; f = { Tool python -m tools.loadtest 4000 60 } },
    @{ t = '12. Все базы согласованы'; f = { Tool python -m tools.check } }
)
for ($i = 1; $i -le $steps.Count; $i++) {
    if ($Step -and $i -ne $Step) { continue }
    Title $steps[$i - 1].t
    & $steps[$i - 1].f
    if (-not $Auto -and -not $Step -and $i -lt $steps.Count) { [void](Read-Host "`n  [Enter] - дальше") }
}
