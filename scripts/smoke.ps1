param(
    [string]$BaseUrl = "http://localhost:8080",
    [string]$WebhookSecret = "whsec_aiopen_r2_test"
)
$ErrorActionPreference = "Stop"
$ProgressPreference = "SilentlyContinue"
$BaseUrl = $BaseUrl.TrimEnd("/")

function Invoke-Api {
    param(
        [string]$Method,
        [string]$Path,
        [string]$Token = "",
        [string]$Body = "",
        [hashtable]$Headers = @{}
    )
    $hdrs = @{}
    foreach ($k in $Headers.Keys) { $hdrs[$k] = $Headers[$k] }
    if ($Token) { $hdrs["Authorization"] = "Bearer $Token" }
    $params = @{
        Uri = "$BaseUrl$Path"
        Method = $Method
        Headers = $hdrs
        UseBasicParsing = $true
    }
    if ($Body -ne "") {
        $params["Body"] = [System.Text.Encoding]::UTF8.GetBytes($Body)
        $params["ContentType"] = "application/json; charset=utf-8"
    }
    try {
        $resp = Invoke-WebRequest @params
        return @{ Status = [int]$resp.StatusCode; Body = $resp.Content }
    } catch {
        $wresp = $_.Exception.Response
        if ($null -eq $wresp) { throw }
        $reader = New-Object System.IO.StreamReader($wresp.GetResponseStream())
        $txt = $reader.ReadToEnd()
        return @{ Status = [int]$wresp.StatusCode; Body = $txt }
    }
}

function Sign-Webhook {
    param([string]$RawBody)
    $ts = [DateTimeOffset]::UtcNow.ToUnixTimeSeconds()
    $payload = "$ts.$RawBody"
    $hmac = New-Object System.Security.Cryptography.HMACSHA256
    $hmac.Key = [System.Text.Encoding]::UTF8.GetBytes($WebhookSecret)
    $sigBytes = $hmac.ComputeHash([System.Text.Encoding]::UTF8.GetBytes($payload))
    $hex = ($sigBytes | ForEach-Object { $_.ToString("x2") }) -join ""
    return "t=$ts,v1=$hex"
}

Write-Host "[smoke] 1. Checking /readyz, /docs, /openapi.json"
$r = Invoke-Api GET "/readyz"; if ($r.Status -ne 200) { throw "readyz failed: $($r.Status) $($r.Body)" }
$r = Invoke-Api GET "/docs"; if ($r.Status -ne 200) { throw "docs failed: $($r.Status)" }
$r = Invoke-Api GET "/openapi.json"; if ($r.Status -ne 200) { throw "openapi failed: $($r.Status)" }

Write-Host "[smoke] 2. Seeding 2 riders, 1 restaurant, 1 customer"
# Use a slight random offset per run so leftover orders from earlier runs never interfere.
$rand = New-Object System.Random
$baseLat = [Math]::Round(12.5 + $rand.NextDouble() * 1.5, 4)
$baseLng = [Math]::Round(79.5 + $rand.NextDouble() * 1.5, 4)
$r1Lat = [Math]::Round($baseLat + 0.0001, 4); $r1Lng = [Math]::Round($baseLng + 0.0001, 4)
$r2Lat = [Math]::Round($baseLat + 0.0120, 4); $r2Lng = [Math]::Round($baseLng + 0.0140, 4)
$dropLat = [Math]::Round($baseLat + 0.0080, 4); $dropLng = [Math]::Round($baseLng + 0.0090, 4)

$actorsResp = Invoke-Api POST "/api/eval/actors" "" "{`"riders`":2,`"restaurants`":1,`"customers`":1,`"near`":{`"lat`":$baseLat,`"lng`":$baseLng},`"rider_capacity`":2}"
if ($actorsResp.Status -ne 201) { throw "seed failed: $($actorsResp.Status) $($actorsResp.Body)" }
$actors = $actorsResp.Body | ConvertFrom-Json
$r1 = $actors.riders[0]; $r2 = $actors.riders[1]
$rest = $actors.restaurants[0]; $cust = $actors.customers[0]

$p1 = Invoke-Api POST "/api/riders/$($r1.id)/location" $r1.token "{`"lat`":$r1Lat,`"lng`":$r1Lng,`"seq`":1}"
if ($p1.Status -ne 200) { throw "r1 ping failed: $($p1.Status) $($p1.Body)" }
$p2 = Invoke-Api POST "/api/riders/$($r2.id)/location" $r2.token "{`"lat`":$r2Lat,`"lng`":$r2Lng,`"seq`":1}"
if ($p2.Status -ne 200) { throw "r2 ping failed: $($p2.Status) $($p2.Body)" }

$idem = "smoke-ps-" + [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()
$orderJson = "{`"restaurant_id`":`"$($rest.id)`",`"items`":[{`"name`":`"Meal`",`"quantity`":1,`"price`":250}],`"total`":250,`"dropoff`":{`"lat`":$dropLat,`"lng`":$dropLng}}"
$c1 = Invoke-Api POST "/api/orders" $cust.token $orderJson @{ "Idempotency-Key" = $idem }
$c2 = Invoke-Api POST "/api/orders" $cust.token $orderJson @{ "Idempotency-Key" = $idem }
if ($c1.Status -ne 201 -or $c2.Status -ne 201) { throw "create failed: $($c1.Status)/$($c2.Status)" }
$o1 = $c1.Body | ConvertFrom-Json; $o2 = $c2.Body | ConvertFrom-Json
if ($o1.id -ne $o2.id) { throw "idempotency mismatch: $($o1.id) vs $($o2.id)" }
$oid = $o1.id
Write-Host "[smoke] Order created idempotently: $oid"

$unpaid = Invoke-Api POST "/api/orders/$oid/status" $rest.token '{"status":"ACCEPTED"}'
if ($unpaid.Status -ne 409) { throw "expected 409 unpaid accept, got $($unpaid.Status)" }

$payBody = "{`"id`":`"evt-$oid`",`"type`":`"payment.succeeded`",`"data`":{`"order_id`":`"$oid`",`"amount`":250}}"
$forged = Invoke-Api POST "/api/payments/webhook" "" $payBody @{ "X-Signature" = ("t=1700000000,v1=" + ("0"*64)) }
if ($forged.Status -ne 401) { throw "expected 401 forged webhook, got $($forged.Status)" }

$payOk = Invoke-Api POST "/api/payments/webhook" "" $payBody @{ "X-Signature" = (Sign-Webhook $payBody) }
if ($payOk.Status -ne 200) { throw "valid webhook failed: $($payOk.Status) $($payOk.Body)" }
$payDup = Invoke-Api POST "/api/payments/webhook" "" $payBody @{ "X-Signature" = (Sign-Webhook $payBody) }
if ($payDup.Status -ne 409) { throw "expected 409 replay webhook, got $($payDup.Status)" }

$accOrd = Invoke-Api POST "/api/orders/$oid/status" $rest.token '{"status":"ACCEPTED"}'
if ($accOrd.Status -ne 200) { throw "ACCEPTED failed: $($accOrd.Status) $($accOrd.Body)" }
$rdyOrd = Invoke-Api POST "/api/orders/$oid/status" $rest.token '{"status":"READY"}'
if ($rdyOrd.Status -ne 200) { throw "READY failed: $($rdyOrd.Status) $($rdyOrd.Body)" }

$offer1 = $null
for ($i = 0; $i -lt 30; $i++) {
    $res = Invoke-Api GET "/api/riders/$($r1.id)/offers" $r1.token
    $match = ($res.Body | ConvertFrom-Json).offers | Where-Object { $_.order_id -eq $oid } | Select-Object -First 1
    if ($null -ne $match) { $offer1 = $match; break }
    Start-Sleep -Milliseconds 200
}
if ($null -eq $offer1) { throw "nearest rider did not receive offer for $oid" }
Write-Host "[smoke] Nearest rider $($r1.id) received $($offer1.offer_id); waiting 31.5s for real timeout..."
Start-Sleep -Milliseconds 31500

$offer2 = $null
for ($i = 0; $i -lt 25; $i++) {
    $res = Invoke-Api GET "/api/riders/$($r2.id)/offers" $r2.token
    $match = ($res.Body | ConvertFrom-Json).offers | Where-Object { $_.order_id -eq $oid } | Select-Object -First 1
    if ($null -ne $match) { $offer2 = $match; break }
    Start-Sleep -Milliseconds 200
}
if ($null -eq $offer2) { throw "second rider did not receive cascaded offer for $oid" }

$late = Invoke-Api POST "/api/riders/$($r1.id)/offers/$($offer1.offer_id)/accept" $r1.token
if ($late.Status -ne 409) { throw "late accept must fail 409, got $($late.Status)" }

$acc2 = Invoke-Api POST "/api/riders/$($r2.id)/offers/$($offer2.offer_id)/accept" $r2.token
if ($acc2.Status -ne 200) { throw "second rider accept failed: $($acc2.Status) $($acc2.Body)" }

$sup1 = Invoke-Api POST "/api/support/ask" $cust.token "{`"order_id`":`"$oid`",`"question`":`"Where is my order?`"}"
$sup2 = Invoke-Api POST "/api/support/ask" $cust.token "{`"order_id`":`"$oid`",`"question`":`"Why is it late?`"}"
if ($sup1.Status -ne 200 -or $sup2.Status -ne 200) { throw "support failed: $($sup1.Status)/$($sup2.Status)" }
Write-Host "[smoke] Support 1: $((($sup1.Body | ConvertFrom-Json).answer))"
Write-Host "[smoke] Support 2: $((($sup2.Body | ConvertFrom-Json).answer))"

$pk = Invoke-Api POST "/api/orders/$oid/status" $r2.token '{"status":"PICKED_UP"}'
if ($pk.Status -ne 200) { throw "PICKED_UP failed: $($pk.Status) $($pk.Body)" }
$dl = Invoke-Api POST "/api/orders/$oid/status" $r2.token '{"status":"DELIVERED"}'
if ($dl.Status -ne 200) { throw "DELIVERED failed: $($dl.Status) $($dl.Body)" }
$illegal = Invoke-Api POST "/api/orders/$oid/status" $r2.token '{"status":"PICKED_UP"}'
if ($illegal.Status -ne 409) { throw "terminal transition must fail 409, got $($illegal.Status)" }
Write-Host "[smoke] PASSED complete end-to-end smoke sequence"
