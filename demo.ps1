<#
  Сценарии показа для Windows (PowerShell 5.1 и PowerShell 7).

  Запуск из папки проекта:
    powershell -ExecutionPolicy Bypass -File .\demo.ps1 success
  Сценарии: success, reject, alternative, duplicate, timeout, crash, manual, status <tripId>, reset
#>
param(
    [Parameter(Position = 0)][string]$Scenario = "help",
    [Parameter(Position = 1)][string]$TripId = ""
)

$ErrorActionPreference = "Stop"
[Console]::OutputEncoding = [System.Text.Encoding]::UTF8
$Api = "http://localhost:8000/api/v1"
$Final = @("CONFIRMED", "CANCELLED", "FAILED")

# HTTP-запрос с корректной кириллицей в обе стороны
function Invoke-Api([string]$Method, [string]$Path, [string]$Body = $null, [hashtable]$Headers = @{}) {
    $params = @{ Method = $Method; Uri = "$Api$Path"; Headers = $Headers; UseBasicParsing = $true }
    if ($Body) {
        $params.Body = [System.Text.Encoding]::UTF8.GetBytes($Body)
        $params.ContentType = "application/json; charset=utf-8"
    }
    try {
        $resp = Invoke-WebRequest @params
    } catch {
        Write-Host "Ошибка HTTP: $($_.Exception.Message)" -ForegroundColor Red
        if ($_.ErrorDetails.Message) { Write-Host $_.ErrorDetails.Message -ForegroundColor Red }
        throw
    }
    $text = [System.Text.Encoding]::UTF8.GetString($resp.RawContentStream.ToArray())
    return @{ Code = [int]$resp.StatusCode; Data = ($text | ConvertFrom-Json) }
}

function New-Trip([string]$File, [string]$Key) {
    $body = Get-Content -Raw -Encoding UTF8 $File
    $r = Invoke-Api POST "/trips" $body @{ "Idempotency-Key" = $Key }
    Write-Host ("POST /trips -> {0}, tripId={1}, duplicate={2}" -f $r.Code, $r.Data.tripId, $r.Data.duplicate) -ForegroundColor Cyan
    return $r.Data.tripId
}

function Set-Fault([string]$Supplier, [string]$Mode, [int]$Count = 1) {
    $body = @{ supplier = $Supplier; mode = $Mode; count = $Count } | ConvertTo-Json
    Invoke-Api POST "/demo/faults" $body | Out-Null
    Write-Host "Сбой включён: $Supplier = $Mode (count=$Count)" -ForegroundColor Yellow
}

function Reset-Faults { Invoke-Api POST "/demo/reset-faults" | Out-Null }

function Show-Trip([string]$Id) {
    $t = (Invoke-Api GET "/trips/$Id").Data
    $steps = ($t.steps | ForEach-Object { "{0}={1}" -f $_.type, $_.status }) -join "  "
    Write-Host ("[{0:HH:mm:ss}] {1,-15} {2}" -f (Get-Date), $t.status, $steps)
    return $t
}

function Wait-Trip([string]$Id, [int]$TimeoutSec = 90) {
    $deadline = (Get-Date).AddSeconds($TimeoutSec)
    do {
        $t = Show-Trip $Id
        if ($Final -contains $t.status) { break }
        Start-Sleep -Seconds 1
    } while ((Get-Date) -lt $deadline)
    Show-Events $Id
    return $t
}

function Show-Events([string]$Id) {
    Write-Host "`nТаймлайн:" -ForegroundColor Green
    foreach ($e in (Invoke-Api GET "/trips/$Id/events").Data) {
        $step = if ($e.step) { $e.step } else { "TRIP" }
        Write-Host ("  {0}  {1,-9} {2,-26} {3}" -f ([datetime]$e.at).ToLocalTime().ToString("HH:mm:ss"), $step, $e.event, $e.details)
    }
}

function Wait-Health {
    for ($i = 0; $i -lt 60; $i++) {
        try { Invoke-WebRequest -UseBasicParsing "http://localhost:8000/health" | Out-Null; return } catch { Start-Sleep 1 }
    }
    throw "Оркестратор не поднялся"
}

$stamp = Get-Date -Format "HHmmss"

switch ($Scenario) {
    "success" {
        Reset-Faults
        $id = New-Trip "examples\trip.json" "demo-success-$stamp"
        Wait-Trip $id | Out-Null
    }
    "reject" {
        Reset-Faults
        Set-Fault "HOTEL" "reject" -1
        $id = New-Trip "examples\trip-no-alternative.json" "demo-reject-$stamp"
        Wait-Trip $id | Out-Null
        Reset-Faults
    }
    "alternative" {
        Reset-Faults
        Set-Fault "HOTEL" "reject" 1
        $id = New-Trip "examples\trip.json" "demo-alt-$stamp"
        Wait-Trip $id | Out-Null
    }
    "duplicate" {
        Reset-Faults
        $key = "demo-dup-$stamp"
        $id1 = New-Trip "examples\trip.json" $key
        $id2 = New-Trip "examples\trip.json" $key
        Write-Host ("Тот же tripId: {0}" -f ($id1 -eq $id2)) -ForegroundColor Green
        Wait-Trip $id1 | Out-Null
        $n = @((Invoke-Api GET "/trips?limit=100").Data | Where-Object { $_.idempotencyKey -eq $key }).Count
        Write-Host "Заказов с ключом ${key}: $n" -ForegroundColor Green
        $res = (Invoke-Api GET "/demo/supplier-reservations").Data
        foreach ($kind in "flight", "hotel", "insurance", "transfer") {
            $cnt = @($res.$kind.items | Where-Object { $_.tripId -eq $id1 }).Count
            Write-Host "  броней у поставщика ${kind}: $cnt"
        }
    }
    "timeout" {
        Reset-Faults
        Set-Fault "INSURANCE" "timeout" 1
        $id = New-Trip "examples\trip.json" "demo-timeout-$stamp"
        Wait-Trip $id | Out-Null
    }
    "crash" {
        Reset-Faults
        Set-Fault "TRANSFER" "slow" 1
        $id = New-Trip "examples\trip.json" "demo-crash-$stamp"
        Start-Sleep -Seconds 3
        Show-Trip $id | Out-Null
        Write-Host "`n>>> Роняем воркер саги: docker compose kill worker" -ForegroundColor Red
        # cmd склеивает stderr docker со stdout, иначе PowerShell 5.1 рисует его как красную ошибку
        cmd /c "docker compose kill worker 2>&1" | Out-Host
        Write-Host "API продолжает отвечать, заказ стоит на месте:" -ForegroundColor Yellow
        for ($i = 0; $i -lt 3; $i++) { Show-Trip $id | Out-Null; Start-Sleep -Seconds 1 }
        Write-Host ">>> Поднимаем снова: docker compose start worker`n" -ForegroundColor Red
        cmd /c "docker compose start worker 2>&1" | Out-Host
        Wait-Trip $id | Out-Null
    }
    "manual" {
        Reset-Faults
        Set-Fault "HOTEL" "reject" -1
        Set-Fault "FLIGHT" "cancel_error" -1
        $id = New-Trip "examples\trip-no-alternative.json" "demo-manual-$stamp"
        Wait-Trip $id | Out-Null
        Write-Host "`n>>> Поставщик авиабилетов снова работает. Ручной разбор: POST /trips/$id/retry-compensation`n" -ForegroundColor Red
        Reset-Faults
        Invoke-Api POST "/trips/$id/retry-compensation" | Out-Null
        Wait-Trip $id | Out-Null
    }
    "status" {
        if (-not $TripId) { throw "Укажите tripId: .\demo.ps1 status <tripId>" }
        Show-Trip $TripId | Out-Null
        Show-Events $TripId
    }
    "reset" { Reset-Faults; Write-Host "Сбои выключены" }
    default {
        Write-Host "Использование: powershell -ExecutionPolicy Bypass -File .\demo.ps1 <сценарий>"
        Write-Host "  success      1. успешный заказ"
        Write-Host "  reject       2. отказ гостиницы без замены -> компенсация"
        Write-Host "  alternative  2b. отказ гостиницы -> замена -> CONFIRMED"
        Write-Host "  duplicate    3. повторный запрос не создаёт второй заказ"
        Write-Host "  timeout      4. таймаут страховки без дубля брони"
        Write-Host "  crash        5. падение оркестратора посреди процесса"
        Write-Host "  manual       6. отмена не удалась -> FAILED -> ручной повтор компенсации"
        Write-Host "  status <id>  статус и таймлайн заказа"
        Write-Host "  reset        выключить все сбои"
    }
}
