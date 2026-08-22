# PowerShell version of fifo_and_gdpr_test.sh - no jq, no bash, no WSL needed.
# Run from PowerShell (not Git Bash / cmd.exe):
#   cd tests
#   .\fifo_and_gdpr_test.ps1
#
# If you get "running scripts is disabled on this system", run once as admin:
#   Set-ExecutionPolicy -Scope CurrentUser RemoteSigned

$ErrorActionPreference = "Stop"

$UserSvc = "http://localhost:8081"
$ChatSvc = "http://localhost:8082"
$Pass = 0
$Fail = 0

function Log-Pass($msg) { Write-Host "  PASS: $msg" -ForegroundColor Green; $script:Pass++ }
function Log-Fail($msg) { Write-Host "  FAIL: $msg" -ForegroundColor Red; $script:Fail++ }

function New-RandomPhone {
    return "08" + (Get-Random -Minimum 100000000 -Maximum 999999999)
}

$suffix = [int](Get-Date -UFormat %s)
$UaUsername = "fifo_user_a_$suffix"
$UbUsername = "fifo_user_b_$suffix"

Write-Host "== Setup: register + login two users =="

try {
    $regA = Invoke-RestMethod -Method Post -Uri "$UserSvc/auth/register" -ContentType "application/json" -Body (@{
        name = "FIFO A"; username = $UaUsername; phone = (New-RandomPhone); password = "TestPass123"
    } | ConvertTo-Json)
    $regB = Invoke-RestMethod -Method Post -Uri "$UserSvc/auth/register" -ContentType "application/json" -Body (@{
        name = "FIFO B"; username = $UbUsername; phone = (New-RandomPhone); password = "TestPass123"
    } | ConvertTo-Json)
} catch {
    Write-Host "Setup failed - check user-service is running on $UserSvc" -ForegroundColor Red
    Write-Host $_.Exception.Message
    exit 1
}

$UserAId = $regA.id
$UserBId = $regB.id

$loginA = Invoke-RestMethod -Method Post -Uri "$UserSvc/auth/login" -ContentType "application/json" -Body (@{
    username = $UaUsername; password = "TestPass123"
} | ConvertTo-Json)
$TokenA = $loginA.accessToken

$loginB = Invoke-RestMethod -Method Post -Uri "$UserSvc/auth/login" -ContentType "application/json" -Body (@{
    username = $UbUsername; password = "TestPass123"
} | ConvertTo-Json)
$TokenB = $loginB.accessToken

Write-Host "  user A: $UserAId | user B: $UserBId"

# ---------------------------------------------------------------------------
Write-Host "`n== Test 1: FIFO ordering =="

$headersA = @{ Authorization = "Bearer $TokenA" }
$SentContents = @()
$N = 10
for ($i = 1; $i -le $N; $i++) {
    $body = @{ receiver_id = $UserBId; content = "fifo-test-msg-$i" } | ConvertTo-Json
    $resp = Invoke-RestMethod -Method Post -Uri "$ChatSvc/messages" -Headers $headersA -ContentType "application/json" -Body $body
    $SentContents += $resp.id
    if ($i -eq $N) { $LastMsgId = $resp.id }
    Start-Sleep -Milliseconds 50
}

$history = Invoke-RestMethod -Method Get -Uri "$ChatSvc/messages/history/$UserBId" -Headers $headersA
$returned = $history | Where-Object { $_.content -like "fifo-test-msg-*" } | Sort-Object created_at | ForEach-Object { $_.content }
$expected = 1..$N | ForEach-Object { "fifo-test-msg-$_" }

$mismatch = Compare-Object -ReferenceObject $expected -DifferenceObject $returned -SyncWindow 0
if ($null -eq $mismatch) {
    Log-Pass "FIFO order preserved across $N messages"
} else {
    Log-Fail "FIFO order mismatch. Expected: [$($expected -join ', ')] Got: [$($returned -join ', ')]"
}

# ---------------------------------------------------------------------------
Write-Host "`n== Test 2: GDPR message deletion =="

Invoke-RestMethod -Method Delete -Uri "$ChatSvc/messages/$LastMsgId" -Headers $headersA | Out-Null
$historyAfter = Invoke-RestMethod -Method Get -Uri "$ChatSvc/messages/history/$UserBId" -Headers $headersA
$stillPresent = $historyAfter | Where-Object { $_.id -eq $LastMsgId }

if (-not $stillPresent) {
    Log-Pass "Deleted message no longer appears in history (soft delete honored)"
} else {
    Log-Fail "Deleted message still appears in history"
}

# ---------------------------------------------------------------------------
Write-Host "`n== Test 3: GDPR account deletion =="

Invoke-RestMethod -Method Delete -Uri "$UserSvc/users/me" -Headers $headersA | Out-Null
try {
    Invoke-RestMethod -Method Get -Uri "$UserSvc/users/$UserAId" -Headers $headersA | Out-Null
    Log-Fail "Deleted account still retrievable (expected 404)"
} catch {
    if ($_.Exception.Response.StatusCode.value__ -eq 404) {
        Log-Pass "Deleted account no longer retrievable (404 as expected)"
    } else {
        Log-Fail "Unexpected status: $($_.Exception.Response.StatusCode.value__)"
    }
}

# ---------------------------------------------------------------------------
Write-Host "`n== Test 4: per-recipient message status (group read receipts fix) =="

$headersB = @{ Authorization = "Bearer $TokenB" }
$groupResp = Invoke-RestMethod -Method Post -Uri "$ChatSvc/groups" -Headers $headersB -ContentType "application/json" -Body (@{
    name = "fifo-test-group-$suffix"; members = @($UserAId)
} | ConvertTo-Json)
$GroupId = $groupResp.id

$gMsg = Invoke-RestMethod -Method Post -Uri "$ChatSvc/groups/$GroupId/messages" -Headers $headersB -ContentType "application/json" -Body (@{
    content = "group fifo/status test"
} | ConvertTo-Json)
$GMsgId = $gMsg.id

Start-Sleep -Milliseconds 500  # let the RabbitMQ consumer process delivery

# note: reuse token A even though the account was deleted in Test 3 - JWT is
# still valid until expiry since there's no server-side token revocation,
# so this still works to prove the per-recipient status mechanism
Invoke-RestMethod -Method Put -Uri "$ChatSvc/messages/$GMsgId/read" -Headers $headersA | Out-Null
$statusResp = Invoke-RestMethod -Method Get -Uri "$ChatSvc/messages/$GMsgId/status" -Headers $headersB
$aStatus = ($statusResp | Where-Object { $_.user_id -eq $UserAId }).status

if ($aStatus -eq "read") {
    Log-Pass "Per-recipient status correctly shows user A as 'read' without affecting other members"
} else {
    Log-Fail "Expected user A status 'read', got '$aStatus'"
}

# ---------------------------------------------------------------------------
Write-Host "`n================================"
Write-Host "RESULTS: $Pass passed, $Fail failed"
Write-Host "================================"

if ($Fail -eq 0) { exit 0 } else { exit 1 }
