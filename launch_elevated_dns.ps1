$ErrorActionPreference = 'Continue'
$log = 'C:\Users\jvrcruz\Projects\Piracy\Unshackle\unshackle\dns_change_result.log'
if (Test-Path $log) { Remove-Item $log -Force }

# Launch the elevated DNS script (triggers a UAC prompt)
try {
    Start-Process powershell -Verb RunAs -ArgumentList '-NoProfile','-ExecutionPolicy','Bypass','-File','C:\Users\jvrcruz\Projects\Piracy\Unshackle\unshackle\set_dns_elevated.ps1' -ErrorAction Stop
    Write-Output "Elevated process launched (a UAC prompt may have appeared)."
} catch {
    Write-Output ("Launch failed: {0}" -f $_.Exception.Message)
}

# Wait for the elevated script to write its result log (up to 60s)
$deadline = (Get-Date).AddSeconds(60)
while (-not (Test-Path $log) -and (Get-Date) -lt $deadline) { Start-Sleep -Seconds 2 }
Start-Sleep -Seconds 2
if (Test-Path $log) {
    Write-Output "=== DNS change result ==="
    Get-Content $log
} else {
    Write-Output "RESULT LOG NOT FOUND within 60s - the elevated process may not have run (UAC denied or not shown)."
}