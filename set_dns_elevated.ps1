$ErrorActionPreference = 'Continue'
$log = 'C:\Users\jvrcruz\Projects\Piracy\Unshackle\unshackle\dns_change_result.log'
$ts = Get-Date -Format 'yyyy-MM-dd HH:mm:ss'
"=== Elevated DNS change started: $ts ===" | Out-File -FilePath $log -Encoding utf8

# Method 1: CIM cmdlet
try {
    Set-DnsClientServerAddress -InterfaceAlias 'Wi-Fi' -ServerAddresses @('8.8.8.8','8.8.4.4') -ErrorAction Stop
    "SUCCESS via Set-DnsClientServerAddress (Wi-Fi -> 8.8.8.8, 8.8.4.4)" | Out-File -FilePath $log -Append -Encoding utf8
} catch {
    "Set-DnsClientServerAddress failed: $($_.Exception.Message) - falling back to netsh" | Out-File -FilePath $log -Append -Encoding utf8
    $o1 = (netsh interface ip set dns name='Wi-Fi' static 8.8.8.8) 2>&1
    $o2 = (netsh interface ip add dns name='Wi-Fi' 8.8.4.4 index=2) 2>&1
    "netsh set primary: $o1" | Out-File -FilePath $log -Append -Encoding utf8
    "netsh add secondary: $o2" | Out-File -FilePath $log -Append -Encoding utf8
}

# Verify the result
$dns = (Get-DnsClientServerAddress -InterfaceAlias 'Wi-Fi' -AddressFamily IPv4).ServerAddresses
"Wi-Fi DNS after change: $($dns -join ', ')" | Out-File -FilePath $log -Append -Encoding utf8

$ts2 = Get-Date -Format 'yyyy-MM-dd HH:mm:ss'
"=== Done: $ts2 ===" | Out-File -FilePath $log -Append -Encoding utf8