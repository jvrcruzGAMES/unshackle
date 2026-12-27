$ErrorActionPreference = 'Continue'

Write-Output "=== Current DNS on all IPv4 interfaces (BEFORE) ==="
Get-DnsClientServerAddress -AddressFamily IPv4 |
    Where-Object { $_.ServerAddresses } |
    Select-Object InterfaceAlias, @{N='Servers';E={$_.ServerAddresses -join ', '}} |
    Format-Table -AutoSize | Out-String -Width 200

Write-Output "=== Flushing DNS resolver cache ==="
try { Clear-DnsClientCache; Write-Output "DNS cache flushed." }
catch { Write-Output ("Cache flush note: {0}" -f $_.Exception.Message) }

Write-Output "=== Setting Wi-Fi DNS to 8.8.8.8, 8.8.4.4 (Google) ==="
try {
    Set-DnsClientServerAddress -InterfaceAlias 'Wi-Fi' -ServerAddresses @('8.8.8.8','8.8.4.4') -ErrorAction Stop
    Write-Output "OK: DNS set on Wi-Fi."
} catch {
    Write-Output ("FAILED to set DNS on Wi-Fi: {0}" -f $_.Exception.Message)
}

Write-Output "=== DNS on Wi-Fi (AFTER) ==="
Get-DnsClientServerAddress -InterfaceAlias 'Wi-Fi' -AddressFamily IPv4 |
    Select-Object InterfaceAlias, @{N='Servers';E={$_.ServerAddresses -join ', '}} |
    Format-Table -AutoSize | Out-String -Width 200

Write-Output "=== Verify: resolve Apple hosts via new resolver ==="
$hosts = @('itunes.apple.com','hls.itunes.apple.com','play-edge.itunes.apple.com','tv.apple.com')
foreach ($h in $hosts) {
    try {
        $r = Resolve-DnsName -Name $h -ErrorAction Stop -Server 8.8.8.8
        $ips = ($r | Where-Object { $_.IPAddress } | Select-Object -First 2 -ExpandProperty IPAddress)
        if ($ips) { Write-Output ("{0} -> {1}" -f $h, ($ips -join ', ')) }
        else { Write-Output ("{0} -> resolved (no A record)" -f $h) }
    } catch {
        Write-Output ("{0} -> RESOLVE FAILED: {1}" -f $h, $_.Exception.Message)
    }
}