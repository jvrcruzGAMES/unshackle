$ErrorActionPreference = 'SilentlyContinue'
$hosts = @(
    'play-edge.itunes.apple.com',
    'hls.itunes.apple.com',
    'itunes.apple.com',
    'tv.apple.com'
)
Write-Output "=== Current adapter DNS ==="
Get-DnsClientServerAddress -AddressFamily IPv4 | Where-Object { $_.ServerAddresses } | ForEach-Object {
    Write-Output ("  {0}: {1}" -f $_.InterfaceAlias, ($_.ServerAddresses -join ', '))
}
Write-Output ""
Write-Output "=== Resolve Apple hosts (3 tries each) ==="
foreach ($h in $hosts) {
    $ok = $false
    for ($i = 1; $i -le 3; $i++) {
        try {
            $r = Resolve-DnsName $h -ErrorAction Stop
            $ip = ($r | Where-Object { $_.IPAddress } | Select-Object -First 1 -ExpandProperty IPAddress)
            if ($ip) {
                Write-Output ("  {0} -> {1} (try {2})" -f $h, $ip, $i)
                $ok = $true
                break
            } else {
                Write-Output ("  {0} -> resolved no A record (try {1})" -f $h, $i)
                $ok = $true
                break
            }
        } catch {
            Write-Output ("  {0} -> FAIL try {1}: {2}" -f $h, $i, $_.Exception.Message)
        }
        Start-Sleep -Milliseconds 400
    }
    if (-not $ok) { Write-Output ("  {0} -> ALL TRIES FAILED" -f $h) }
}
