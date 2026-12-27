$base = 'C:\Users\jvrcruz\Projects\Piracy\Unshackle\unshackle'
$temp = Join-Path $base 'temp'
$pattern = 'snoopy|summer musical|12 days'

$loose = Get-ChildItem $temp -File -Filter 'Subtitle_*.vtt' -ErrorAction SilentlyContinue
$deleted = 0
$freed = 0
$kept = 0
foreach ($f in $loose) {
    $c = Get-Content $f.FullName -Raw -ErrorAction SilentlyContinue
    if ($c -and ($c -match $pattern)) {
        $freed += $f.Length
        Remove-Item $f.FullName -Force -ErrorAction SilentlyContinue
        if (-not (Test-Path $f.FullName)) { $deleted++ }
    } else {
        $kept++
    }
}
Write-Output ('[subtitle-cleanup] deleted=' + $deleted + ' kept=' + $kept + ' freed_bytes=' + $freed)

Write-Output ''
Write-Output '=== VERIFY: MKV folders gone ==='
foreach ($t in @('Snoopy Presents A Summer Musical (2025)','Snoopy Presents 12 Days of Snoopy (2026)')) {
    $p = Join-Path (Join-Path $base 'downloads') $t
    if (Test-Path $p) { Write-Output ('STILL EXISTS: ' + $t) } else { Write-Output ('DELETED OK: ' + $t) }
}
Write-Output ''
Write-Output '=== VERIFY: no snoopy-title loose subtitles remain ==='
$remain = Get-ChildItem $temp -File -Filter 'Subtitle_*.vtt' -ErrorAction SilentlyContinue | Where-Object {
    $c = Get-Content $_.FullName -Raw -ErrorAction SilentlyContinue
    $c -and ($c -match $pattern)
}
Write-Output ('remaining snoopy-matched loose subtitles = ' + @($remain).Count)
Write-Output ''
Write-Output '=== Z: disk after cleanup ==='
$z = Get-PSDrive Z
Write-Output ('Z free = ' + [math]::Round($z.Free/1GB,2) + ' GB')