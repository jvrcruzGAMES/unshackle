$ErrorActionPreference = 'Stop'
$login = curl.exe -s -X POST 'https://tela.jvrcruz.games/v1/auth/login' -H 'Content-Type: application/json' --data '@tela_login_body.json'
$token = ($login | ConvertFrom-Json).token
Write-Output ('[auth] token=' + $token)

$jobs = @('48fd83f8-433a-4dd6-9ce4-daf7fa3af727','ef2999da-08b4-473b-bb90-c15c352958a5')
foreach ($j in $jobs) {
    $r = curl.exe -s ('https://tela.jvrcruz.games/v1/admin/jobs/' + $j) -H ('Authorization: Bearer ' + $token) -H ('Cookie: tela_session=' + $token)
    $o = $r | ConvertFrom-Json
    Write-Output ('[job] ' + $j + ' -> status=' + $o.status + ' progress=' + $o.progress + ' result=' + ($o.result_json | ConvertTo-Json -Compress))
}