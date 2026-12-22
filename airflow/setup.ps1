$ErrorActionPreference = 'Stop'
Set-Location -LiteralPath $PSScriptRoot
if (!(Test-Path '..\zomato\dbt_project.yml')) { throw 'Keep airflow beside the zomato dbt folder.' }
if (!(Test-Path '.env')) {
    $rng = [System.Security.Cryptography.RandomNumberGenerator]::Create()
    function New-ZomatoKey {
        $bytes = New-Object byte[] 32
        $rng.GetBytes($bytes)
        return [Convert]::ToBase64String($bytes).Replace('+','-').Replace('/','_')
    }
    @(
        "FERNET_KEY=$(New-ZomatoKey)"
        "JWT_SECRET=$(New-ZomatoKey)"
        "API_SECRET=$(New-ZomatoKey)"
        "PG_PASSWORD=$((New-ZomatoKey).TrimEnd('='))"
        "ADMIN_PASSWORD=$((New-ZomatoKey).TrimEnd('='))"
    ) | Set-Content -LiteralPath '.env' -Encoding Ascii
    $rng.Dispose()
}
if (!(Test-Path 'zomato_local.json')) {
    Copy-Item 'config.example.json' 'zomato_local.json'
}
Write-Host 'Keep .env and zomato_local.json private.'
