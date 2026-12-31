param([string]$EvidenceDir = 'artifacts/step12-fixture')

$fixtureDatabase = 'electricity_step12_fixture'
$fixtureUser = 'step12_fixture'
$fixtureName = 'electricity-step12-fixture-' + [Guid]::NewGuid().ToString('N').Substring(0, 12)
$previousPostgresPassword = $env:POSTGRES_PASSWORD
$previousDbtPassword = $env:DBT_ENV_SECRET_PGPASSWORD
$fixtureContainer = $null
$composeJson = docker compose config --format json
if ($LASTEXITCODE -ne 0) { throw 'Could not resolve the Compose configuration' }
$fixtureNetwork = ($composeJson -join "`n" | ConvertFrom-Json).networks.pipeline.name
if (-not $fixtureNetwork) { throw 'The Compose pipeline network is missing' }

function Save-Result($lines, $exitCode, $label) {
    $lines | Out-File -Encoding utf8 (Join-Path $EvidenceDir "$label.log")
    $lines | Select-Object -Last 12 | Write-Host
    if ($exitCode -ne 0) { throw "$label exited with code $exitCode" }
}

New-Item -ItemType Directory -Path $EvidenceDir -Force | Out-Null
try {
    $env:POSTGRES_PASSWORD = [Guid]::NewGuid().ToString('N')
    $env:DBT_ENV_SECRET_PGPASSWORD = $env:POSTGRES_PASSWORD
    $fixtureContainer = docker run --rm -d --name $fixtureName --network $fixtureNetwork `
        -e "POSTGRES_DB=$fixtureDatabase" -e "POSTGRES_USER=$fixtureUser" -e POSTGRES_PASSWORD postgres:18.6
    if ($LASTEXITCODE -ne 0 -or $fixtureContainer -notmatch '^[a-f0-9]{64}$') {
        throw 'Could not start the isolated PostgreSQL fixture container'
    }

    $ready = $false
    foreach ($attempt in 1..30) {
        docker exec $fixtureContainer pg_isready -h 127.0.0.1 -U $fixtureUser -d $fixtureDatabase -q
        if ($LASTEXITCODE -eq 0) { $ready = $true; break }
        Start-Sleep -Seconds 1
    }
    if (-not $ready) { throw 'Isolated PostgreSQL fixture did not become ready' }

    $seed = Get-Content -Raw -Encoding utf8 sql/001_initial.sql, dbt/fixtures/step12.sql
    $lines = $seed | docker exec -i $fixtureContainer psql -X -v ON_ERROR_STOP=1 --single-transaction `
        -U $fixtureUser -d $fixtureDatabase 2>&1
    Save-Result $lines $LASTEXITCODE 'fixture-seed'

    $dbtArgs = @('compose', 'run', '--rm', '--no-deps', '-T',
        '-e', "PGHOST=$fixtureName", '-e', 'PGPORT=5432', '-e', "PGDATABASE=$fixtureDatabase",
        '-e', "PGUSER=$fixtureUser", '-e', 'DBT_ENV_SECRET_PGPASSWORD', 'dbt')

    foreach ($command in 'debug', 'build', 'test') {
        $lines = docker @dbtArgs $command --target fixture 2>&1
        Save-Result $lines $LASTEXITCODE "fixture-$command"
    }

    $verification = Get-Content -Raw -Encoding utf8 dbt/fixtures/verify_step12.sql
    $first = $verification | docker exec -i $fixtureContainer psql -X -v ON_ERROR_STOP=1 `
        -U $fixtureUser -d $fixtureDatabase 2>&1
    Save-Result $first $LASTEXITCODE 'fixture-verify'

    $lines = docker @dbtArgs build --target fixture 2>&1
    Save-Result $lines $LASTEXITCODE 'fixture-rebuild'
    $second = $verification | docker exec -i $fixtureContainer psql -X -v ON_ERROR_STOP=1 `
        -U $fixtureUser -d $fixtureDatabase 2>&1
    Save-Result $second $LASTEXITCODE 'fixture-verify-rerun'
    if (($first -join "`n") -cne ($second -join "`n")) { throw 'Fixture results changed after a rerun' }
    Write-Output 'Step 12 fixture and rerun verified'
} finally {
    if ($fixtureContainer -match '^[a-f0-9]{64}$') {
        docker stop $fixtureContainer | Out-Null
        if ($LASTEXITCODE -ne 0) { throw 'Could not stop the isolated fixture container' }
    }
    $env:POSTGRES_PASSWORD = $previousPostgresPassword
    $env:DBT_ENV_SECRET_PGPASSWORD = $previousDbtPassword
}
