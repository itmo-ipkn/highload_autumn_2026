param(
    [Parameter(Mandatory)]
    [ValidateSet('baseline', 'consumer-crash', 'broker-failure', 'no-key')]
    [string]$Scenario,
    [string]$GitHubLogin = $env:GITHUB_LOGIN,
    [switch]$KeepRunning
)

$ErrorActionPreference = 'Stop'
if ([string]::IsNullOrWhiteSpace($GitHubLogin) -or $GitHubLogin -eq 'your-github-login') {
    throw 'Pass -GitHubLogin with your GitHub login.'
}

$projectName = 'highload-hw2-' + $Scenario + '-' + (Get-Date -Format 'yyyyMMddHHmmss')
$outputDirectory = Join-Path $PSScriptRoot ('results/' + $projectName)
New-Item -ItemType Directory -Path $outputDirectory -Force | Out-Null
$composeOptions = @('-p', $projectName, '-f', (Join-Path $PSScriptRoot 'docker-compose.yaml'),
    '-f', (Join-Path $PSScriptRoot 'compose.experiments.yaml'))
$variables = @{
    GITHUB_LOGIN = $GitHubLogin
    KEY_MODE = 'user_id'
    EVENTS_PER_PRODUCER = '0'
    USERS_PER_PRODUCER = '10'
    RATE_PER_SECOND = '30'
    PROCESSING_DELAY_MS = '30'
    AFTER_WRITE_DELAY_MS = '0'
    CRASH_WINDOW_MS = '0'
    VERIFY_TIMEOUT_SECONDS = '240'
    EXPECT_ORDER = 'true'
}
if ($Scenario -eq 'no-key') {
    $variables.KEY_MODE = 'none'
    $variables.EXPECT_ORDER = 'false'
}
if ($Scenario -eq 'consumer-crash') {
    $variables.CRASH_WINDOW_MS = '5000'
}
$savedVariables = @{}
foreach ($name in $variables.Keys) {
    $savedVariables[$name] = [Environment]::GetEnvironmentVariable($name, 'Process')
    [Environment]::SetEnvironmentVariable($name, $variables[$name], 'Process')
}

function Invoke-Compose([string[]]$ComposeArguments) {
    & docker compose @composeOptions @ComposeArguments
    if ($LASTEXITCODE -ne 0) {
        throw "docker compose failed ($LASTEXITCODE): $($ComposeArguments -join ' ')"
    }
}

function Write-Evidence([string]$Text) {
    $line = '{0} {1} {2}' -f $GitHubLogin, (Get-Date -Format o), $Text
    $line | Tee-Object -FilePath (Join-Path $outputDirectory 'timeline.txt') -Append
}

function Wait-ForLog([string]$Service, [string]$Pattern) {
    $deadline = (Get-Date).AddSeconds(120)
    do {
        $logText = (Invoke-Compose @('logs', '--no-color', '--tail', '300', $Service)) -join "`n"
        if ($logText -match $Pattern) {
            return
        }
        Start-Sleep -Seconds 1
    } while ((Get-Date) -lt $deadline)
    throw "Timed out waiting for $Pattern in $Service"
}

function Save-ClusterState([string]$Label) {
    Write-Evidence $Label
    Invoke-Compose @('exec', '-T', 'kafka3', '/opt/kafka/bin/kafka-topics.sh',
        '--bootstrap-server', 'kafka3:9092', '--describe', '--topic', 'events') |
        Tee-Object -FilePath (Join-Path $outputDirectory 'timeline.txt') -Append
    Invoke-Compose @('exec', '-T', 'kafka3', '/opt/kafka/bin/kafka-consumer-groups.sh',
        '--bootstrap-server', 'kafka3:9092', '--describe', '--group', 'events-processor') |
        Tee-Object -FilePath (Join-Path $outputDirectory 'timeline.txt') -Append
}

$hypotheses = @{
    'baseline' = 'С ключом user_id события одного пользователя идут в одну партицию; ожидаются missing=0, order_violations=0 и около 2% событий в DLT.'
    'consumer-crash' = 'SIGKILL после записи в PostgreSQL, но до коммита offset, вызовет ребаланс и повторную доставку. UNIQUE(event_id) подавит дубль; потерь и нарушений порядка не будет.'
    'broker-failure' = 'При одном остановленном брокере RF=3 и minISR=2 позволяют продолжить работу. При двух остановленных брокерах запись с acks=all остановится; также потеряется большинство KRaft-контроллеров. После возврата узлов ожидается восстановление без потерь.'
    'no-key' = 'Без ключа RoundRobinPartitioner разнесёт события одного пользователя по разным партициям. Независимые консьюмеры могут записать больший seq раньше меньшего; пропусков после завершения обработки не будет.'
}

try {
    Write-Evidence ('HYPOTHESIS: ' + $hypotheses[$Scenario])
    $variables | ConvertTo-Json | Set-Content -LiteralPath (Join-Path $outputDirectory 'settings.json')
    $projectName | Set-Content -LiteralPath (Join-Path $outputDirectory 'project.txt')
    Invoke-Compose @('config', '--quiet')
    Invoke-Compose @('up', '-d', '--no-build')
    Wait-ForLog 'producer1' 'producer.sent'
    Wait-ForLog 'producer2' 'producer.sent'
    Wait-ForLog 'producer3' 'producer.sent'

    switch ($Scenario) {
        'baseline' {
            Start-Sleep -Seconds 15
        }
        'consumer-crash' {
            Wait-ForLog 'consumer1' 'consumer.before_ack'
            Write-Evidence 'SIGKILL consumer1 in the window between sink commit and Kafka offset commit'
            Invoke-Compose @('logs', '--no-color', '--tail', '80', 'consumer1') |
                Set-Content -LiteralPath (Join-Path $outputDirectory 'before-crash.txt')
            Invoke-Compose @('kill', '-s', 'SIGKILL', 'consumer1')
            Start-Sleep -Seconds 15
            Save-ClusterState 'After consumer failure and rebalance'
            $env:CRASH_WINDOW_MS = '0'
            Invoke-Compose @('up', '-d', '--no-deps', 'consumer1')
            Start-Sleep -Seconds 10
        }
        'broker-failure' {
            Save-ClusterState 'Before broker failure'
            Invoke-Compose @('stop', 'kafka1')
            Start-Sleep -Seconds 15
            Save-ClusterState 'One broker down: new leaders and ISR=2'
            Invoke-Compose @('stop', 'kafka2')
            Write-Evidence 'Two brokers down: waiting beyond producer delivery.timeout.ms=30000'
            Start-Sleep -Seconds 40
            Invoke-Compose @('exec', '-T', 'postgres', 'psql', '-U', 'events', '-d', 'events', '-c',
                'SELECT producer_id, count(*) AS pending FROM produced_events WHERE published_at IS NULL GROUP BY producer_id;') |
                Tee-Object -FilePath (Join-Path $outputDirectory 'timeline.txt') -Append
            Invoke-Compose @('logs', '--no-color', '--tail', '100', 'producer1', 'producer2', 'producer3') |
                Set-Content -LiteralPath (Join-Path $outputDirectory 'producer-outage.txt')
            Invoke-Compose @('start', 'kafka1', 'kafka2')
            Write-Evidence 'Both brokers started again'
            Start-Sleep -Seconds 20
            Save-ClusterState 'After broker recovery'
        }
        'no-key' {
            Start-Sleep -Seconds 15
        }
    }

    Write-Evidence 'Gracefully stopping producers; waiting for sink, DLT and committed offsets'
    Invoke-Compose @('stop', 'producer1', 'producer2', 'producer3')
    $verifyOutput = Invoke-Compose @('run', '--rm', '--no-deps', '-T', 'verify') |
        Tee-Object -FilePath (Join-Path $outputDirectory 'verify.txt')
    $verifyOutput | Write-Output
    if ($Scenario -eq 'consumer-crash' -and ($verifyOutput -join "`n") -notmatch 'dedup_discarded=[1-9][0-9]*') {
        throw 'The consumer did not replay an already-written event; repeat the crash experiment.'
    }
    if ($Scenario -eq 'no-key' -and ($verifyOutput -join "`n") -notmatch '(?m)^order_violations=[1-9][0-9]*') {
        throw 'No ordering violations were observed; increase load/duration and repeat the experiment.'
    }
    Save-ClusterState 'Final cluster state'
    Write-Evidence 'Experiment passed'
} finally {
    try {
        Invoke-Compose @('logs', '--no-color') | Set-Content -LiteralPath (Join-Path $outputDirectory 'compose.log')
        if (-not $KeepRunning) {
            Invoke-Compose @('down', '--timeout', '150')
        }
    } finally {
        foreach ($name in $savedVariables.Keys) {
            [Environment]::SetEnvironmentVariable($name, $savedVariables[$name], 'Process')
        }
    }
    Write-Host "Evidence: $outputDirectory"
    Write-Host "Volumes are preserved for project $projectName"
}
