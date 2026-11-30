$ErrorActionPreference = "Stop"

$hw3 = $PSScriptRoot
$project = (Resolve-Path (Join-Path $hw3 "..\..")).Path
$workspaceRoot = Split-Path -Parent $project
$kafka = Join-Path $project "tools\kafka_2.13-4.4.0"
$javaHome = Get-ChildItem -LiteralPath (Join-Path $project "tools") -Directory -Filter "jdk-17*" -ErrorAction SilentlyContinue |
    Where-Object { Test-Path -LiteralPath (Join-Path $_.FullName "bin\java.exe") } |
    Sort-Object Name -Descending |
    Select-Object -First 1 -ExpandProperty FullName
if (-not $javaHome) {
    throw "JDK 17 не найден. Запустите .\setup.ps1 из корня репозитория"
}
$java = Join-Path $javaHome "bin\java.exe"
$python = Join-Path $project "tools\venv\Scripts\python.exe"
$serverConfig = Join-Path $kafka "config\server.properties"
$classpath = Join-Path $kafka "libs\*"
$envFile = Join-Path $hw3 ".env"

if (-not (Test-Path -LiteralPath $envFile)) {
    throw "Не найден .env. Заполните файл $envFile"
}

$allowedKeys = @(
    "TELEGRAM_API_ID",
    "TELEGRAM_API_HASH",
    "KAFKA_BOOTSTRAP_SERVERS",
    "TELEGRAM_TOPIC"
)
$settings = @{}
$lineNumber = 0
foreach ($line in Get-Content -LiteralPath $envFile -Encoding UTF8) {
    $lineNumber++
    $trimmedLine = $line.Trim()
    if (-not $trimmedLine -or $trimmedLine.StartsWith("#")) {
        continue
    }

    $parts = $trimmedLine -split "=", 2
    if ($parts.Count -ne 2) {
        throw "Некорректная строка $lineNumber в .env"
    }

    $key = $parts[0].Trim()
    $value = $parts[1].Trim()
    if ($value.Length -ge 2) {
        $firstChar = $value.Substring(0, 1)
        $lastChar = $value.Substring($value.Length - 1, 1)
        if (
            ($firstChar -eq '"' -and $lastChar -eq '"') -or
            ($firstChar -eq "'" -and $lastChar -eq "'")
        ) {
            $value = $value.Substring(1, $value.Length - 2)
        }
    }
    if ($allowedKeys -notcontains $key) {
        throw "Неизвестный параметр в .env, строка $lineNumber"
    }

    $settings[$key] = $value
}

$apiId = $settings["TELEGRAM_API_ID"]
$apiHash = $settings["TELEGRAM_API_HASH"]
if ($apiId -notmatch "^\d+$" -or -not $apiHash) {
    throw "Заполните TELEGRAM_API_ID и TELEGRAM_API_HASH в .env"
}
if ($apiHash -notmatch "^[0-9a-fA-F]{32}$") {
    throw "TELEGRAM_API_HASH должен содержать 32 шестнадцатеричных символа"
}

$bootstrapServers = $settings["KAFKA_BOOTSTRAP_SERVERS"]
if (-not $bootstrapServers) {
    $bootstrapServers = "localhost:9092"
}
if ($bootstrapServers -notmatch "^(localhost|127\.0\.0\.1):(?<port>\d+)$") {
    throw "Launcher поддерживает локальный Kafka в формате localhost:9092"
}
$kafkaHost = $Matches[1]
$kafkaPort = [int]$Matches["port"]

$topic = $settings["TELEGRAM_TOPIC"]
if (-not $topic) {
    $topic = "telegram_messages"
}
$env:TELEGRAM_API_ID = $apiId
$env:TELEGRAM_API_HASH = $apiHash
$env:KAFKA_BOOTSTRAP_SERVERS = $bootstrapServers
$env:TELEGRAM_TOPIC = $topic
$env:JAVA_HOME = $javaHome
$env:PATH = "$javaHome\bin;$env:PATH"

if (-not (Test-Path -LiteralPath $python)) {
    throw "Python в tools\venv не найден. Запустите .\setup.ps1 из корня репозитория"
}

$importCheck = "from importlib.metadata import version; assert version('kafka-python') == '2.0.2'; assert version('Telethon') == '1.46.0'; from kafka import KafkaProducer; from telethon import TelegramClient, events; from telethon.errors import UserAlreadyParticipantError; from telethon.tl.functions.channels import JoinChannelRequest; from telethon.tl.types import PeerChannel"
$encodedImportCheck = [Convert]::ToBase64String(
    [System.Text.Encoding]::UTF8.GetBytes($importCheck)
)
& $python -c "import base64; exec(base64.b64decode('$encodedImportCheck'))"
if ($LASTEXITCODE -ne 0) {
    throw "Не удалось импортировать зависимости HW3 из tools\venv. Запустите .\setup.ps1 из корня репозитория"
}

& $python -c "import pyspark"
if ($LASTEXITCODE -ne 0) {
    throw "Не удалось импортировать PySpark из общего окружения tools\venv"
}

$runId = Get-Date -Format "yyyyMMdd_HHmmss"
$logDirectory = Join-Path $env:TEMP "BigData_HW3"
New-Item -Path $logDirectory -ItemType Directory -Force | Out-Null
$kafkaStdout = Join-Path $logDirectory "kafka_$runId.out.log"
$kafkaStderr = Join-Path $logDirectory "kafka_$runId.err.log"
$consumerStdout = Join-Path $logDirectory "consumer_$runId.out.log"
$consumerStderr = Join-Path $logDirectory "consumer_$runId.err.log"
$stopFile = Join-Path $logDirectory "stop_${PID}_$runId"
$readyFile = Join-Path $logDirectory "ready_${PID}_$runId"
$env:STREAM_STOP_FILE = $stopFile
$env:STREAM_READY_FILE = $readyFile
$telegramReadyFile = Join-Path $logDirectory "telegram_ready_${PID}_$runId"
$env:TELEGRAM_READY_FILE = $telegramReadyFile

function Test-KafkaPort {
    param(
        [string]$HostName,
        [int]$Port
    )

    $client = New-Object System.Net.Sockets.TcpClient
    try {
        $client.Connect($HostName, $Port)
        return $true
    }
    catch [System.Net.Sockets.SocketException] {
        return $false
    }
    finally {
        $client.Dispose()
    }
}

function Stop-ProcessTree {
    param([int]$RootProcessId)

    $processes = @(Get-CimInstance -ClassName Win32_Process)
    $processIds = New-Object System.Collections.ArrayList
    [void]$processIds.Add($RootProcessId)

    for ($index = 0; $index -lt $processIds.Count; $index++) {
        $parentId = [int]$processIds[$index]
        foreach ($process in $processes) {
            if (
                [int]$process.ParentProcessId -eq $parentId -and
                -not $processIds.Contains([int]$process.ProcessId)
            ) {
                [void]$processIds.Add([int]$process.ProcessId)
            }
        }
    }

    for ($index = $processIds.Count - 1; $index -ge 0; $index--) {
        $processId = [int]$processIds[$index]
        if (
            $processId -ne $PID -and
            (Get-Process -Id $processId -ErrorAction SilentlyContinue)
        ) {
            Stop-Process -Id $processId -Force -ErrorAction SilentlyContinue
        }
    }
}

$brokerProcess = $null
$consumerProcess = $null
$ownsBroker = $false
Push-Location $workspaceRoot
try {
    if (-not (Test-KafkaPort -HostName $kafkaHost -Port $kafkaPort)) {
        $driveRoot = [System.IO.Path]::GetPathRoot($workspaceRoot)
        $metadataFile = Join-Path $driveRoot "tmp\kraft-combined-logs\meta.properties"
        if (-not (Test-Path -LiteralPath $metadataFile)) {
            $clusterId = (& $java -cp $classpath kafka.tools.StorageTool random-uuid).Trim()
            if ($LASTEXITCODE -ne 0) {
                throw "Не удалось создать Kafka cluster ID"
            }

            & $java -cp $classpath kafka.tools.StorageTool format `
                --cluster-id $clusterId `
                --config $serverConfig `
                --standalone
            if ($LASTEXITCODE -ne 0) {
                throw "Не удалось подготовить Kafka-хранилище"
            }
        }

        $brokerArguments = "-Xms256m -Xmx1g -cp `"$classpath`" kafka.Kafka `"$serverConfig`""
        $brokerProcess = Start-Process `
            -FilePath $java `
            -ArgumentList $brokerArguments `
            -WorkingDirectory $workspaceRoot `
            -RedirectStandardOutput $kafkaStdout `
            -RedirectStandardError $kafkaStderr `
            -WindowStyle Hidden `
            -PassThru
        $ownsBroker = $true

        $kafkaReady = $false
        for ($attempt = 0; $attempt -lt 60; $attempt++) {
            if (Test-KafkaPort -HostName $kafkaHost -Port $kafkaPort) {
                $kafkaReady = $true
                break
            }
            if (-not (Get-Process -Id $brokerProcess.Id -ErrorAction SilentlyContinue)) {
                throw "Kafka завершилась при запуске. Логи: $kafkaStderr"
            }
            Start-Sleep -Seconds 1
        }
        if (-not $kafkaReady) {
            throw "Kafka не открыла порт $kafkaPort за 60 секунд. Логи: $kafkaStderr"
        }
    }

    & $java -cp $classpath org.apache.kafka.tools.TopicCommand `
        --bootstrap-server $bootstrapServers `
        --create `
        --if-not-exists `
        --topic $topic
    if ($LASTEXITCODE -ne 0) {
        throw "Не удалось создать Kafka topic $topic"
    }

    $consumerProcess = Start-Process `
        -FilePath $python `
        -ArgumentList "spark_stream_processor.py" `
        -WorkingDirectory $hw3 `
        -RedirectStandardOutput $consumerStdout `
        -RedirectStandardError $consumerStderr `
        -WindowStyle Hidden `
        -PassThru
    $consumerReady = $false
    for ($attempt = 0; $attempt -lt 180; $attempt++) {
        if (-not (Get-Process -Id $consumerProcess.Id -ErrorAction SilentlyContinue)) {
            throw "Spark consumer не запустился. Логи: $consumerStderr"
        }
        if (Test-Path -LiteralPath $readyFile) {
            $consumerReady = $true
            break
        }
        Start-Sleep -Seconds 1
    }
    if (-not $consumerReady) {
        throw "Spark consumer не подтвердил готовность за 180 секунд. Логи: $consumerStderr"
    }

    Write-Host "Kafka и Spark consumer запущены"
    Write-Host "Логи фоновых процессов: $logDirectory"
    Write-Host "Лог Spark consumer: $consumerStdout"
    Write-Host "Telegram попросит авторизацию при первом запуске"
    & $python (Join-Path $hw3 "telegram_to_kafka.py")
    if ($LASTEXITCODE -ne 0) {
        throw "Telegram producer завершился с кодом $LASTEXITCODE"
    }
}
finally {
    if (
        $consumerProcess -and
        (Get-Process -Id $consumerProcess.Id -ErrorAction SilentlyContinue)
    ) {
        [System.IO.File]::WriteAllText($stopFile, "stop")
        for ($attempt = 0; $attempt -lt 30; $attempt++) {
            if (-not (Get-Process -Id $consumerProcess.Id -ErrorAction SilentlyContinue)) {
                break
            }
            Start-Sleep -Seconds 1
        }
        if (Get-Process -Id $consumerProcess.Id -ErrorAction SilentlyContinue) {
            Stop-ProcessTree -RootProcessId $consumerProcess.Id
        }
    }

    if (
        $ownsBroker -and
        $brokerProcess -and
        (Get-Process -Id $brokerProcess.Id -ErrorAction SilentlyContinue)
    ) {
        Stop-ProcessTree -RootProcessId $brokerProcess.Id
    }

    if (Test-Path -LiteralPath $stopFile) {
        Remove-Item -LiteralPath $stopFile
    }
    if (Test-Path -LiteralPath $readyFile) {
        Remove-Item -LiteralPath $readyFile
    }
    if (Test-Path -LiteralPath $telegramReadyFile) {
        Remove-Item -LiteralPath $telegramReadyFile
    }
    Pop-Location

    if (Test-Path -LiteralPath $consumerStdout) {
        $consumerLines = @(Get-Content -LiteralPath $consumerStdout -Encoding UTF8 -ErrorAction Continue)
        $topTenIndex = [Array]::IndexOf($consumerLines, "Топ-10 имён:")
        if ($topTenIndex -ge 0) {
            Write-Host ""
            Write-Host "Топ-10 имён:"
            for ($index = $topTenIndex + 1; $index -lt $consumerLines.Length; $index++) {
                if ($consumerLines[$index] -match '^[А-ЯЁа-яё]+ \d+$') {
                    Write-Host $consumerLines[$index]
                }
            }
        }
    }
}
