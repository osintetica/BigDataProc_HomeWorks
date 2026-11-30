$ErrorActionPreference = "Stop"
$ProgressPreference = "SilentlyContinue"

$repoRoot = $PSScriptRoot
$toolsDirectory = Join-Path $repoRoot "tools"
$commonEnvironment = Join-Path $toolsDirectory "venv"
$commonPython = Join-Path $commonEnvironment "Scripts\python.exe"
$commonRequirements = Join-Path $repoRoot "requirements.txt"
$kafkaName = "kafka_2.13-4.4.0"
$kafkaDirectory = Join-Path $toolsDirectory $kafkaName
$tempDirectory = Join-Path $env:TEMP ("bigdata-setup-" + [guid]::NewGuid().ToString("N"))
$uvCommand = Get-Command uv -ErrorAction SilentlyContinue

if (-not $uvCommand) {
    throw "Не найден uv. Установите его по инструкции https://docs.astral.sh/uv/getting-started/installation/ и повторите запуск."
}

$previousEnvironment = @{}
foreach ($name in @("JAVA_HOME", "HADOOP_HOME", "PATH", "BIGDATA_REPO_ROOT", "SPARK_SETUP_OUTPUT")) {
    $currentValue = Get-Item -Path "Env:$name" -ErrorAction SilentlyContinue
    $previousEnvironment[$name] = if ($currentValue) { $currentValue.Value } else { $null }
}

New-Item -Path $toolsDirectory -ItemType Directory -Force | Out-Null
New-Item -Path $tempDirectory -ItemType Directory -Force | Out-Null

function Invoke-Uv {
    param([string[]]$Arguments)

    & $uvCommand.Source @Arguments
    if ($LASTEXITCODE -ne 0) {
        throw "uv завершился с кодом $LASTEXITCODE"
    }
}

function Receive-File {
    param(
        [string]$Uri,
        [string]$Destination,
        [long]$MinimumBytes = 1
    )

    if (Test-Path -LiteralPath $Destination) {
        $existingLength = (Get-Item -LiteralPath $Destination).Length
        if ($existingLength -lt $MinimumBytes) {
            throw "Файл меньше ожидаемого размера: $Destination"
        }
        return
    }

    $parentDirectory = Split-Path -Parent $Destination
    New-Item -Path $parentDirectory -ItemType Directory -Force | Out-Null
    $temporaryFile = Join-Path $tempDirectory ([guid]::NewGuid().ToString("N"))
    Write-Host "Загрузка: $Uri"
    try {
        Invoke-WebRequest -UseBasicParsing -Uri $Uri -OutFile $temporaryFile -TimeoutSec 3600
        $downloadedLength = (Get-Item -LiteralPath $temporaryFile).Length
        if ($downloadedLength -lt $MinimumBytes) {
            throw "Загруженный файл меньше ожидаемого размера: $Uri"
        }
        Move-Item -LiteralPath $temporaryFile -Destination $Destination
    }
    finally {
        if (Test-Path -LiteralPath $temporaryFile) {
            Remove-Item -LiteralPath $temporaryFile -Force
        }
    }
}

function Get-JdkHome {
    $jdk = Get-ChildItem -LiteralPath $toolsDirectory -Directory -Filter "jdk-17*" -ErrorAction SilentlyContinue |
        Where-Object { Test-Path -LiteralPath (Join-Path $_.FullName "bin\java.exe") } |
        Sort-Object Name -Descending |
        Select-Object -First 1

    if ($jdk) {
        return $jdk.FullName
    }

    Write-Host "Установка Eclipse Temurin JDK 17..."
    $assetsUrl = "https://api.adoptium.net/v3/assets/latest/17/hotspot?architecture=x64&image_type=jdk&os=windows&vendor=eclipse"
    $asset = (Invoke-RestMethod -Uri $assetsUrl -TimeoutSec 60 | Select-Object -First 1)
    $package = $asset.binary.package
    $archive = Join-Path $tempDirectory $package.name
    Receive-File -Uri $package.link -Destination $archive -MinimumBytes $package.size

    $actualChecksum = (Get-FileHash -LiteralPath $archive -Algorithm SHA256).Hash
    if ($actualChecksum -ine $package.checksum) {
        throw "Проверка SHA256 JDK не прошла"
    }

    $extractDirectory = Join-Path $tempDirectory "jdk"
    Expand-Archive -LiteralPath $archive -DestinationPath $extractDirectory
    $extractedJdk = Get-ChildItem -LiteralPath $extractDirectory -Directory |
        Select-Object -First 1
    if (-not $extractedJdk -or -not (Test-Path -LiteralPath (Join-Path $extractedJdk.FullName "bin\java.exe"))) {
        throw "Архив JDK не содержит ожидаемого каталога"
    }

    $installedJdk = Join-Path $toolsDirectory $extractedJdk.Name
    if (Test-Path -LiteralPath $installedJdk) {
        throw "Каталог JDK уже существует, но не содержит java.exe: $installedJdk"
    }
    Move-Item -LiteralPath $extractedJdk.FullName -Destination $installedJdk
    return $installedJdk
}

function Ensure-HadoopUtilities {
    $hadoopBin = Join-Path $toolsDirectory "hadoop\bin"
    New-Item -Path $hadoopBin -ItemType Directory -Force | Out-Null

    $baseUrl = "https://raw.githubusercontent.com/cdarlint/winutils/7386986d5d8a079b5cd4464f4599766dd27e7d13/hadoop-3.3.6/bin"
    $utilities = @(
        @{
            Name = "winutils.exe"
            Sha256 = "496A591EB1E67DF2A620F710D529BA6DDFE1C19149E6647CC4E320BB0EFD8553"
            MinimumBytes = 119296
        },
        @{
            Name = "hadoop.dll"
            Sha256 = "D7AB36A68518748CEF142BE2DA5069B4C763C2CD764C1D2E6AC48C7200405BE3"
            MinimumBytes = 78848
        }
    )

    foreach ($utility in $utilities) {
        $destination = Join-Path $hadoopBin $utility.Name
        if (-not (Test-Path -LiteralPath $destination)) {
            $download = Join-Path $tempDirectory $utility.Name
            Receive-File -Uri "$baseUrl/$($utility.Name)" -Destination $download -MinimumBytes $utility.MinimumBytes
            $downloadHash = (Get-FileHash -LiteralPath $download -Algorithm SHA256).Hash
            if ($downloadHash -ine $utility.Sha256) {
                throw "Проверка SHA256 не прошла: $($utility.Name)"
            }
            Move-Item -LiteralPath $download -Destination $destination
        }

        $installedHash = (Get-FileHash -LiteralPath $destination -Algorithm SHA256).Hash
        if ($installedHash -ine $utility.Sha256) {
            throw "Неожиданный файл Hadoop: $destination"
        }
    }
}

function Ensure-Kafka {
    $serverProperties = Join-Path $kafkaDirectory "config\server.properties"
    if (Test-Path -LiteralPath $serverProperties) {
        return
    }
    if (Test-Path -LiteralPath $kafkaDirectory) {
        throw "Каталог Kafka неполный: $kafkaDirectory"
    }

    Write-Host "Установка Apache Kafka 4.4.0..."
    $archiveName = "$kafkaName.tgz"
    $archiveUri = "https://downloads.apache.org/kafka/4.4.0/$archiveName"
    $checksumUri = "$archiveUri.sha512"
    $checksumText = (Invoke-WebRequest -UseBasicParsing -Uri $checksumUri -TimeoutSec 60).Content
    $checksumMatch = [regex]::Match(
        $checksumText,
        "kafka_2\.13-4\.4\.0\.tgz:\s*([0-9A-Fa-f\s]+)"
    )
    if (-not $checksumMatch.Success) {
        throw "Не удалось прочитать SHA512 Kafka из $checksumUri"
    }
    $expectedChecksum = ($checksumMatch.Groups[1].Value -replace "\s", "").ToUpperInvariant()
    $archive = Join-Path $tempDirectory $archiveName
    Receive-File -Uri $archiveUri -Destination $archive -MinimumBytes 135000000
    $actualChecksum = (Get-FileHash -LiteralPath $archive -Algorithm SHA512).Hash
    if ($actualChecksum -ine $expectedChecksum) {
        throw "Проверка SHA512 Kafka не прошла"
    }

    $tar = Get-Command tar.exe -ErrorAction SilentlyContinue
    if (-not $tar) {
        throw "Не найден tar.exe. Используйте актуальную Windows 10 или Windows 11."
    }
    & $tar.Source -xzf $archive -C $toolsDirectory
    if ($LASTEXITCODE -ne 0 -or -not (Test-Path -LiteralPath $serverProperties)) {
        throw "Не удалось распаковать Kafka"
    }
}

function Ensure-CitibikeData {
    $dataDirectory = Join-Path $repoRoot "solutions\HW2\data"
    $destination = Join-Path $dataDirectory "201902-citibike-tripdata.csv"
    if (Test-Path -LiteralPath $destination) {
        return
    }

    $archive = Join-Path $tempDirectory "2019-citibike-tripdata.zip"
    Receive-File `
        -Uri "https://s3.amazonaws.com/tripdata/2019-citibike-tripdata.zip" `
        -Destination $archive `
        -MinimumBytes 858704099
    Add-Type -AssemblyName System.IO.Compression.FileSystem
    $zip = [IO.Compression.ZipFile]::OpenRead($archive)
    $stagedCsv = Join-Path $tempDirectory "201902-citibike-tripdata.csv"
    try {
        $entry = $zip.GetEntry("2019-citibike-tripdata/2_February/201902-citibike-tripdata_1.csv")
        if (-not $entry) {
            throw "В архиве Citi Bike не найден CSV за февраль 2019 года"
        }
        [IO.Compression.ZipFileExtensions]::ExtractToFile($entry, $stagedCsv)
    }
    finally {
        $zip.Dispose()
    }

    New-Item -Path $dataDirectory -ItemType Directory -Force | Out-Null
    Move-Item -LiteralPath $stagedCsv -Destination $destination
}


function Ensure-FullMovielensData {
    $datasetDirectory = Join-Path $repoRoot "solutions\HW4\data\ml-latest"
    $missingNames = @("movies.csv", "ratings.csv" | Where-Object {
        -not (Test-Path -LiteralPath (Join-Path $datasetDirectory $_) -PathType Leaf)
    })
    if ($missingNames.Count -eq 0) {
        return
    }

    $archive = Join-Path $tempDirectory "ml-latest.zip"
    Receive-File `
        -Uri "https://files.grouplens.org/datasets/movielens/ml-latest.zip" `
        -Destination $archive `
        -MinimumBytes 300000000
    New-Item -Path $datasetDirectory -ItemType Directory -Force | Out-Null
    Add-Type -AssemblyName System.IO.Compression.FileSystem
    $zip = [IO.Compression.ZipFile]::OpenRead($archive)
    try {
        foreach ($name in $missingNames) {
            $entry = $zip.GetEntry("ml-latest/$name")
            if (-not $entry) {
                throw "В архиве MovieLens не найден $name"
            }
            $stagedFile = Join-Path $tempDirectory "movielens-$name"
            [IO.Compression.ZipFileExtensions]::ExtractToFile($entry, $stagedFile)
            Move-Item -LiteralPath $stagedFile -Destination (Join-Path $datasetDirectory $name)
        }
    }
    finally {
        $zip.Dispose()
    }
}

try {
    Write-Host "Подготовка Python 3.11..."
    if (-not (Test-Path -LiteralPath $commonPython)) {
        Invoke-Uv @("python", "install", "3.11")
        Invoke-Uv @("venv", "--python", "3.11", $commonEnvironment)
    }
    $commonVersion = & $commonPython -c "import sys; print(f'{sys.version_info.major}.{sys.version_info.minor}')"
    if ($LASTEXITCODE -ne 0 -or [version]$commonVersion -lt [version]"3.11") {
        throw "Общее окружение tools\venv должно использовать Python 3.11 или новее"
    }
    Invoke-Uv @("pip", "install", "--python", $commonPython, "-r", $commonRequirements)

    $javaHome = Get-JdkHome
    $jdkRelease = Join-Path $javaHome "release"
    $jdkReleaseText = Get-Content -LiteralPath $jdkRelease -Raw
    if ($jdkReleaseText -notmatch 'JAVA_VERSION="17\.') {
        throw "Для Spark требуется JDK 17: $javaHome"
    }

    Ensure-HadoopUtilities
    Ensure-Kafka
    Ensure-CitibikeData
    Ensure-FullMovielensData

    $amazonDirectory = Join-Path $repoRoot "solutions\HW1\data\amazon"
    Receive-File `
        -Uri "https://snap.stanford.edu/data/amazon/productGraph/categoryFiles/reviews_Electronics_5.json.gz" `
        -Destination (Join-Path $amazonDirectory "reviews_Electronics_5.json.gz") `
        -MinimumBytes 495854086
    Receive-File `
        -Uri "https://snap.stanford.edu/data/amazon/productGraph/categoryFiles/meta_Electronics.json.gz" `
        -Destination (Join-Path $amazonDirectory "meta_Electronics.json.gz") `
        -MinimumBytes 186594679

    $requiredFiles = @(
        "solutions\HW1\data\places.csv",
        "solutions\HW1\data\movielens\ml-latest-small\movies.csv",
        "solutions\HW1\data\movielens\ml-latest-small\ratings.csv",
        "solutions\HW2\data\nyc\nyc_taxi_zones.geojson",
        "solutions\HW3\data\channels.csv",
        "solutions\HW4\data\ml-latest-small\movies.csv",
        "solutions\HW4\data\ml-latest-small\ratings.csv"
    )
    $requiredFiles += @(
        "solutions\HW1\data\amazon\reviews_Electronics_5.json.gz",
        "solutions\HW1\data\amazon\meta_Electronics.json.gz",
        "solutions\HW2\data\201902-citibike-tripdata.csv"
    )
    $missingFiles = @($requiredFiles | Where-Object {
        -not (Test-Path -LiteralPath (Join-Path $repoRoot $_))
    })
    if ($missingFiles.Count -gt 0) {
        throw "Не найдены файлы данных: $($missingFiles -join ', ')"
    }

    Write-Host "Проверка Spark..."
    $env:JAVA_HOME = $javaHome
    $env:HADOOP_HOME = Join-Path $toolsDirectory "hadoop"
    $env:PATH = "$javaHome\bin;$env:HADOOP_HOME\bin;$env:PATH"
    $env:BIGDATA_REPO_ROOT = $repoRoot
    $env:SPARK_SETUP_OUTPUT = Join-Path $tempDirectory "spark-smoke-output"
    $smokeCode = @'
import os
import sys
from pathlib import Path

repository = Path(os.environ["BIGDATA_REPO_ROOT"])
sys.path.insert(0, str(repository / "solutions" / "common"))
from spark_env import file_uri, get_spark

spark = get_spark(
    "dependency-smoke-test",
    driver_memory="1g",
    extra_conf={"spark.ui.enabled": "false"},
)
try:
    result = spark.sparkContext.parallelize([1, 2], 1).map(
        lambda value: value + 1
    ).collect()
    if result != [2, 3]:
        raise RuntimeError("Spark Python worker test returned an unexpected result")
    spark.sparkContext.parallelize([1, 2], 1).saveAsTextFile(
        file_uri(Path(os.environ["SPARK_SETUP_OUTPUT"]))
    )
finally:
    spark.stop()
'@
    $encodedSmokeCode = [Convert]::ToBase64String(
        [System.Text.Encoding]::UTF8.GetBytes($smokeCode)
    )
    & $commonPython -c "import base64; exec(base64.b64decode('$encodedSmokeCode'))"
    if ($LASTEXITCODE -ne 0) {
        throw "Spark smoke test завершился с кодом $LASTEXITCODE"
    }

    Write-Host "Установка завершена. Spark прошёл проверку."
    Write-Host "Python notebooks: $commonPython"
    Write-Host "Kafka: $kafkaDirectory"
}
finally {
    foreach ($name in $previousEnvironment.Keys) {
        $value = $previousEnvironment[$name]
        if ($null -eq $value) {
            Remove-Item -Path "Env:$name" -ErrorAction SilentlyContinue
        }
        else {
            Set-Item -Path "Env:$name" -Value $value
        }
    }
    if (Test-Path -LiteralPath $tempDirectory) {
        Remove-Item -LiteralPath $tempDirectory -Recurse -Force
    }
}
