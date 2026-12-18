param(
    [Parameter(Mandatory)]
    [ValidateSet("Start", "Stop")]
    [string]$Action
)

$ErrorActionPreference = "Stop"

$Root = (Resolve-Path "$PSScriptRoot/../..").Path
$Python = Join-Path $Root ".venv/Scripts/python.exe"
$RuntimeDir = Join-Path $Root "logs/runtime"
$StopFile = Join-Path $RuntimeDir "ai.stop"
$Stamp = Get-Date -Format "yyyyMMdd-HHmmss-fff"

$Project = "realtime-creator-intelligence"
$Ingestion = "creator-ingestion-runtime"
$Streaming = "creator-streaming-runtime"

$Services = @(
    "kafka",
    "mongodb",
    "kafka-exporter",
    "mongodb-exporter",
    "prometheus",
    "grafana"
)

New-Item -ItemType Directory -Path $RuntimeDir -Force |
    Out-Null


function Invoke-DockerCommand {
    param([string[]]$Arguments)

    & docker @Arguments

    if ($LASTEXITCODE -ne 0) {
        throw "Docker command failed: $($Arguments -join ' ')"
    }
}


function Get-RunningService {
    param([string]$Service)

    Invoke-DockerCommand @(
        "ps",
        "--filter", "label=com.docker.compose.project=$Project",
        "--filter", "label=com.docker.compose.service=$Service",
        "--format", "{{.Names}}"
    )
}


function Assert-RuntimeContainers {
    foreach ($pair in @(
        @{ Service = "ingestion"; Name = $Ingestion },
        @{ Service = "streaming"; Name = $Streaming }
    )) {
        $containers = @(Get-RunningService $pair.Service)

        foreach ($container in $containers) {
            if ($container -ne $pair.Name) {
                throw "Unexpected active container: $container"
            }
        }
    }
}


function Remove-StoppedRuntime {
    param(
        [string]$Name,
        [string]$Service
    )

    $all = @(Invoke-DockerCommand @(
        "ps", "-a", "--format", "{{.Names}}"
    ))

    if ($Name -notin $all) {
        return
    }

    $owned = @(Invoke-DockerCommand @(
        "ps", "-a",
        "--filter", "label=com.docker.compose.project=$Project",
        "--filter", "label=com.docker.compose.service=$Service",
        "--format", "{{.Names}}"
    ))

    if ($Name -notin $owned) {
        throw "Container name collision: $Name"
    }

    if ($Name -in @(Get-RunningService $Service)) {
        throw "Container is already running: $Name"
    }

    Invoke-DockerCommand @("rm", $Name)
}


function Get-ManagedProcess {
    param([string]$Name)

    $statePath = Join-Path $RuntimeDir "$Name.json"

    if (-not (Test-Path -LiteralPath $statePath)) {
        return
    }

    $state = Get-Content -LiteralPath $statePath -Raw |
        ConvertFrom-Json

    $process = Get-Process -Id $state.Pid `
        -ErrorAction SilentlyContinue

    if (-not $process) {
        return
    }

    if (
        $process.StartTime.ToUniversalTime().ToString("o") `
            -ne ([datetime]$state.StartTime).ToUniversalTime().ToString("o")
    ) {
        return
    }

    return $process
}


function Start-ManagedProcess {
    param(
        [string]$Name,
        [string]$Executable,
        [string[]]$Arguments
    )

    if (Get-ManagedProcess $Name) {
        throw "Process is already running: $Name"
    }

    $process = Start-Process `
        -FilePath $Executable `
        -ArgumentList $Arguments `
        -WorkingDirectory $Root `
        -WindowStyle Hidden `
        -RedirectStandardOutput "$RuntimeDir/$Name-$Stamp.out.log" `
        -RedirectStandardError "$RuntimeDir/$Name-$Stamp.err.log" `
        -PassThru

    @{
        Pid = $process.Id
        StartTime = $process.StartTime.ToUniversalTime().ToString("o")
    } | ConvertTo-Json |
        Set-Content -LiteralPath "$RuntimeDir/$Name.json"

    Write-Host "$Name started. PID: $($process.Id)"
}


function Stop-ManagedTree {
    param([string]$Name)

    $process = Get-ManagedProcess $Name

    if (-not $process) {
        return
    }

    & taskkill /PID $process.Id /T /F | Out-Null

    if ($LASTEXITCODE -ne 0) {
        throw "Could not stop process: $Name"
    }

    Write-Host "$Name stopped."
}


function Test-Port {
    param([int]$Port)

    return @(
        Get-NetTCPConnection `
            -LocalPort $Port `
            -State Listen `
            -ErrorAction SilentlyContinue
    ).Count -gt 0
}


function Wait-Http {
    param(
        [string]$Uri,
        [int]$TimeoutSeconds = 120
    )

    $deadline = (Get-Date).AddSeconds($TimeoutSeconds)

    while ((Get-Date) -lt $deadline) {
        try {
            $status = & curl.exe --noproxy "*" --silent `
                --output NUL --write-out "%{http_code}" `
                --max-time 5 $Uri

            if ($LASTEXITCODE -eq 0 -and $status -eq "200") {
                return
            }
        }
        catch {
        }

        Start-Sleep -Seconds 2
    }

    throw "Readiness timeout: $Uri"
}


function Wait-ContainerLog {
    param(
        [string]$Name,
        [string]$Marker,
        [int]$TimeoutSeconds = 180
    )

    $deadline = (Get-Date).AddSeconds($TimeoutSeconds)

    while ((Get-Date) -lt $deadline) {
        $running = Invoke-DockerCommand @(
            "inspect", "--format", "{{.State.Running}}", $Name
        )

        $logs = & docker logs --tail 150 $Name 2>&1 |
            Out-String

        if ($running -ne "true") {
            Write-Host $logs
            throw "Container terminated: $Name"
        }

        if ($logs.Contains($Marker)) {
            Write-Host "$Name readiness: PASS"
            return
        }

        Start-Sleep -Seconds 3
    }

    throw "Container readiness timeout: $Name"
}


function Invoke-SparkDrain {
    Write-Host "Draining available Kafka records..."

    Invoke-DockerCommand @(
        "compose", "run",
        "--rm", "--no-deps", "-T",
        "streaming",
        "python", "-m", "src.streaming.main", "--drain"
    )
}


function Start-OllamaRuntime {
    if (-not (Test-Port 11434)) {
        $ollama = (Get-Command ollama -ErrorAction Stop).Source

        Start-ManagedProcess "ollama" $ollama @("serve")
    }

    Wait-Http "http://127.0.0.1:11434/api/tags"

    $body = & curl.exe --noproxy "*" --silent --fail `
        --max-time 5 "http://127.0.0.1:11434/api/tags"

    if ($LASTEXITCODE -ne 0) {
        throw "Could not retrieve Ollama models."
    }

    $models = ($body -join "`n") | ConvertFrom-Json

    $model = & $Python -c `
        "from src.insights.llm import DEFAULT_MODEL; print(DEFAULT_MODEL)"

    if ($LASTEXITCODE -ne 0) {
        throw "Could not determine the configured model."
    }

    if ($model -notin $models.models.name) {
        throw "Required Ollama model unavailable: $model"
    }

    Write-Host "Ollama readiness: PASS"
}


function Start-Runtime {
    Assert-RuntimeContainers

    foreach ($service in @("ingestion", "streaming")) {
        if (@(Get-RunningService $service).Count -gt 0) {
            throw "$service is already running. Stop the runtime first."
        }
    }

    foreach ($name in @("ai-worker", "dashboard")) {
        if (Get-ManagedProcess $name) {
            throw "$name is already running."
        }
    }

    foreach ($port in @(8001, 8501)) {
        if (Test-Port $port) {
            throw "Local port already occupied: $port"
        }
    }

    if (-not (Test-Path -LiteralPath $Python)) {
        throw "Python virtual environment unavailable."
    }

    Remove-StoppedRuntime $Ingestion "ingestion"
    Remove-StoppedRuntime $Streaming "streaming"

    Remove-Item -LiteralPath $StopFile `
        -Force -ErrorAction SilentlyContinue

    Invoke-DockerCommand @(
        "compose", "config", "--quiet"
    )

    Invoke-DockerCommand @(
        "compose",
        "--profile", "ingestion",
        "--profile", "streaming",
        "--profile", "monitoring",
        "build", "ingestion", "streaming", "mongodb-exporter"
    )

    Invoke-DockerCommand (@(
        "compose", "--profile", "monitoring",
        "up", "-d", "--wait", "--wait-timeout", "240"
    ) + $Services)

    Invoke-SparkDrain

    Invoke-DockerCommand @(
        "compose", "run", "-d",
        "--no-deps", "--use-aliases",
        "--name", $Streaming,
        "streaming",
        "python", "-m", "src.streaming.main", "--run"
    )

    Wait-ContainerLog $Streaming "Streaming pipeline: RUNNING"

    Start-OllamaRuntime

    Start-ManagedProcess "ai-worker" $Python @(
        "-u", "-m", "src.insights.main",
        "--run", "--source", "twitch",
        "--stop-file", "logs/runtime/ai.stop"
    )

    Wait-Http "http://127.0.0.1:8001/metrics"

    Start-ManagedProcess "dashboard" $Python @(
        "-u", "-m", "streamlit", "run",
        "src/dashboard/app.py",
        "--server.address", "127.0.0.1",
        "--server.port", "8501",
        "--server.headless", "true",
        "--browser.gatherUsageStats", "false"
    )

    Wait-Http "http://127.0.0.1:8501/_stcore/health"

    Invoke-DockerCommand @(
        "compose", "run", "-d",
        "--no-deps", "--use-aliases",
        "--name", $Ingestion,
        "ingestion",
        "python", "-m", "src.ingestion.main", "--run"
    )

    Wait-ContainerLog $Ingestion "Dynamic ingestion gateway started."

    Write-Host ""
    Write-Host "CREATOR INTELLIGENCE RUNTIME STARTED" -ForegroundColor Green
    Write-Host "Streamlit:  http://127.0.0.1:8501"
    Write-Host "Grafana:    http://127.0.0.1:3000"
    Write-Host "Prometheus: http://127.0.0.1:9090"
    Write-Host "Logs:       $RuntimeDir"
}


function Stop-RuntimeContainer {
    param(
        [string]$Name,
        [string]$Service,
        [int]$TimeoutSeconds
    )

    if ($Name -notin @(Get-RunningService $Service)) {
        return
    }

    Invoke-DockerCommand @(
        "stop", "--time", "$TimeoutSeconds", $Name
    )

    & docker logs --timestamps $Name 2>&1 |
        Out-File "$RuntimeDir/$Name-$Stamp.log" -Encoding utf8

    $exitCode = Invoke-DockerCommand @(
        "inspect", "--format", "{{.State.ExitCode}}", $Name
    )

    if ($exitCode -ne "0") {
        Write-Warning "$Name exited with code $exitCode. Check logs."
    }
}


function Stop-AiWorker {
    $process = Get-ManagedProcess "ai-worker"

    if (-not $process) {
        return
    }

    New-Item -ItemType File -Path $StopFile -Force |
        Out-Null

    Wait-Process -InputObject $process -Timeout 180

    if (Test-Port 8001) {
        throw "AI worker port is still active."
    }

    Remove-Item -LiteralPath $StopFile `
        -Force -ErrorAction SilentlyContinue

    Write-Host "AI worker stopped."
}


function Stop-Runtime {
    Assert-RuntimeContainers

    if ((Test-Port 8001) -and -not (Get-ManagedProcess "ai-worker")) {
        throw "Unmanaged AI worker detected. Stop it manually first."
    }

    if ((Test-Port 8501) -and -not (Get-ManagedProcess "dashboard")) {
        throw "Unmanaged dashboard detected. Stop it manually first."
    }

    Stop-RuntimeContainer $Ingestion "ingestion" 120
    Stop-RuntimeContainer $Streaming "streaming" 90

    if (
        @(Get-RunningService "kafka").Count -gt 0 -and
        @(Get-RunningService "mongodb").Count -gt 0
    ) {
        Invoke-SparkDrain
    }
    else {
        Write-Warning "Kafka or MongoDB unavailable. Drain skipped."
    }

    Stop-AiWorker
    Stop-ManagedTree "dashboard"
    Stop-ManagedTree "ollama"

    Invoke-DockerCommand (@(
        "compose", "--profile", "monitoring", "stop"
    ) + $Services)

    Write-Host ""
    Write-Host "CREATOR INTELLIGENCE RUNTIME STOPPED" -ForegroundColor Green
    Write-Host "MongoDB data, Kafka data and Spark checkpoints preserved."
}


$lockPath = Join-Path $RuntimeDir "runtime.lock"

$lock = [System.IO.File]::Open(
    $lockPath,
    [System.IO.FileMode]::OpenOrCreate,
    [System.IO.FileAccess]::ReadWrite,
    [System.IO.FileShare]::None
)

Push-Location $Root

try {
    if ($Action -eq "Start") {
        Start-Runtime
    }
    else {
        Stop-Runtime
    }
}
finally {
    Pop-Location
    $lock.Dispose()
}
