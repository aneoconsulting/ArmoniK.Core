<#
.SYNOPSIS
  End-to-end test of the standalone host (Standalone/src), for Windows.

.DESCRIPTION
  PowerShell counterpart of tools/standalone-e2e.sh, which tests the same journey on Linux.

  Builds and starts the standalone host with SLOTS compute slots, starts one worker of the repository per slot,
  runs the matching client, then stops everything. Fails when the client fails, when a compute slot does not start,
  or when the standalone host logs an error.

  Environment:
    SLOTS          number of compute slots and workers (default: 2; at most 9 with tcp)
    SOCKET_TYPE    channel between each agent and its worker: unixdomainsocket or tcp (default: unixdomainsocket)
    RUN_DIR        folder of the data and logs (default: a new temporary folder; keep it short, it holds the sockets)
    START_TIMEOUT  seconds to wait for the host and the slots to start (default: 120)
    CLIENT_TIMEOUT seconds to wait for the client (default: 600)
    NO_BUILD       set to 1 to skip the build
    Any HtcMock__* or BenchOptions__* variable is passed to the client.

.EXAMPLE
  pwsh tools/standalone-e2e.ps1 htcmock
#>
param(
  [Parameter(Mandatory = $true)]
  [ValidateSet('htcmock', 'bench')]
  [string] $Worker
)

$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest

switch ($Worker) {
  'htcmock' {
    $WorkerProject = 'Tests/HtcMock/Server/src'
    $ClientProject = 'Tests/HtcMock/Client/src'
  }
  'bench' {
    $WorkerProject = 'Tests/Bench/Server/src'
    $ClientProject = 'Tests/Bench/Client/src'
  }
}

function Get-Setting([string] $Name, [string] $Default) {
  $value = [Environment]::GetEnvironmentVariable($Name)
  if ([string]::IsNullOrEmpty($value)) { $Default } else { $value }
}

$Root = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
$Slots = [int] (Get-Setting 'SLOTS' '2')
$SocketType = (Get-Setting 'SOCKET_TYPE' 'unixdomainsocket').ToLowerInvariant()
$RunDir = Get-Setting 'RUN_DIR' (Join-Path ([IO.Path]::GetTempPath()) ([IO.Path]::GetRandomFileName()))
$StartTimeout = [int] (Get-Setting 'START_TIMEOUT' '120')
$ClientTimeout = [int] (Get-Setting 'CLIENT_TIMEOUT' '600')
$NoBuild = (Get-Setting 'NO_BUILD' '0') -eq '1'

if ($SocketType -notin 'unixdomainsocket', 'tcp') {
  throw "SOCKET_TYPE must be unixdomainsocket or tcp, not '$SocketType'"
}
# The TCP ports are 1<slot>080 and 1<slot>081: a slot index of two digits would give an invalid port
if ($SocketType -eq 'tcp' -and $Slots -gt 9) {
  throw "SLOTS must be at most 9 with tcp, not $Slots"
}

$DataDir = Join-Path $RunDir 'data'
$LogDir = Join-Path $RunDir 'logs'
New-Item -ItemType Directory -Force -Path $DataDir, $LogDir | Out-Null
$DataDir = (Resolve-Path $DataDir).Path

# Start `dotnet run` in a project folder, with extra environment variables, its output in $LogDir/<Name>.log and
# its error output in $LogDir/<Name>.err.log. cmd.exe redirects the output: with the redirection of Start-Process,
# every log line costs about a tick of the Windows timer (15.6 ms), which makes a run about 10 times slower.
function Start-Project([string] $Project, [string] $Name, [hashtable] $Environment) {
  $saved = @{}
  foreach ($key in $Environment.Keys) {
    $saved[$key] = [Environment]::GetEnvironmentVariable($key)
    [Environment]::SetEnvironmentVariable($key, $Environment[$key])
  }
  try {
    $command = 'dotnet run --no-build --no-launch-profile > "{0}" 2> "{1}"' -f (Join-Path $LogDir "$Name.log"), (Join-Path $LogDir "$Name.err.log")
    $process = Start-Process -FilePath 'cmd.exe' -ArgumentList '/d', '/c', $command `
      -WorkingDirectory (Join-Path $Root $Project) -NoNewWindow -PassThru
    # Keep a handle on the process, without which its exit code is lost once it exits
    $null = $process.Handle
    $process
  }
  finally {
    foreach ($key in $saved.Keys) {
      [Environment]::SetEnvironmentVariable($key, $saved[$key])
    }
  }
}

# cmd.exe starts `dotnet run`, which starts the application as a child process: stop the whole tree
function Stop-Project($Process) {
  if (-not $Process.HasExited) {
    try { $Process.Kill($true) }
    catch [InvalidOperationException], [ComponentModel.Win32Exception] {
      # The process exited, or is exiting, between the check and the kill
    }
  }
  $null = $Process.WaitForExit(30000)
}

function Get-ChannelEnvironment([int] $Slot) {
  if ($SocketType -eq 'tcp') {
    @{
      ComputePlane__WorkerChannel__Address    = "http://localhost:1${Slot}080"
      ComputePlane__WorkerChannel__SocketType = 'Tcp'
      ComputePlane__AgentChannel__Address     = "http://localhost:1${Slot}081"
      ComputePlane__AgentChannel__SocketType  = 'Tcp'
    }
  }
  else {
    $slotDir = Join-Path $DataDir "slot$Slot"
    @{
      ComputePlane__WorkerChannel__Address    = Join-Path $slotDir 'worker.sock'
      ComputePlane__WorkerChannel__SocketType = 'UnixDomainSocket'
      ComputePlane__AgentChannel__Address     = Join-Path $slotDir 'agent.sock'
      ComputePlane__AgentChannel__SocketType  = 'UnixDomainSocket'
    }
  }
}

# Count the distinct slots that started: a slot that restarts logs the message again
function Get-StartedSlots {
  $log = Join-Path $LogDir 'standalone.log'
  if (-not (Test-Path $log)) { return 0 }
  $slots = Get-Content $log | Where-Object { $_ -clike '*Compute slot {Slot} started*' } | ForEach-Object {
    if ($_ -cmatch '"Slot":(\d+)') { $Matches[1] }
  }
  @($slots | Sort-Object -Unique).Count
}

$processes = [System.Collections.Generic.List[object]]::new()
$failed = $true

try {
  if (-not $NoBuild) {
    foreach ($project in 'Standalone/src', $WorkerProject, $ClientProject) {
      dotnet build (Join-Path $Root $project)
      if ($LASTEXITCODE -ne 0) { throw "The build of $project failed" }
    }
  }

  $hostEnvironment = @{
    Standalone__Slots      = "$Slots"
    Standalone__DataFolder = $DataDir
  }
  if ($SocketType -eq 'tcp') {
    $hostEnvironment['Standalone__SocketType'] = 'Tcp'
    $hostEnvironment['Standalone__WorkerAddress'] = 'http://localhost:1{slot}080'
    $hostEnvironment['Standalone__AgentAddress'] = 'http://localhost:1{slot}081'
  }

  Write-Host "Starting the standalone host with $Slots slots over $SocketType, data in $DataDir"
  $standalone = Start-Project 'Standalone/src' 'standalone' $hostEnvironment
  $processes.Add($standalone)

  for ($slot = 0; $slot -lt $Slots; $slot++) {
    Write-Host "Starting the $Worker worker of slot $slot"
    New-Item -ItemType Directory -Force -Path (Join-Path $DataDir "slot$slot") | Out-Null
    $processes.Add((Start-Project $WorkerProject "worker$slot" (Get-ChannelEnvironment $slot)))
  }

  Write-Host "Waiting for the $Slots compute slots to start"
  $deadline = (Get-Date).AddSeconds($StartTimeout)
  while ((Get-StartedSlots) -lt $Slots) {
    if ((Get-Date) -ge $deadline) { throw "The compute slots did not start within ${StartTimeout}s" }
    if ($standalone.HasExited) { throw 'The standalone host exited' }
    Start-Sleep -Seconds 1
  }

  Write-Host "Running the $Worker client"
  $clientStart = Get-Date
  $client = Start-Project $ClientProject 'client' @{ GrpcClient__Endpoint = 'http://localhost:5001' }
  $processes.Add($client)
  if (-not $client.WaitForExit($ClientTimeout * 1000)) {
    throw "The $Worker client did not end within ${ClientTimeout}s"
  }
  $client.WaitForExit()
  if ($client.ExitCode -ne 0) { throw "The $Worker client failed with exit code $($client.ExitCode)" }
  Write-Host ("The $Worker client succeeded in {0:N1}s" -f ((Get-Date) - $clientStart).TotalSeconds)

  $errors = @(Select-String -Path (Join-Path $LogDir 'standalone.log') -Pattern '"@l":"(Error|Fatal)"' -CaseSensitive)
  if ($errors.Count -ne 0) {
    Write-Host "The standalone host logged $($errors.Count) errors:"
    $errors | Select-Object -First 20 | ForEach-Object { Write-Host $_.Line }
    throw 'The standalone host logged errors'
  }
  Write-Host 'No error in the logs of the standalone host'
  $failed = $false
}
finally {
  foreach ($process in $processes) { Stop-Project $process }
  if ($failed) {
    foreach ($log in Get-ChildItem -Path $LogDir -Filter '*.log') {
      Write-Host "===== $($log.FullName) (last 200 lines) ====="
      Get-Content $log.FullName -Tail 200 | ForEach-Object { Write-Host $_ }
    }
  }
  Write-Host "Logs in $LogDir"
}
