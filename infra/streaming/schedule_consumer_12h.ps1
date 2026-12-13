<#
.SYNOPSIS
    Registers a Windows Scheduled Task that runs the NYC 311 Spark Streaming Consumer
    every 12 hours in `--mode available-now` (drains all unread Kafka offsets since the
    last Spark checkpoint, writes Parquet + aggregations, commits checkpoint, and exits).
.EXAMPLE
    .\infra\streaming\schedule_consumer_12h.ps1 -Storage hdfs -PythonExe "C:\Users\youse\nyc311_venv\Scripts\python.exe"
#>
param(
    [ValidateSet("hdfs", "local")]
    [string]$Storage = "hdfs",
    [string]$PythonExe = "python",
    [string]$TaskName = "NYC311_Spark_Streaming_Consumer_12h"
)

$ErrorActionPreference = "Stop"
$RepoRoot = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
$ScriptPath = Join-Path $RepoRoot "src\streaming\spark_consumer.py"
$ConfigPath = Join-Path $RepoRoot "config\spark_config.yaml"

$Args = "`"$ScriptPath`" --config `"$ConfigPath`" --storage $Storage --mode available-now"

$Action = New-ScheduledTaskAction -Execute $PythonExe -Argument $Args -WorkingDirectory $RepoRoot
$Trigger = New-ScheduledTaskTrigger -Once -At (Get-Date).AddMinutes(1) -RepetitionInterval (New-TimeSpan -Hours 12)
$Settings = New-ScheduledTaskSettingsSet -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -StartWhenAvailable

Register-ScheduledTask `
    -TaskName $TaskName `
    -Action $Action `
    -Trigger $Trigger `
    -Settings $Settings `
    -Description "Consumes NYC 311 Kafka topic every 12 hours via Spark Structured Streaming with checkpointing." `
    -Force

Write-Host "Scheduled Task '$TaskName' registered to run every 12 hours."
Write-Host "Command: $PythonExe $Args"
Write-Host "To remove later: Unregister-ScheduledTask -TaskName '$TaskName' -Confirm:`$false"
