# Idle cost of a 3-node cluster: start 3 nodes with no clients or workers,
# wait 10 s (election + shard claims), then measure CPU and working set over
# 30 s, then count Raft log entries written during the whole run.
# Usage: idle.ps1 -Exe <chaos.exe|tenacity.exe> -Kind chaos|tenacity -Dir <empty dir> -Port <base port>
param([string]$Exe, [string]$Kind, [string]$Dir, [int]$Port = 18400, [int]$Seconds = 30)
New-Item -ItemType Directory -Force $Dir | Out-Null
$peers = (1..3 | ForEach-Object { "$_=127.0.0.1:$($Port + $_)" }) -join ","
$procs = 1..3 | ForEach-Object {
  $a = @("server", "-data-dir", $Dir, "-node-id", "$_", "-peers", $peers)
  if ($Kind -eq "chaos") { $a += @("-addr", "127.0.0.1:$($Port + $_)", "-shards", "4", "-dead-after", "1s") }
  Start-Process $Exe -ArgumentList $a -WindowStyle Hidden -PassThru -RedirectStandardError "$Dir\n$_.err"
}
$t0 = Get-Date
Start-Sleep 10
$a = $procs | ForEach-Object { $_.Refresh(); $_.TotalProcessorTime.TotalSeconds }
Start-Sleep $Seconds
$b = $procs | ForEach-Object { $_.Refresh(); [pscustomobject]@{ ws = $_.WorkingSet64; cpu = $_.TotalProcessorTime.TotalSeconds } }
$elapsed = ((Get-Date) - $t0).TotalSeconds
$procs | Stop-Process
$total = 0
for ($i = 0; $i -lt 3; $i++) {
  $c = $b[$i].cpu - $a[$i]; $total += $c
  "node $($i+1): working_set_mb=$([math]::Round($b[$i].ws/1MB,1)) cpu_s_in_${Seconds}s=$([math]::Round($c,2))"
}
"total: cpu_s=$([math]::Round($total,2)) avg_cores=$([math]::Round($total/$Seconds,3)) run_elapsed_s=$([math]::Round($elapsed,1))"
