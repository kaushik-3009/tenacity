param([string]$Out)
"t,pid,role,ws_mb,priv_mb,cpu_s" | Out-File -Encoding utf8 $Out
$t0 = Get-Date
while ($true) {
  $t = [math]::Round(((Get-Date) - $t0).TotalSeconds,1)
  $ps = Get-CimInstance Win32_Process -Filter "Name='chaos.exe'"
  foreach ($p in $ps) {
    $role = if ($p.CommandLine -match ' server') {'server'} elseif ($p.CommandLine -match ' worker') {'worker'} else {'driver'}
    $cpu = ([double]$p.KernelModeTime + [double]$p.UserModeTime) / 1e7
    "$t,$($p.ProcessId),$role,$([math]::Round($p.WorkingSetSize/1MB,1)),$([math]::Round($p.PrivatePageCount/1MB,1)),$([math]::Round($cpu,2))" | Out-File -Append -Encoding utf8 $Out
  }
  Start-Sleep -Milliseconds 1000
}
