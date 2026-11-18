#!/bin/sh
# Summarize a sample.ps1 CSV: elapsed, peak total working set, per-role peaks,
# CPU-seconds per role (each process's last sampled cumulative CPU, summed).
sed 's/^\xEF\xBB\xBF//' "$1" | tr -d '\r' | awk -F, 'NR>1{
  tot[$1]+=$4; byrole[$1","$3]+=$4
  if($4>maxws[$3]) maxws[$3]=$4
  if($6>cpu[$2]) {cpu[$2]=$6; role[$2]=$3}
  if($1>T) T=$1 }
  END{
   m=0; for(k in tot) if(tot[k]>m) m=tot[k]
   for(k in byrole){split(k,a,","); if(byrole[k]>pk[a[2]]) pk[a[2]]=byrole[k]}
   printf "elapsed %.0fs  peak total working set %.0f MB\n", T, m
   for(r in maxws) printf "  %s: max per-process %.0f MB, peak role total %.0f MB\n", r, maxws[r], pk[r]
   for(p in cpu) c[role[p]]+=cpu[p]
   for(r in c) printf "  %s: %.1f CPU-seconds (avg %.2f cores)\n", r, c[r], c[r]/T
  }'
