#!/usr/bin/env bash
# Mutation testing for the Raft simulator: plant a known bug in
# internal/raft/raft.go, run N seeds, report whether the simulator caught
# it, restore the file. Usage: scripts/mutate-raft.sh [seeds]
set -u
SEEDS=${1:-2000}
F=internal/raft/raft.go
BAK=$(mktemp)
cp "$F" "$BAK"
trap 'cp "$BAK" "$F"; rm -f "$BAK"' EXIT

mutate() { # name, perl substitution
  cp "$BAK" "$F"
  perl -0pi -e "$2" "$F"
  if cmp -s "$BAK" "$F"; then echo "== $1: PATTERN DID NOT APPLY"; return; fi
  go build -o bin/raftsim-mut.exe ./cmd/raftsim || { echo "== $1: build failed"; return; }
  echo "== $1"
  ./bin/raftsim-mut.exe -seeds "$SEEDS" -parallel "${PARALLEL:-2}" | grep -E "^(failed seeds|   seed=)" | head -3
}

mutate "figure8-commit-old-term" 's/if idx > n\.commit && n\.st\.Term\(idx\) == n\.term \{/if idx > n.commit {/'
mutate "vote-ignores-log-up-to-date" 's/upToDate := m.LastTerm > lastTerm/upToDate := true || m.LastTerm > lastTerm/'
mutate "follower-commit-past-last-new" 's/if c := min\(m\.Commit, lastNew\); c > n\.commit \{/if c := min(m.Commit, n.st.LastIndex()); c > n.commit {/'
mutate "vote-not-persisted" 's/\t\tn\.vote = m\.From\n\t\tn\.persist\(\) \/\/ the vote must be durable before it is announced\n/\t\tn.vote = m.From\n/'
mutate "truncate-on-every-append" 's/\tfor i, e := range m\.Entries \{\n\t\tif e\.Index <= last \{\n\t\t\tif n\.st\.Term\(e\.Index\) == e\.Term \{\n\t\t\t\tcontinue\n\t\t\t\}\n\t\t\}\n\t\tn\.st\.Append\(m\.Entries\[i:\]\)\n\t\tbreak\n\t\}/\tif len(m.Entries) > 0 {\n\t\tn.st.Append(m.Entries)\n\t}/'

# Snapshot mutations (ADR-0016, EVIDENCE E20):
mutate "snapshot-installed-not-restored" 's/(\t\tn\.st\.InstallSnapshot\(snap\)\n\t\tn\.commit = snap\.Index\n\t\tn\.persist\(\)\n)\t\tn\.pendingSnap = &snap\n/$1/'
mutate "install-stale-snapshot" 's/\tcase snap\.Index <= n\.commit:\n/\tcase false:\n/'
mutate "snapshot-wrong-term" 's/Snapshot\{Index: index, Term: n\.st\.Term\(index\), Data: data\}/Snapshot{Index: index, Term: n.term, Data: data}/'
mutate "ack-last-index-not-commit" 's/n\.send\(Message\{Type: MsgAppResp, To: m\.From, Index: n\.commit\}\)\n\t\treturn/n.send(Message{Type: MsgAppResp, To: m.From, Index: n.st.LastIndex()})\n\t\treturn/'
rm -f bin/raftsim-mut.exe
