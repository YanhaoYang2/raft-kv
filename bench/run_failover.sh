#!/usr/bin/env bash
# run_failover.sh - leader-kill failover measurement (probe client; SIGPIPE-safe bench)
set -u
ROOT=$HOME/raft-bench
RUN=$ROOT/run
BENCH=$ROOT/bin/bench
RES=$ROOT/results
mkdir -p "$RUN" "$RES"
cd "$RUN" || exit 1
cp -f "$ROOT/bin/raftCoreRun" ./raftCoreRun
chmod +x ./raftCoreRun

kill_cluster() {
  pkill -9 -f "^[.]/raftCoreRun" 2>/dev/null
  sleep 1
}

t=0
hits=0
rm -f "$RES/failover.txt" "$RES"/probe_*.csv
while [ "$hits" -lt 5 ] && [ "$t" -lt 15 ]; do
  t=$((t + 1))
  kill_cluster
  rm -f test.conf raftstatePersist*.txt snapshotPersist*.txt
  ./raftCoreRun -n 3 -f test.conf > cluster.log 2>&1 &
  launcher=$!
  ok=0
  for _ in $(seq 1 30); do
    if timeout 3 "$BENCH" --config test.conf --mode prefill --keys 1 >/dev/null 2>&1; then
      ok=1
      break
    fi
    sleep 1
  done
  if [ "$ok" != "1" ]; then
    echo "trial $t: cluster not ready" >> "$RES/failover.txt"
    continue
  fi
  mapfile -t kids < <(pgrep -P "$launcher" | sort -n)
  if [ "${#kids[@]}" -lt 3 ]; then
    echo "trial $t: only ${#kids[@]} nodes" >> "$RES/failover.txt"
    continue
  fi
  idx=$(( (t - 1) % 3 ))
  "$BENCH" --config test.conf --mode probe --duration 10 --csv "$RES/probe_$t.csv" >/dev/null 2>&1 &
  bpid=$!
  sleep 4
  kt=$(date +%s%3N)
  echo "TRIAL $t $idx $kt $RES/probe_$t.csv" >> "$RES/failover.txt"
  kill -9 "${kids[$idx]}" 2>/dev/null
  wait "$bpid"
  rc=$?
  stall=$(python3 "$ROOT/bench/analyze.py" one "$RES/probe_$t.csv" "$kt")
  echo "trial $t killed node$idx rc=$rc stall_ms=$stall" >> "$RES/failover.txt"
  if [ "$stall" -gt 100 ] 2>/dev/null; then hits=$((hits + 1)); fi
  echo "failover trial $t killed node$idx probe_rc=$rc stall_ms=$stall (leader hits=$hits)"
done

kill_cluster
rm -f test.conf raftstatePersist*.txt snapshotPersist*.txt
python3 "$ROOT/bench/analyze.py" summary "$RES" > "$RES/summary.txt"
echo "FAILOVER DONE"
