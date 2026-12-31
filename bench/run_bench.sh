#!/usr/bin/env bash
# run_bench.sh - throughput/latency + leader-kill failover benchmark for raft-kv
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
clean_state() {
  rm -f test.conf raftstatePersist*.txt snapshotPersist*.txt
}

start_cluster() {
  clean_state
  ./raftCoreRun -n 3 -f test.conf > cluster.log 2>&1 &
  LAUNCHER=$!
  for _ in $(seq 1 25); do
    if timeout 3 "$BENCH" --config test.conf --mode prefill --keys 1 >/dev/null 2>&1; then
      return 0
    fi
    sleep 1
  done
  echo "cluster not ready" >&2
  tail -5 cluster.log >&2
  return 1
}

{
  echo "hostname: $(hostname)"
  echo "cpu: $(nproc) vCPU, $(grep -m1 'model name' /proc/cpuinfo | cut -d: -f2 | sed 's/^ //')"
  echo "mem: $(free -m | awk '/Mem:/{print $2" MB total, "$7" MB available"}')"
  echo "kernel: $(uname -sr)"
  echo "compiler: $(g++ --version | head -1)"
  echo "started_utc: $(date -u +%FT%TZ)"
} > "$RES/env.txt"

rm -f "$RES/bench.jsonl"
for mode in put get mixed; do
  for thr in 1 8 32; do
    kill_cluster
    start_cluster || continue
    "$BENCH" --config test.conf --mode "$mode" --threads "$thr" --read-pct 90 \
      --keys 200 --warmup 3 --duration 10 >> "$RES/bench.jsonl"
    echo "bench done: $mode threads=$thr"
  done
done

kill_cluster
rm -f "$RES/failover.txt" "$RES/probe_"*.csv
t=0
hits=0
while [ "$hits" -lt 5 ] && [ "$t" -lt 18 ]; do
  t=$((t + 1))
  kill_cluster
  clean_state
  ./raftCoreRun -n 3 -f test.conf > cluster.log 2>&1 &
  launcher=$!
  ok=0
  for _ in $(seq 1 25); do
    if timeout 3 "$BENCH" --config test.conf --mode prefill --keys 1 >/dev/null 2>&1; then
      ok=1
      break
    fi
    sleep 1
  done
  [ "$ok" = "1" ] || { echo "trial $t: cluster not ready" >> "$RES/failover.txt"; continue; }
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
  stall=$(python3 "$ROOT/bench/analyze.py" one "$RES/probe_$t.csv" "$kt")
  echo "trial $t killed node$idx stall_ms=$stall" >> "$RES/failover.txt"
  if [ "$stall" -gt 100 ] 2>/dev/null; then hits=$((hits + 1)); fi
  echo "failover trial $t killed node$idx stall_ms=$stall (leader hits=$hits)"
done

kill_cluster
clean_state
python3 "$ROOT/bench/analyze.py" summary "$RES" > "$RES/summary.txt"
echo "ALL DONE"
