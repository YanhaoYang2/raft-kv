#!/usr/bin/env python3
"""analyze.py - parse bench/probe output for raft-kv benchmark.

usage:
  analyze.py one <probe.csv> <kill_ms>        -> print leader-kill stall in ms
  analyze.py summary <results_dir>            -> print tables, write failover_summary.json
"""
import json
import os
import statistics
import sys


def load(path):
    rows = []
    with open(path) as f:
        next(f, None)
        for line in f:
            parts = line.strip().split(",")
            if len(parts) == 3:
                rows.append((int(parts[0]), int(parts[1]), int(parts[2])))
    return rows


def stall_of(path, kill_ms):
    rows = load(path)
    if not rows:
        return -1
    after = [r[1] for r in rows if r[1] >= kill_ms]
    if not after:
        return -1
    return int(min(after) - kill_ms)


def cmd_one(argv):
    print(stall_of(argv[0], int(argv[1])))
    return 0


def cmd_summary(argv):
    resdir = argv[0]
    trials = []
    with open(os.path.join(resdir, "failover.txt")) as f:
        for line in f:
            parts = line.strip().split()
            if len(parts) == 5 and parts[0] == "TRIAL":
                _, t, idx, kill_ms, csv = parts
                trials.append((int(t), int(idx), int(kill_ms), csv))

    print("== throughput / latency ==")
    print(f"{'mode':<6} {'thr':>4} {'ops':>9} {'ops/s':>10} {'p50ms':>8} {'p90ms':>8} {'p99ms':>9} {'p999ms':>9}")
    bench = []
    bpath = os.path.join(resdir, "bench.jsonl")
    if os.path.exists(bpath):
        for line in open(bpath):
            line = line.strip()
            if not line:
                continue
            d = json.loads(line)
            bench.append(d)
            print(f"{d['mode']:<6} {d['threads']:>4} {d['ops']:>9} {d['ops_per_sec']:>10.0f} "
                  f"{d['p50_ms']:>8.2f} {d['p90_ms']:>8.2f} {d['p99_ms']:>9.2f} {d['p999_ms']:>9.2f}")

    print("\n== leader-kill failover (probe writes every ~=1 RTT) ==")
    print(f"{'trial':>5} {'node':>4} {'stall_ms':>9} {'prev_rtt_ms':>11}  verdict")
    hits = []
    for t, idx, kill_ms, csv in trials:
        rows = load(csv)
        stall = stall_of(csv, kill_ms)
        before = [r[2] for r in rows if r[1] < kill_ms]
        prev_rtt = statistics.median(before) / 1000.0 if before else 0.0
        verdict = "LEADER" if stall > 100 else "follower"
        if verdict == "LEADER":
            hits.append(stall)
        print(f"{t:>5} {idx:>4} {stall:>9} {prev_rtt:>11.2f}  {verdict}")

    summary = {"leader_kills_ms": hits, "n": len(hits)}
    if hits:
        summary["median_ms"] = statistics.median(hits)
        summary["min_ms"] = min(hits)
        summary["max_ms"] = max(hits)
        print(f"\nleader-kill client stall: median {statistics.median(hits):.0f} ms "
              f"(min {min(hits)}, max {max(hits)}, n={len(hits)})")
    with open(os.path.join(resdir, "failover_summary.json"), "w") as f:
        json.dump(summary, f, indent=2)
    return 0


if __name__ == "__main__":
    if len(sys.argv) < 2:
        print(__doc__)
        sys.exit(1)
    if sys.argv[1] == "one":
        sys.exit(cmd_one(sys.argv[2:]))
    if sys.argv[1] == "summary":
        sys.exit(cmd_summary(sys.argv[2:]))
    print(__doc__)
    sys.exit(1)
