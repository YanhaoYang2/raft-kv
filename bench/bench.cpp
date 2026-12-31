// bench.cpp - closed-loop benchmark client for raft-kv (uses the project's own Clerk)
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <csignal>
#include <cstring>
#include <iostream>
#include <random>
#include <string>
#include <thread>
#include <vector>

#include "clerk.h"

using Clock = std::chrono::steady_clock;

static int64_t epoch_ms() {
  return std::chrono::duration_cast<std::chrono::milliseconds>(
             std::chrono::system_clock::now().time_since_epoch())
      .count();
}

struct Opts {
  std::string config = "test.conf";
  std::string mode = "mixed";  // prefill | probe | put | get | mixed
  std::string csv = "";
  int threads = 16;
  int readPct = 90;
  int keys = 1000;
  double warmup = 5.0;
  double duration = 15.0;
  int seed = 12345;
};

static std::string makeVal(int i) {
  std::string v = "value-" + std::to_string(i) + "-";
  v.append(48, 'x');
  return v;
}

static int doPrefill(const Opts &o) {
  Clerk c;
  c.Init(o.config);
  for (int i = 0; i < o.keys; i++) c.Put("k" + std::to_string(i), makeVal(i));
  std::printf("prefill done keys=%d\n", o.keys);
  std::fflush(stdout);
  return 0;
}

static int doProbe(const Opts &o) {
  Clerk c;
  c.Init(o.config);
  FILE *f = std::fopen(o.csv.c_str(), "w");
  if (!f) {
    std::perror("open csv");
    return 1;
  }
  std::fprintf(f, "start_ms,end_ms,dur_us\n");
  auto t_end = Clock::now() + std::chrono::duration<double>(o.duration);
  int i = 0;
  while (Clock::now() < t_end) {
    int64_t s = epoch_ms();
    auto a = Clock::now();
    c.Put("probe", std::to_string(i++));
    auto b = Clock::now();
    int64_t e = epoch_ms();
    long us = std::chrono::duration_cast<std::chrono::microseconds>(b - a).count();
    std::fprintf(f, "%lld,%lld,%ld\n", (long long)s, (long long)e, us);
    std::fflush(f);
  }
  std::fflush(f);
  std::fclose(f);
  return 0;
}

static double pct(const std::vector<uint32_t> &v, double p) {
  if (v.empty()) return 0.0;
  size_t idx = (size_t)((p / 100.0) * (double)(v.size() - 1));
  return (double)v[idx] / 1000.0;
}

int main(int argc, char **argv) {
  signal(SIGPIPE, SIG_IGN);  // leader kill closes the socket; survive the write
  Opts o;
  for (int i = 1; i < argc; i++) {
    std::string a = argv[i];
    auto next = [&]() -> std::string { return (i + 1 < argc) ? argv[++i] : ""; };
    if (a == "--config") o.config = next();
    else if (a == "--mode") o.mode = next();
    else if (a == "--csv") o.csv = next();
    else if (a == "--threads") o.threads = std::atoi(next().c_str());
    else if (a == "--read-pct") o.readPct = std::atoi(next().c_str());
    else if (a == "--keys") o.keys = std::atoi(next().c_str());
    else if (a == "--warmup") o.warmup = std::atof(next().c_str());
    else if (a == "--duration") o.duration = std::atof(next().c_str());
    else if (a == "--seed") o.seed = std::atoi(next().c_str());
  }
  if (o.mode == "prefill") return doPrefill(o);
  if (o.mode == "probe") return doProbe(o);

  // prefill key space with one Clerk
  {
    Clerk c;
    c.Init(o.config);
    for (int i = 0; i < o.keys; i++) c.Put("k" + std::to_string(i), makeVal(i));
  }

  const int T = o.threads;
  std::vector<std::vector<uint32_t>> lats(T);
  std::vector<uint64_t> ops(T, 0);
  std::atomic<int> ready{0};
  std::atomic<bool> go{false};
  std::atomic<bool> stop{false};
  const size_t capPerThread = (size_t)std::max(20000, 4000000 / std::max(1, T));

  auto worker = [&](int tid) {
    Clerk c;
    c.Init(o.config);
    std::mt19937_64 rng((uint64_t)o.seed * 1000003ull + (uint64_t)tid);
    lats[tid].reserve(std::min<size_t>(capPerThread, 200000));
    ready.fetch_add(1);
    while (!go.load()) std::this_thread::yield();
    // warmup
    auto warmEnd = Clock::now() + std::chrono::duration<double>(o.warmup);
    while (Clock::now() < warmEnd) {
      int k = (int)(rng() % (uint64_t)o.keys);
      std::string key = "k" + std::to_string(k);
      if (o.mode == "put") c.Put(key, makeVal(k));
      else if (o.mode == "get") c.Get(key);
      else {
        if ((int)(rng() % 100) < o.readPct) c.Get(key);
        else c.Put(key, makeVal(k));
      }
    }
    auto tEnd = Clock::now() + std::chrono::duration<double>(o.duration);
    while (Clock::now() < tEnd && !stop.load()) {
      int k = (int)(rng() % (uint64_t)o.keys);
      std::string key = "k" + std::to_string(k);
      auto a = Clock::now();
      if (o.mode == "put") c.Put(key, makeVal(k));
      else if (o.mode == "get") c.Get(key);
      else {
        if ((int)(rng() % 100) < o.readPct) c.Get(key);
        else c.Put(key, makeVal(k));
      }
      auto b = Clock::now();
      ops[tid]++;
      if (lats[tid].size() < capPerThread) {
        lats[tid].push_back(
            (uint32_t)std::chrono::duration_cast<std::chrono::microseconds>(b - a).count());
      }
    }
  };

  std::vector<std::thread> ths;
  for (int t = 0; t < T; t++) ths.emplace_back(worker, t);
  while (ready.load() < T) std::this_thread::yield();
  auto t0 = Clock::now();
  go.store(true);

  auto deadline = t0 + std::chrono::duration<double>(o.warmup + o.duration + 5.0);
  while (Clock::now() < deadline) {
    bool allDone = true;
    for (int t = 0; t < T; t++) {
      // simple wait: check via a coarse loop below
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    if (Clock::now() > t0 + std::chrono::duration<double>(o.warmup + o.duration + 0.2)) break;
  }
  for (auto &th : ths) th.join();
  auto t1 = Clock::now();
  double elapsed = std::chrono::duration<double>(t1 - t0).count() - o.warmup - 0.2;
  if (elapsed < 1.0) elapsed = o.duration;

  std::vector<uint32_t> all;
  size_t total = 0;
  for (int t = 0; t < T; t++) {
    total += lats[t].size();
  }
  all.reserve(total);
  uint64_t totalOps = 0;
  for (int t = 0; t < T; t++) {
    totalOps += ops[t];
    all.insert(all.end(), lats[t].begin(), lats[t].end());
  }
  std::sort(all.begin(), all.end());
  double sum = 0;
  for (auto &x : all) sum += x;

  std::printf(
      "{\"mode\":\"%s\",\"threads\":%d,\"read_pct\":%d,\"keys\":%d,\"duration_s\":%.1f,"
      "\"ops\":%llu,\"ops_per_sec\":%.1f,\"samples\":%zu,"
      "\"p50_ms\":%.3f,\"p90_ms\":%.3f,\"p99_ms\":%.3f,\"p999_ms\":%.3f,\"max_ms\":%.3f,"
      "\"mean_ms\":%.3f}\n",
      o.mode.c_str(), T, o.readPct, o.keys, o.duration, (unsigned long long)totalOps,
      (double)totalOps / elapsed, all.size(), pct(all, 50), pct(all, 90), pct(all, 99),
      pct(all, 99.9), all.empty() ? 0.0 : (double)all.back() / 1000.0,
      all.empty() ? 0.0 : (double)sum / (double)all.size() / 1000.0);
  return 0;
}
