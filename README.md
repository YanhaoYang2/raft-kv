# raft-kv

A **Raft-based distributed key-value store** in C++20 — with a hand-built Raft core, RPC framework, skip-list storage engine and coroutine runtime.

**English** | [简体中文](#简体中文)

`raft-kv` is a fault-tolerant KV cluster exposing `Get` / `Put` / `Append` with linearizable semantics. The Raft core follows the paper: **leader election, log replication with fast conflict rollback, majority-only commit, durable state, and snapshots with `InstallSnapshot`**. Everything underneath is built in this repository as well — the RPC layer on muduo + protobuf, the skip-list state machine, and a `ucontext`-based coroutine library.

## Highlights

| Area | What's inside |
| --- | --- |
| **Leader election** | Randomized 300–500 ms election timeouts, one vote per term, candidate log up-to-date check, parallel vote collection, 25 ms leader heartbeats, immediate step-down on a higher term |
| **Fault tolerance** | Log replication with fast conflict rollback, commit only current-term entries by majority, term/vote/log persistence, snapshot + `InstallSnapshot` catch-up, client retry with `ClientId + RequestId` deduplication |
| **Observability** | Timestamped `DPrintf` traces behind a single `Debug` switch, election/heartbeat timing traces (configured vs. actual sleep), fail-fast invariant assertions, CPU flame graph included |
| **Storage** | Template skip-list KV engine behind the Raft state machine, deterministic apply order through `applyCh` |
| **Infrastructure** | Self-built RPC framework (muduo + protobuf) and a coroutine runtime (timer wheel, IOManager, hooks, coroutine mutex) |

> ~7,100 lines of hand-written C++20 across 62 files (generated protobuf code excluded).

---

## Leader election

- **Three states**: `Follower` → `Candidate` → `Leader` (`Raft::m_status`).
- **Election timeout**: each node draws a fresh random timeout from 300–500 ms (`minRandomizedElectionTime` / `maxRandomizedElectionTime` in `src/common/include/config.h`), which makes split votes unlikely and lets a healthy node take over quickly.
- **Campaign**: on timeout the node calls `doElection` — increments `m_currentTerm`, votes for itself, persists, then sends `RequestVote` to every peer in parallel and counts votes.
- **Log up-to-date check**: a follower only grants its vote if the candidate's log is at least as up-to-date as its own (`UpToDate(lastLogIndex, lastLogTerm)`), preserving the Leader Completeness property.
- **One vote per term**: `m_votedFor` is checked and written under `m_mtx`, and persisted before the reply is sent, so a crash cannot produce two votes in the same term.
- **Stability**: the leader sends `AppendEntries` heartbeats every ~25 ms; followers reset their election timer on every valid heartbeat.
- **Step-down**: any RPC request or reply carrying a higher term immediately converts the node to `Follower` and adopts that term; a `Candidate` that receives a valid `AppendEntries` from a leader in the same term also steps down.

## Fault tolerance

- **Log replication**: `AppendEntries` carries `prevLogIndex`, `prevLogTerm`, entries and `leaderCommit`; followers verify the log match before appending, and truncate conflicting suffixes.
- **Fast conflict rollback**: instead of decrementing `nextIndex` one entry at a time, a rejecting follower returns `UpdateNextIndex` (last log index + 1, snapshot boundary + 1, or the conflicting index) so the leader jumps straight to the right position. `AppState` (`Disconnected` / `AppNormal`) separates network failures from log mismatches so a flaky link does not corrupt `matchIndex`.
- **Commit rule**: the leader advances `commitIndex` only once an entry **from its current term** is stored on a majority — entries from earlier terms are committed indirectly and never overwritten.
- **Durable state**: `Persister` stores `currentTerm`, `votedFor`, the log and snapshot on disk; a restarted node reloads them in `readPersist` and rejoins the cluster with its state intact.
- **Snapshots & catch-up**: when the Raft state grows past `maxraftstate`, `KvServer` takes a snapshot of the state machine and truncates the log; a leader sends `InstallSnapshot` to any follower that is still behind the snapshot boundary.
- **Failover-safe client**: `Clerk` rotates through nodes on `ErrWrongLeader` or RPC failure and retries with the same `(ClientId, RequestId)`. `KvServer` drops duplicates by `m_lastRequestId`, so a retried `Put`/`Append` never executes twice — requests are linearizable across leader changes.
- **Fail-fast invariants**: `myAssert(cond, format(...))` guards critical invariants (term equality, `nextIndex <= lastLogIndex + 1`, `commitIndex <= lastLogIndex`, …) and aborts with a message instead of silently corrupting state.

## Observability

- **Timestamped tracing**: `DPrintf` prints `[YYYY-MM-DD-HH-MM-SS]` prefixed lines and is compiled in/out through the single `Debug` flag in `src/common/include/config.h`. Around 90 call sites cover the Raft core, KV server and RPC layer; every trace is tagged with the function and node, e.g. `[func-AppendEntries-rf{1}]`.
- **Election / heartbeat timing traces**: both the election-timeout ticker and the leader-heartbeat ticker log the *configured* and the *actual* sleep duration in milliseconds (highlighted with ANSI colour), so scheduler jitter and loop drift are visible at a glance:

  ```text
  electionTimeOutTicker();函数设置睡眠时间为: 300 毫秒
  electionTimeOutTicker();函数实际睡眠时间为: 300.486 毫秒
  leaderHearBeatTicker();函数设置睡眠时间为: 24 毫秒
  leaderHearBeatTicker();函数实际睡眠时间为: 23.8322 毫秒
  ```

- **Fail-fast assertions**: `myAssert` writes the violated invariant to `stderr` and exits non-zero, turning silent state corruption into an immediate, readable failure.
- **CPU profiling**: a sampled CPU flame graph of the leader process is included at [`docs/perf/raft_leader.svg`](docs/perf/raft_leader.svg) (see [Profiling](#profiling)).

---

## Architecture

```mermaid
flowchart TB
    C["Clerk client<br/>Get / Put / Append<br/>leader retry + request dedup"]
    subgraph N["Raft node (KvServer + Raft)"]
        KV["KvServer<br/>KV state machine - SkipList"]
        R["Raft core<br/>election - replication - snapshot"]
        P["Persister<br/>raftState / snapshot on disk"]
        RPC["RPC framework<br/>mprpc + protobuf + muduo"]
    end
    C -->|"kvServerRpc: Get / PutAppend"| KV
    KV <-->|"applyCh"| R
    R --> P
    KV --- RPC
    R --- RPC
    R <-->|"raftRpc: RequestVote / AppendEntries / InstallSnapshot"| N2["other Raft nodes"]
```

Write path end to end:

```mermaid
sequenceDiagram
    participant C as Clerk
    participant L as Leader (KvServer + Raft)
    participant F as Follower nodes
    C->>L: PutAppend(key, value, ClientId, RequestId)
    L->>L: dedup check, wrap as Op
    L->>L: Raft::Start() appends local log entry
    L->>F: AppendEntries(prevLogIndex, prevLogTerm, entries)
    F-->>L: Success / conflict info (fast rollback of nextIndex)
    Note over L: majority stored -> commitIndex advances
    L->>L: applyCh -> state machine applies Put / Append
    L-->>C: OK
```

## Project layout

```text
raft-kv
├── LICENSE
├── bin/                  runtime dir (test.conf node list, built executables)
├── docs/
│   ├── perf/raft_leader.svg   leader CPU flame graph
│   ├── 目录导览.md
│   └── rpc编码方式的改进.html
├── example/
│   ├── raftCoreExample/  raftCoreRun (3-node cluster), callerMain (client demo)
│   ├── rpcExample/       RPC provider / consumer demo
│   └── fiberExample/     coroutine runtime demos
├── src/
│   ├── common/           config.h, util (DPrintf, myAssert, DEFER)
│   ├── fiber/            coroutine runtime: Fiber / Scheduler / IOManager / Timer / Hook
│   ├── rpc/              RPC framework: RpcProvider / MprpcChannel / MprpcController
│   ├── raftRpcPro/       proto definitions + generated RPC code
│   ├── raftCore/         Raft core, KvServer, Persister
│   ├── raftClerk/        Clerk client, node RPC stub
│   └── skipList/         skip-list KV storage engine
├── test/                 micro tests (defer, formatting, ...)
└── CMakeLists.txt
```

## Implementation map

| Mechanism | Key points | Where |
| --- | --- | --- |
| Leader election | randomized timeout → `doElection`, parallel vote requests, majority wins | `src/raftCore/raft.cpp` (`doElection` / `RequestVote` / `sendRequestVote`) |
| Heartbeat & replication | leader heartbeat ticker, `AppendEntries` with prev-log match check and conflict rollback | `src/raftCore/raft.cpp` (`leaderHearBeatTicker` / `sendAppendEntries` / `AppendEntries1`) |
| Persistence | `Persister` serializes Raft state to `raftState`; reload on restart | `src/raftCore/Persister.cpp`, `raft.cpp` (`persist` / `readPersist`) |
| Snapshots | state-machine snapshot past `maxraftstate`, log truncation, `InstallSnapshot` for lagging nodes | `src/raftCore/kvServer.cpp` (`MakeSnapShot` / `ReadSnapShotToInstall`), `raft.cpp` (`Snapshot` / `InstallSnapshot`) |
| KV state machine | skip-list Put / Get / Append, applied in log order from `applyCh` | `src/skipList/include/skipList.h`, `src/raftCore/kvServer.cpp` |
| Linearizable client | node rotation on `ErrWrongLeader`, `ClientId + RequestId` dedup | `src/raftClerk/clerk.cpp`, `kvServer.cpp` (`ifRequestDuplicate`) |
| RPC transport | muduo + protobuf, service registry, config-driven peers | `src/rpc/`, `src/raftCore/raftRpcUtil.cpp` |
| Coroutine runtime | ucontext fibers, timer wheel, IOManager, blocking-call hooks | `src/fiber/` |

> RPC definitions: `src/raftRpcPro/raftRPC.proto` (RequestVote / AppendEntries / InstallSnapshot) and `src/raftRpcPro/kvServerRPC.proto` (Get / PutAppend).

---

## Getting started

### Requirements

- Linux (tested on Ubuntu 20.04+), GCC ≥ 11 for C++20
- CMake ≥ 3.22
- protobuf (`protoc` + `libprotobuf`)
- muduo (`muduo_net` / `muduo_base`, build from source)
- Boost (`boost_serialization`, `boost_any`, …)
- pthread, dl

```bash
# Ubuntu packages (muduo has to be built from source)
sudo apt install -y g++ cmake libprotobuf-dev protobuf-compiler libboost-all-dev
```

### Build

```bash
mkdir -p build && cd build
cmake .. && make -j$(nproc)
```

Executables are written to `bin/`, static libraries (`skip_list_on_raft`, `rpc_lib`, `fiber_lib`) to `lib/`.

### Run

```bash
# 1. start a 3-node cluster from bin/ — node addresses are written to test.conf automatically
cd bin
./raftCoreRun -n 3 -f test.conf

# 2. in another terminal, run the client demo (500 Put / Get pairs)
cd bin
./callerMain
```

Notes:

- `raftCoreRun -n <nodes> -f <config>` forks the node processes and starts their RPC servers; each node resolves its IP from the hostname and takes an ascending port from a random base, appending `node{i}ip` / `node{i}port` to `test.conf`. For multi-host clusters, make sure the hostname resolves to an address reachable inside the cluster.
- The client reads `node{i}ip` / `node{i}port` from `bin/test.conf`.
- Other demos: `./provider` / `./consumer` for the RPC framework (`example/rpcExample/rpc_example.md`), and `test_scheduler` / `test_iomanager` / `test_hook` / `test_server` for the coroutine runtime.

---

## Profiling

![Raft leader CPU flame graph](docs/perf/raft_leader.svg)

**Figure:** sampled CPU flame graph of the Raft leader process — [`docs/perf/raft_leader.svg`](docs/perf/raft_leader.svg). Open the SVG directly in a browser to zoom and search frames.

### Benchmark setup

3-node cluster, one process per node, all on one host: 2 vCPU (Intel Xeon Platinum), 1.6 GB RAM, Linux 5.15, Ubuntu 22.04, g++ 11.4, `-O2`, verbose logging off. The client is the project's own `Clerk` over loopback, closed-loop, 200 keys, 10 s run after 3 s warm-up (`bench/bench.cpp`).

### Benchmark results

| Workload | Concurrency | Throughput (ops/s) | P50 (ms) | P99 (ms) | Notes |
| --- | --- | --- | --- | --- | --- |
| 3 nodes - Put | 1 | 42 | 20.4 | 30.6 | |
| 3 nodes - Put | 8 | 167 | 50.4 | 72.6 | |
| 3 nodes - Put | 32 | 166 | 171.9 | 344.4 | throughput flat, latency grows |
| 3 nodes - Get | 1 | 42 | 20.4 | 30.8 | reads go through the log: same as Put |
| 3 nodes - Get | 8 | 167 | 50.4 | 72.6 | |
| 3 nodes - Get | 32 | 166 | 172.4 | 355.3 | |
| 3 nodes - mixed (90% Get) | 1 | 42 | 20.4 | 30.8 | |
| 3 nodes - mixed (90% Get) | 8 | 167 | 50.4 | 72.2 | |
| 3 nodes - mixed (90% Get) | 32 | 166 | 172.0 | 355.6 | |

### Failover: `kill -9` a node mid-stream

`bench --mode probe` writes one key in a loop and logs every request; a node is killed 4 s in. Client-visible stall = time from the kill to the completion of the first write that finishes after it.

| Killed node | Client-visible stall (ms) | Note |
| --- | --- | --- |
| leader (n = 5) | 407 median (319 / 380 / 407 / 408 / 828) | new leader elected, Clerk retries and the write succeeds |
| follower (n = 10) | 0-27 | no visible disruption |

Raw runs: [`bench/results/`](bench/results/).

### Reading the baseline

- A single client sees ~20 ms P50 for **both** Put and Get. `Raft::Start` only appends the entry and persists it; replication waits for the next heartbeat tick (25 ms), and the applier ticker polls every 10 ms before the entry reaches the KV layer. Get takes the same path, which is why it costs the same as Put.
- Throughput stops scaling at 8 clients (167 -> 166 ops/s at 32) while P50 goes 50 -> 172 ms: the leader's per-command path (append + persist + one replication round per heartbeat tick) is the serial part. This is the headroom the roadmap bullets target: replicate immediately on `Start`, wake the applier instead of polling, batch / group commit, and read via ReadIndex / Lease Read.
- Failover is client-visible mainly as one blocked write for ~an election timeout: the Clerk spins through `ErrWrongLeader` until the new leader appears, and duplicate suppression by `(ClientId, RequestId)` keeps the retried write exactly-once.

---

## Roadmap

- **Throughput**: log batching / group commit, merge heartbeats with replication, parallel sends and connection reuse on the leader
- **Latency**: ReadIndex / Lease Read so reads skip the log path
- **Consensus**: membership change (joint consensus), asynchronous snapshot generation
- **Observability**: metrics endpoint (Prometheus), structured logs, automated linearizability and fault-injection tests (partition, crash, restart)

---

## Acknowledgements

This project is an **independent re-implementation and rewrite built on the foundation of a Raft course project**. It was studied, rebuilt and reorganized here as a self-contained codebase for learning and portfolio purposes.

## License

[MIT](LICENSE) © 2026 Yanhao Yang

---
---

## 简体中文

基于 **Raft 共识算法** 的分布式 KV 存储系统（C++20）：自研 Raft 核心、RPC 框架、跳表存储引擎与协程运行时。

`raft-kv` 是一个三节点容错的 KV 集群，对外提供线性一致的 `Get` / `Put` / `Append`。Raft 核心按论文实现：**领导者选举、带快速冲突回退的日志复制、多数派提交规则、状态持久化、快照与 `InstallSnapshot`**；底层的 RPC 框架（muduo + protobuf）、跳表状态机、基于 `ucontext` 的协程库也全部在本仓库内实现。

### 亮点

| 方向 | 内容 |
| --- | --- |
| **领导者选举** | 300–500ms 随机选举超时、每任期一票、候选人日志 up-to-date 校验、并行拉票、25ms 心跳、遇到更高任期立即退位 |
| **容错机制** | 日志复制与冲突快速回退、仅提交当前任期日志、任期/选票/日志持久化、快照 + `InstallSnapshot` 追平、客户端重试 + `ClientId/RequestId` 幂等去重 |
| **可观察性** | 带时间戳的 `DPrintf` 调试跟踪（单一 `Debug` 开关）、选举/心跳实际睡眠耗时对比日志、`myAssert` 不变量快速失败、CPU 火焰图 |
| **存储引擎** | 模板跳表 KV 引擎挂在 Raft 状态机下，通过 `applyCh` 按日志顺序确定性应用 |
| **基础设施** | 自研 RPC 框架（muduo + protobuf）、协程运行时（时间轮、IOManager、hook、协程锁） |

> 手写 C++20 约 7,100 行 / 62 个文件（不含 protobuf 生成代码）。

### 领导者选举

- **三种状态**：`Follower` → `Candidate` → `Leader`（`Raft::m_status`）。
- **随机选举超时**：每个节点从 300–500ms 中随机取值（`config.h` 的 `minRandomizedElectionTime` / `maxRandomizedElectionTime`），避免选票瓜分，多数派存活时能尽快选出新 Leader。
- **发起选举**：超时后 `doElection` 递增 `m_currentTerm`、投自己一票并持久化，然后并行向所有 peer 发送 `RequestVote` 统计选票。
- **日志 up-to-date 校验**：Follower 只在候选人的日志不落后于自己时（`UpToDate`）才投票，保证 Leader 完备性。
- **每任期一票**：`m_votedFor` 在 `m_mtx` 保护下检查并写入，并在回复前落盘，宕机重启也不会同任期投出两票。
- **稳定性**：Leader 每约 25ms 发一次 `AppendEntries` 心跳，Follower 收到合法心跳即重置选举定时器。
- **退位**：任何 RPC 请求/响应中带更高任期时立即转为 `Follower` 并更新任期；同任期的 `Candidate` 收到合法 `AppendEntries` 同样退位。

### 容错机制

- **日志复制**：`AppendEntries` 携带 `prevLogIndex`、`prevLogTerm`、日志条目与 `leaderCommit`；Follower 先校验前缀匹配再追加，冲突后缀截断。
- **快速冲突回退**：Follower 拒绝时返回 `UpdateNextIndex`（最后日志下标 + 1、快照边界 + 1 或冲突位置），Leader 一步回退到位，而不是逐条递减；`AppState`（`Disconnected` / `AppNormal`）区分网络故障与日志不匹配，避免网络抖动误改 `matchIndex`。
- **提交规则**：只有**当前任期**的日志被多数派存储后 Leader 才推进 `commitIndex`，之前任期的日志通过间接提交完成，绝不被覆盖。
- **状态持久化**：`Persister` 将 `currentTerm`、`votedFor`、日志和快照落盘，重启后 `readPersist` 恢复并重新加入集群。
- **快照与追平**：Raft 状态超过 `maxraftstate` 时 `KvServer` 对状态机打快照并截断日志；落后到快照边界之外的 Follower 由 Leader 通过 `InstallSnapshot` 补齐。
- **切换 Leader 也安全的客户端**：`Clerk` 在 `ErrWrongLeader` 或 RPC 失败时轮转重试，并保持同一组 `(ClientId, RequestId)`；服务端按 `m_lastRequestId` 去重，重试的 `Put` / `Append` 不会被重复执行。
- **不变量快速失败**：`myAssert(cond, format(...))` 守护任期一致、`nextIndex <= lastLogIndex + 1`、`commitIndex <= lastLogIndex` 等关键不变量，违反即打印并退出，不让错误静默扩散。

### 可观察性

- **带时间戳的跟踪日志**：`DPrintf` 输出形如 `[YYYY-MM-DD-HH-MM-SS]` 前缀的行，由 `config.h` 中的 `Debug` 统一开关；约 90 处埋点覆盖 Raft、KV 与 RPC，日志带函数名与节点编号（如 `[func-AppendEntries-rf{1}]`）。
- **选举 / 心跳耗时对比**：选举超时与心跳定时器都会打印**设定**与**实际**睡眠毫秒数（带 ANSI 颜色），调度抖动和循环漂移一眼可见：

  ```text
  electionTimeOutTicker();函数设置睡眠时间为: 300 毫秒
  electionTimeOutTicker();函数实际睡眠时间为: 300.486 毫秒
  leaderHearBeatTicker();函数设置睡眠时间为: 24 毫秒
  leaderHearBeatTicker();函数实际睡眠时间为: 23.8322 毫秒
  ```

- **不变量断言**：`myAssert` 将被破坏的不变量写到 `stderr` 并以非零码退出，把静默的状态损坏变成可读的即时失败。
- **CPU 性能画像**：Leader 进程的采样火焰图见 [`docs/perf/raft_leader.svg`](docs/perf/raft_leader.svg)，上方已内嵌。

### 系统架构

见上方两张图：整体架构（Clerk → KvServer / Raft / Persister / RPC）与一次写请求的完整时序（去重 → `Raft::Start` → `AppendEntries` 多数派确认 → `applyCh` 应用 → 返回）。

### 关键实现

| 机制 | 实现要点 | 代码位置 |
| --- | --- | --- |
| 领导者选举 | 随机超时触发 `doElection`，并行拉票，多数派当选 | `src/raftCore/raft.cpp`（`doElection` / `RequestVote` / `sendRequestVote`） |
| 心跳与日志复制 | Leader 周期心跳，`AppendEntries` 前缀匹配校验 + 冲突快速回退 | `src/raftCore/raft.cpp`（`leaderHearBeatTicker` / `sendAppendEntries` / `AppendEntries1`） |
| 持久化 | `Persister` 将 Raft 状态序列化到 `raftState`，重启恢复 | `src/raftCore/Persister.cpp`、`raft.cpp`（`persist` / `readPersist`） |
| 快照 | 超过 `maxraftstate` 打快照并截断日志，落后节点走 `InstallSnapshot` | `src/raftCore/kvServer.cpp`（`MakeSnapShot` / `ReadSnapShotToInstall`）、`raft.cpp`（`Snapshot` / `InstallSnapshot`） |
| KV 状态机 | 跳表实现 Put / Get / Append，按 `applyCh` 顺序应用 | `src/skipList/include/skipList.h`、`src/raftCore/kvServer.cpp` |
| 线性一致客户端 | `ErrWrongLeader` 轮转重试，`ClientId + RequestId` 去重 | `src/raftClerk/clerk.cpp`、`kvServer.cpp`（`ifRequestDuplicate`） |
| RPC 通信 | muduo + protobuf，服务发布/调用，配置驱动节点地址 | `src/rpc/`、`src/raftCore/raftRpcUtil.cpp` |
| 协程库 | ucontext 协程、时间轮、IOManager、阻塞调用 hook | `src/fiber/` |

### 快速开始

**环境依赖**：Linux（Ubuntu 20.04+ 实测）、GCC ≥ 11（C++20）、CMake ≥ 3.22、protobuf（`protoc` + `libprotobuf`）、muduo（`muduo_net` / `muduo_base`，需源码编译）、Boost（`boost_serialization` 等）、pthread、dl。

```bash
# Ubuntu 依赖示例（muduo 需自行源码编译安装）
sudo apt install -y g++ cmake libprotobuf-dev protobuf-compiler libboost-all-dev

# 编译：可执行文件输出到 bin/，静态库输出到 lib/
mkdir -p build && cd build && cmake .. && make -j$(nproc)

# 运行：先在 bin/ 启动 3 节点集群（节点地址自动写入 test.conf）
cd bin && ./raftCoreRun -n 3 -f test.conf

# 新开终端运行客户端示例（500 次 Put / Get）
cd bin && ./callerMain
```

说明：`raftCoreRun -n <节点数> -f <配置>` 会 `fork` 出对应数量的节点进程并启动 RPC 服务；节点 IP 由本机主机名解析，端口从随机起始端口递增分配并写入 `test.conf`，多机部署时请确认主机名可解析到集群内可达地址。客户端读取 `bin/test.conf` 中的 `node{i}ip` / `node{i}port` 连接集群。RPC 框架示例为 `./provider` / `./consumer`（见 `example/rpcExample/rpc_example.md`），协程示例为 `test_scheduler` / `test_iomanager` / `test_hook` / `test_server`。

### 压测与火焰图

- 火焰图：`docs/perf/raft_leader.svg`（Leader 进程采样火焰图，浏览器打开可缩放检索），已内嵌在英文部分。
- 压测环境与结果见英文部分（3 节点单机 3 进程，2 vCPU / 1.6 GB，g++ 11.4 `-O2`）：单客户端 42 ops/s、P50 20 ms；8 客户端 167 ops/s、P50 50 ms；32 客户端吞吐不再增长（166 ops/s）、P50 172 ms。Get 与 Put 同价——读也走日志路径。
- 故障注入：`kill -9` leader 后客户端可见停顿中位数 407 ms（319–828 ms，n=5）；杀 follower 为 0–27 ms。原始数据在 `bench/results/`。

### 后续优化方向

- **吞吐**：日志批量提交 / 组提交，合并心跳与复制消息，Leader 侧并行发送与连接复用
- **延迟**：读请求走 ReadIndex / Lease Read，不经过日志提交路径
- **共识**：成员变更（joint consensus）、异步快照
- **可观察性**：Prometheus 指标、结构化日志、线性一致性与故障注入自动化测试（分区、宕机、重启）

### 致谢

本项目是**在学习 Raft 课程项目的基础上独立复现并重写**的成果，在此作为学习与作品集代码库重新整理、实现。

### 许可证

[MIT](LICENSE) © 2026 Yanhao Yang
