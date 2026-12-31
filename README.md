# KVstorageBaseRaft-cpp

基于 **Raft 共识算法** 的分布式 KV 存储系统（C++20）。从零实现 Raft 核心、自研 RPC 框架、跳表存储引擎与协程库，完整跑通 **Leader 选举、日志复制、日志持久化、快照与 InstallSnapshot、客户端线性一致读写** 的端到端链路。

---

## 核心特性

- **Raft 共识算法**
  - 选举：随机化选举超时（300–500ms）+ 心跳（25ms），Term / Log 比较保证 Leader 完备性
  - 日志复制：AppendEntries 批量复制；日志冲突时通过 `UpdateNextIndex` 快速回退，避免逐条回退
  - 提交规则：仅当当前 Term 的日志被多数派确认后才推进 `commitIndex`，保证已提交日志不被覆盖
  - 持久化：`Persister` 将 `currentTerm` / `votedFor` / `log` 序列化落盘，重启后恢复
  - 快照：日志增长到阈值后由上层状态机制作快照并截断日志；落后节点通过 `InstallSnapshot` RPC 直接追平
- **KV 状态机（KvServer）**
  - 基于模板化 **跳表（SkipList）** 的内存 KV 引擎，支持 Put / Get / Append
  - 通过 `applyCh` 顺序消费 Raft 已提交日志，保证各节点状态机以相同顺序执行
- **客户端（Clerk）**
  - 向集群发起 `Get` / `Put` / `Append`，失效时自动切换节点重试
  - `ClientId + RequestId` 幂等去重：RPC 重试不会导致命令被重复执行（线性一致语义）
- **基础设施**
  - 自研 RPC 框架：muduo + protobuf，服务发布与调用，配置驱动的节点地址
  - 自研协程库：ucontext 协程、多级时间轮、调度器与 IOManager、hook 阻塞调用、协程锁

---

## 系统架构

```mermaid
flowchart TB
    C["Clerk 客户端<br/>Get / Put / Append<br/>Leader 重试 + 请求去重"]
    subgraph N["Raft 节点（KvServer + Raft）"]
        KV["KvServer<br/>KV 状态机 · SkipList"]
        R["Raft 模块<br/>选举 · 日志复制 · 快照"]
        P["Persister<br/>raftState / snapshot 落盘"]
        RPC["RPC 框架<br/>mprpc + protobuf + muduo"]
    end
    C -->|"kvServerRpc: Get / PutAppend"| KV
    KV <-->|"applyCh"| R
    R --> P
    KV --- RPC
    R --- RPC
    R <-->|"raftRpc: RequestVote / AppendEntries / InstallSnapshot"| N2["其他 Raft 节点"]
```

一次写请求的完整链路：

```mermaid
sequenceDiagram
    participant C as Clerk
    participant L as Leader（KvServer + Raft）
    participant F as Follower 节点
    C->>L: PutAppend(key, value, ClientId, RequestId)
    L->>L: 去重校验，非重复则封装 Op
    L->>L: Raft::Start() 追加本地日志
    L->>F: AppendEntries(prevLogIndex, prevLogTerm, entries)
    F-->>L: Success / 冲突信息（快速回退 NextIndex）
    Note over L: 多数派确认，commitIndex 前移
    L->>L: applyCh 通知状态机执行 Put / Append
    L-->>C: OK
```

---

## 目录结构

```text
KVstorageBaseRaft-cpp
├── bin/                 运行目录（test.conf 节点配置、生成的可执行文件）
├── docs/                项目文档（目录导览、RPC 编码方式说明）
├── example/             示例与入口
│   ├── raftCoreExample/  集群启动 raftCoreRun、客户端示例 callerMain
│   ├── rpcExample/       RPC 调用示例（provider / consumer）
│   └── fiberExample/     协程库示例
├── src/
│   ├── common/          公共配置与工具（config.h、util）
│   ├── fiber/           协程库：Fiber / Scheduler / IOManager / Timer / Hook
│   ├── rpc/             自研 RPC 框架：RpcProvider / MprpcChannel / MprpcController
│   ├── raftRpcPro/      Raft 与 KV 服务的 proto 定义及生成代码
│   ├── raftCore/        Raft 核心实现、KvServer、Persister
│   ├── raftClerk/       客户端 Clerk 与节点 RPC 工具
│   └── skipList/        跳表 KV 存储引擎
├── test/                特性验证代码（defer、格式化等）
└── CMakeLists.txt
```

---

## 关键实现

| 机制 | 实现要点 | 代码位置 |
| --- | --- | --- |
| Leader 选举 | 随机选举超时触发 `doElection`，Term 递增并并行拉票，获多数派选票成为 Leader | `src/raftCore/raft.cpp`（`doElection` / `RequestVote`） |
| 心跳与日志复制 | Leader 周期发送 `AppendEntries` 维持权威并复制日志；冲突时依据 `UpdateNextIndex` / `AppState` 快速定位回退位置 | `src/raftCore/raft.cpp`（`leaderHearBeatTicker` / `sendAppendEntries` / `AppendEntries1`） |
| 日志持久化 | `Persister` 将 Raft 状态序列化到 `raftState`，节点重启后恢复 | `src/raftCore/Persister.cpp`、`raft.cpp`（`persist` / `readPersist`） |
| 快照 | 日志量超过阈值（`maxraftstate`）时状态机生成快照并截断日志；Leader 对落后节点发送 `InstallSnapshot` | `src/raftCore/kvServer.cpp`（`MakeSnapShot` / `ReadSnapShotToInstall`）、`raft.cpp`（`Snapshot` / `InstallSnapshot`） |
| KV 状态机 | 跳表实现 Put / Get / Append；按 `applyCh` 中日志顺序应用已提交命令 | `src/skipList/include/skipList.h`、`src/raftCore/kvServer.cpp` |
| 线性一致读写 | 客户端轮转重试定位 Leader；服务端按 `ClientId + RequestId` 去重保证请求幂等 | `src/raftClerk/clerk.cpp`、`kvServer.cpp`（`ifRequestDuplicate`） |
| RPC 通信 | 基于 muduo + protobuf：`RpcProvider` 发布服务，`MprpcChannel` 发起调用，支持配置加载 | `src/rpc/`、`src/raftCore/raftRpcUtil.cpp` |
| 协程库 | ucontext 协程、多级时间轮定时器、协程调度与 IOManager、hook 阻塞调用 | `src/fiber/` |

> 内部 RPC 定义见 `src/raftRpcPro/raftRPC.proto`（RequestVote / AppendEntries / InstallSnapshot）与 `src/raftRpcPro/kvServerRPC.proto`（Get / PutAppend）。

---

## 快速开始

### 环境依赖

- Linux（Ubuntu 20.04+ 实测），GCC ≥ 11（C++20）
- CMake ≥ 3.22
- protobuf（`protoc` + `libprotobuf`）
- muduo（`muduo_net` / `muduo_base`，需源码编译安装）
- Boost（`boost_serialization`、`boost_any` 等）
- pthread、dl

```bash
# Ubuntu 依赖示例（muduo 需自行源码编译安装）
sudo apt install -y g++ cmake libprotobuf-dev protobuf-compiler libboost-all-dev
```

### 编译

```bash
mkdir -p build && cd build
cmake .. && make -j$(nproc)
```

构建产物：可执行文件输出到 `bin/`，静态库输出到 `lib/`（`skip_list_on_raft` 等）。

### 运行

```bash
# 1. 在 bin 目录启动 3 节点集群，节点地址会自动写入 test.conf
cd bin
./raftCoreRun -n 3 -f test.conf

# 2. 新开终端运行客户端示例（500 次 Put / Get）
cd bin
./callerMain
```

说明：

- `raftCoreRun -n <节点数> -f <配置文件名>` 会 `fork` 出对应数量的节点进程并启动 RPC 服务；节点 IP 由本机主机名解析得到，端口从随机起始端口递增分配，写入 `test.conf`。多机部署时请确认主机名可解析到集群内可达的地址。
- 客户端读取 `bin/test.conf` 中的 `node{i}ip` / `node{i}port` 连接集群。
- RPC 框架示例：`./provider` 与 `./consumer`（见 `example/rpcExample/rpc_example.md`）；协程示例：`test_scheduler` / `test_iomanager` / `test_hook` / `test_server`。

---

## 性能测试

<!--
TODO（压测完成前保持注释，GitHub 渲染时不会显示）：填入实测内容后删除本段注释标记。

测试环境：CPU / 内存 / 内核 / 编译器 / 集群节点数

### CPU 火焰图

将火焰图图片放到 docs/perf/flamegraph.png，然后：

![CPU 火焰图](docs/perf/flamegraph.png)

### 压测数据

| 场景 | 并发 | 吞吐（ops/s） | P50（ms） | P99（ms） | 备注 |
| --- | --- | --- | --- | --- | --- |
| 3 节点 · Put | 待填 | 待填 | 待填 | 待填 | |
| 3 节点 · Get | 待填 | 待填 | 待填 | 待填 | |
| 3 节点 · 混合读写 | 待填 | 待填 | 待填 | 待填 | |

### 结论与分析

（瓶颈定位、火焰图热点解读、优化前后对比）
-->

待补充（压测脚本、实测数据与 CPU 火焰图）。

---

## 后续优化方向

- **吞吐**：日志批量提交 / 组提交，合并心跳与复制消息；Leader 侧并行发送与连接复用
- **延迟**：读请求走 ReadIndex / Lease Read，避免读也走日志提交
- **日志与快照**：快照生成异步化，按节点独立控制快照节奏，避免阻塞写路径
- **工程化**：配置化参数、结构化日志与指标、单测与集群故障注入测试（分区、宕机、重启）

---

## 文档

- `docs/目录导览.md`：目录与模块说明
- `docs/rpc编码方式的改进.html`：RPC header 编码方式对比
