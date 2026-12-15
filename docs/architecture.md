# 系统架构

[模块边界](#模块边界) · [调用顺序](#agent-的调用顺序) · [原生后端](#astra-原生调用) · [测试与开发](#测试与开发)

[Cargo 工作区](../Cargo.toml)包含根包 `covnnl` 和顶层库包 [`covnnl-agent`](../agent/Cargo.toml)。根包提供命令行和搜索内核，Agent 负责模型提案与搜索策略。二者在同一进程内工作，构建产物是一个 `covnnl` 可执行文件。

```mermaid
flowchart TD
    A["covnnl agent"] --> CLI["CLI 组装搜索会话"]
    CLI --> Agent["agent/ 冷启动与多岛搜索"]
    Agent <-->|JSON 调度| Model["模型服务"]
    Agent -->|Search 接口| Adapter["CLI 会话适配器"]
    Adapter --> Kernel["src/search/ 调参与复验"]
    Local["covnnl search"] --> Kernel
    Kernel --> Collective["src/collective/ 编译与校验"]
    Collective --> Sim["src/simulation/ 网络仿真"]
    Kernel --> Archive["候选归档与报告"]
```

## 模块边界

[main.rs](../src/main.rs) 将命令交给 [CLI](../src/interfaces/cli/) 并返回退出码。[lib.rs](../src/lib.rs) 声明内核模块，导出任务绑定、网络仿真和项目读写接口。[build.rs](../build.rs) 通过 CMake 构建并链接 [ASTRA-sim 原生桥](../integrations/astra/)。

| 目录 | 职责与依赖 |
|---|---|
| [tools](../src/tools/) | 管理项目目录、文件解析、原子写入和并行编码。可以单独使用，不引入仿真、任务或搜索类型。 |
| [simulation](../src/simulation/) | 以 `Network`、`Plan` 和 `Model` 为输入。[拓扑](../src/simulation/topology/)、[计划](../src/simulation/plan/)、[后端](../src/simulation/backend/)和[报告](../src/simulation/report/)各自管理相关类型和操作。 |
| [collective](../src/collective/) | [任务绑定](../src/collective/task/)与 [IR 检查](../src/collective/ir/)共用[数据类型和约束](../src/collective/contract.rs)。模型、内置算法和项目文件提交的调度都由同一编译器生成执行计划。[诊断](../src/collective/diagnosis/)把仿真报告关联回调度。 |
| [search](../src/search/) | [参数枚举](../src/search/parameters.rs)给出候选点。[评估](../src/search/evaluation.rs)负责计时、独立复验和复跑，三者共用一次编译与计时的实现。[归档](../src/search/archive.rs)负责排序和持久化。可从 Rust 直接调用 `search::optimize`。 |
| [interfaces](../src/interfaces/) | CLI 解析参数。[会话适配器](../src/interfaces/cli/agent.rs)实现 Agent 的搜索接口。[项目会话](../src/interfaces/project/)使用 JSON Lines 操作草稿和运行记录。 |

模块之间保持单向依赖。`tools` 不依赖任何业务类型，`simulation` 不依赖 `collective`，`collective` 与 `search` 复用 `simulation`，`interfaces` 在最外层。这条约束让仿真后端可以脱离任务契约单独使用（例如 `covnnl run NETWORK.yml PLAN.json`）。

## Agent 的调用顺序

### 顶层 Agent 包

| 文件 | 职责 |
|---|---|
| [src/lib.rs](../agent/src/lib.rs) | 定义 `Search` 接口、候选摘要 `Plan` 和评估结果 `Evaluation` |
| [src/config.rs](../agent/src/config.rs) | 解析 YAML，校验模型参数，按主配置文件位置解析各岛的配置路径 |
| [src/client.rs](../agent/src/client.rs) | 使用 reqwest 和 rustls 请求模型，处理超时、认证、响应与用量 |
| [src/prompt.rs](../agent/src/prompt.rs) | 组装任务上下文、筛选反馈字段、提取单份 JSON 调度 |
| [src/cold_start.rs](../agent/src/cold_start.rs) | 逐份复验 5 份 DSL，失败时反馈原因并重写 |
| [prompts/](../agent/prompts/) | 冷启动和多岛搜索分别使用独立指令，共用 DSL 规范。修改后重新构建 |
| [src/workflow.rs](../agent/src/workflow.rs) | 分配调用预算、并发请求、合并候选和判断停止条件 |

### 一次搜索

```mermaid
flowchart LR
    A["任务与集群配置"] --> B["初始 Agent"]
    B -->|一份 DSL| C["调参、仿真与复验"]
    C -->|失败重写或继续下一份| B
    C -->|5 份通过| D["共享 Top-k"]
    D --> E["岛 1"]
    D --> F["岛 2"]
    D --> G["岛 3"]
    E & F & G --> H["阶段合并与去重"]
    H -->|继续搜索| D
    H -->|结束| I["最佳方案与回执"]
```

1. **绑定任务。** [CLI](../src/interfaces/cli/search.rs) 读取任务、硬件档案、网络拓扑和[模型配置](usage.md#模型配置)。已有验证记录达到目标时，直接返回。
2. **冷启动。** 初始 Agent 根据任务和拓扑自主选择方向。每份 DSL 经过调参、仿真和复验。失败时，Agent 根据最近一次错误重写当前方案。通过 5 份后进入多岛搜索，达到目标或用尽预算可提前结束。
3. **建立初始排名。** 每份通过复验的 DSL 都计入进度。共享排名合并历史方案，按结构和执行计划去重，保留最快的至多五份。模型请求失败时切换到下一可用配置继续冷启动。没有可用模型或排名为空时运行本地搜索。
4. **多岛并行。** `fork` 为各岛复制共享候选集。各岛结合任务、拓扑、参考源码、瓶颈和最近四次尝试独立改写 DSL。每轮并发请求，主线程按岛编号执行 `propose`。模型线程不修改内核状态。
5. **跨岛同步。** 每阶段结束后，`exchange` 合并已验证候选并同步排名。达到目标、用完预算、搜索收敛或所有服务不可用时结束。报告汇总请求、用量、尝试与复验回执。估算本机成本时扣除等待模型的时间，并行请求只扣一次。

## 从任务到候选

1. `task`、`evaluate` 和 `search` 共用[任务绑定](../src/collective/task/)，将逻辑通信图映射到物理拓扑。
2. [编译器](../src/collective/compiler.rs)接收项目算法或模型提案。`collective-schedule/v1` 通过[内置调度](../src/collective/schedule/)生成阶段图，`collective-ir/v2` 直接提交阶段图。两者经过同一套区间和资源检查。
3. [搜索内核](../src/search/)枚举参数并去重。在保存更快的候选前，内核会在空缓存中重新编译，核对耗时、任务身份、计划指纹和抽样结果。最优程序按任务和仿真模型分别保存。

## ASTRA 原生调用

[初始化脚本](../integrations/astra/init.sh)只拉取 ASTRA-sim、解析网络库及 yaml-cpp 三个固定版本的依赖。[CMake](../integrations/astra/CMakeLists.txt) 构建原生桥和包级仿真器。

Rust 先检查计划依赖、设备 ID 和可达性，并为显式设备图准备路径。它把网络结构和整份计划通过 `astra_run` 一次交给 C++ 桥。桥在 ASTRA 事件队列上启动就绪任务，由完成回调推进后继任务。规则拓扑的路径由原生拓扑对象选择。[Rust 绑定](../src/simulation/astra.rs) · [C++ 桥](../integrations/astra/bridge.cpp)

| 原生接口 | 在本项目中的用途 |
|---|---|
| `Ring`、`Switch`、`FullyConnected` | 用 Rust 已解析的维度和参数构造规则拓扑。上游也提供从 YAML 读取这些参数的 `NetworkParser` |
| 拥塞模型 `Topology::route(src, dst)`、`send(Chunk)` | 查找路径，一次提交完整路线的 `Chunk(bytes, route, callback, arg)`。终点到达时回调 |
| `Device::connect(dst, bandwidth, latency)`、`Device::send(chunk)` | 构造显式拓扑的有向链路，并把完整路线的块交给第一个设备 |
| 无争用模型 `Topology::send(src, dst, bytes)` | 返回相对延迟。桥据此安排完成回调 |
| `EventQueue::schedule_event`、`proceed`、`finished` | 在原生时钟上调度和处理事件，直至队列排空 |

完整 ASTRA-sim 另有上层 `AstraNetworkAPI`，提供按 rank 的 `sim_send`、`sim_recv` 和仿真时钟接口。它的解析实现按端点、tag、字节数和序号匹配完成事件。当前项目使用上表的解析网络库。ASTRA 处理的是字节数和时序，集合结果的样本值由 Rust 单独核对。[上层 API 头文件](https://github.com/astra-sim/astra-sim/blob/56b533f43940dc93ff0ddfcde72a14faee51cefe/astra-sim/system/AstraNetworkAPI.hh) · [样本核对](communication.md#正确性验证)

## Agent 日志

[CLI](../src/interfaces/cli/telemetry.rs) 为每次运行建立独立的 `tracing` 订阅器和 `agent` span，模型工作线程继承当前上下文。响应按实际完成顺序记录，内核按请求编号依次评估。日志目录名与报告的 `cost_record.run_id` 一致。

仅接收三个日志来源。`covnnl::run` 记录运行进度，`covnnl::call` 记录模型调用，`covnnl::attempt` 记录候选。文件保留全部级别，终端按 `RUST_LOG` 筛选。新增日志时显式选择字段，避免写入请求体、完整响应或带密钥的地址。[日志用法](usage.md#agent-日志)

## 仿真事件、报告和运行开销

CMake 在构建目录的源码副本中对 `Device`、`Link`、`Chunk` 加入观测探针。ASTRA 处理完整路径的转发、FIFO 排队和链路释放，探针记录这些时刻。原生缓冲每满 1024 条交给 Rust，结束时交付余量。Rust 边接收边整理逐跳信息，关键路径等汇总在仿真结束后得出。[探针补丁](../integrations/astra/network-trace.patch) · [事件处理](../src/simulation/events.rs)

`--summary` 路径只保留完成状态和评分所需字段。完整报告的大数组与 `--trace` 日志可并行编码，最多 32 个工作线程槽位。日志按原始 `seq` 顺序输出，编码窗口有固定批数上限。一个进程内的拥塞运行串行访问原生共享事件队列。需要同时跑多组配置时，可用独立 CLI 进程。[仿真入口](../src/simulation/mod.rs) · [并行编码](../src/tools/parallel_json.rs)

## 测试与开发

### 扩展位置

| 需求 | 修改位置 |
|---|---|
| 增加任务语义、资源约束或硬件能力 | [任务绑定](../src/collective/task/)和 [Schema](../src/collective/schema/) |
| 增加通用算法或调参策略 | [Rust 调度模板](../src/collective/schedule/)和[搜索](../src/search/) |
| 修改模型指令和上下文 | [提示词](../agent/prompts/system.txt) |
| 修改多轮协作 | [流程](../agent/src/workflow.rs) |
| 修改项目草稿和分析工具 | [处理逻辑](../src/interfaces/project/)和[参数定义](../src/interfaces/project/tools.json) |
| 修改 IR 校验或仿真 | [集合通信](../src/collective/)和[仿真](../src/simulation/) |

改动格式或语义时，请同步更新相关 JSON Schema、文档和测试。

### 运行测试

每个模块的测试放在同一 Rust 源文件末尾的 `#[cfg(test)] mod tests` 中。Agent 可以独立测试，使用本地模拟响应，无需模型密钥或 ASTRA-sim。

```sh
cargo test --locked -p covnnl-agent
```

先[构建原生依赖](usage.md#安装与构建)，再从仓库根目录运行完整检查。

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
```

按模块筛选时可用 `cargo test --locked -p covnnl interfaces::cli`。涉及缓存、归档或配置的测试使用临时目录，避免修改用户工作区。

[项目首页](../README.md) · [使用指南](usage.md) · [通信任务与优化](communication.md) · [网络仿真与性能分析](simulation.md)
