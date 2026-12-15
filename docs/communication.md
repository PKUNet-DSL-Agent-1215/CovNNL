# 通信任务与优化

[任务定义](#任务定义) · [资源与传输](#资源与传输) · [调度输入](#调度输入) · [执行 IR](#执行-ir) · [搜索策略](#搜索策略) · [正确性验证](#正确性验证) · [归档与缓存](#归档与缓存)

## 任务定义

以 [grad_sync](../work/project/demo/tasks/grad_sync.yaml) 为例。四个 rank 各有 262,144 个 `int32` 元素。每个输出元素等于四个输入在对应位置的和，结果写回原缓冲区。任务允许每个 rank 分成 4、8 或 16 块，每卡暂存最多 2 MiB。候选调度决定具体的传输顺序和归约树。

| 输入 | Demo 中的取值 | 决定什么 |
|---|---|---|
| `comm-task/v2` | [grad_sync.yaml](../work/project/demo/tasks/grad_sync.yaml) | 参与者、数据、计算语义和资源上限 |
| `cluster.profile` | [demo-ring4.yaml](../work/project/demo/profiles/demo-ring4.yaml) | `cluster-profile/v1` 指定节点、每节点卡数、类型和传输能力 |
| `cluster.topology` | [ring4.yml](../work/project/demo/topologies/ring4.yml) | 物理连接、带宽和延迟，详见[网络仿真](simulation.md) |

```sh
target/release/covnnl task grad_sync --project demo
```

先检查 `ranks` 和 `allowed_chunks_per_rank`，再看 `graph` 中的逻辑数据流。若 `search_supported` 为假，检查 `blocking_fields` 和 `backend`。可用 `search --mode reference` 只测参考图的通信耗时，该模式将本地计算成本设为零，按约定返回退出码 3。

### 操作与依赖

每个任务可声明 1 至 3 个操作。`ops` 中的 `group` 指定参与 rank，`after` 表示依赖。跨操作共享数据时，生产方和消费方可用相同的 `tensor` 并声明依赖。纯控制依赖会等待整个前序操作完成。

| `kind` | 要点 |
|---|---|
| `allreduce`、`reduce`、`reduce_scatter` | 用 `op` 指定归约算子，`reduce` 还需要 `root` |
| `broadcast`、`gather`、`scatter` | 指定 `root`。可参考[两组广播](../work/project/demo/tasks/pair_broadcast.yaml) |
| `allgather`、`alltoall` | 按组大小和分片规则检查缓冲区形状 |
| `alltoallv` | 使用独立输入和输出，按 rank 顺序提供互为转置的收发计数矩阵。见 [MoE 交换](../work/project/demo/tasks/expert_exchange.yaml) |
| `sendrecv`、`barrier` | 前者指定 `src`、`dst` 和 `tag`，后者只同步参与者 |
| `pattern` | 用 `tensors`、`transfers` 描述区间传输。见[邻域交换](../work/project/demo/tasks/halo_exchange.yaml) |

`in_place: true` 使用 `buffers.buffer`，非原地操作使用 `buffers.input` 和 `buffers.output`。`barrier` 和 `pattern` 无 `buffers`。缓冲区的 `count` 和 `offset` 以元素计，默认偏移为 0。分块数需要满足任务的整除、组大小和 16 字节对齐要求。

### 任务绑定

Rust 先按照[任务规范](../src/collective/schema/comm-task-v2.schema.json)和[档案规范](../src/collective/schema/cluster-profile-v1.schema.json)检查输入，再由[任务模块](../src/collective/task/)展开参考图，按 `cluster.rank_map` 映射物理卡，核对形状、数据类型和各传输方向的连通性。

`objective.weights` 支持 `latency`、`compute`、`bandwidth`，默认权重分别为 1、0、0。当前搜索按总耗时排序，启用计算或带宽目标时报告该目标尚未建模。

## 资源与传输

档案用 `hardware.resources.compute` 的 `{kind, count}` 列表和 `hardware.resources.concurrency` 的计数映射声明每卡容量。`ai_core`、`vector`、`aicpu` 和 `sm` 都是档案定义的能力名。`memory` 保存 HBM、局部存储与 scratch 参数。`transport.modes` 和 `transport.channels` 接受档案声明的字符串。

任务在每个操作上写 `constraints.compute` 和 `constraints.concurrency`，可同时设置 `scratch_bytes_per_rank`、`zero_copy`、`max_wire_bytes_ratio` 和 `transport: {modes, channels}`。

```yaml
constraints:
  compute: {ai_core: 8}
  concurrency: {streams: 4}
  scratch_bytes_per_rank: 1048576
  zero_copy: true
```

任务校验拒绝档案未声明的能力以及超过容量的上限。候选逐阶段声明计算和并发预算。Rust 根据执行依赖核对可以同时运行的阶段，检查它们的合计用量是否超过任务操作或档案的每卡上限。`declared_only` 表示计算和并发按申报量核对。scratch 由 Rust 按实际分配和使用阶段重新计算。 [候选申报](#执行-ir) · [A2 档案](../work/hardware/profiles/a2-910b2c.yaml)

`backend.modeled_resources` 按档案动态列出支持检查的能力。`resource_evidence` 标明每项采用申报检查还是 IR 检查。传输能力取档案声明与 Rust 后端可用模型的交集。`unmodeled_resources` 和 `unmodeled_transport` 列出档案已声明但当前不可用的能力。`transport_requirements` 给出开启 Port 等模式所需的拓扑代价配置。[传输模型登记](../src/collective/transport.rs)

开启 `zero_copy` 后，Rust 将传输限制在 Simple/Memory 范围内，检查 IR 中的暂存和本地拷贝。启用 Port 需要在拓扑里配置 `op_costs.port_channel.issue_ns`。[网络操作代价](simulation.md#操作代价)

## 调度输入

项目在 `algorithms/` 中保存命名的 JSON 调度。模型提案使用相同格式。可选用 `collective-schedule/v1` 内置模板，也可用 `collective-ir/v2` 描述完整的阶段图。[使用示例](usage.md#手动比较分块) · [内置调度](../src/collective/schedule/)

```json
{
  "format": "collective-schedule/v1",
  "strategy": "reuse",
  "wave": 4
}
```

`strategy` 可取 `direct`、`tree`、`reuse`、`ring` 和 `two_shot`。Rust 按任务的参考数据流、允许分块与资源限制生成执行图。`wave` 为直发调度设置分波阈值，达到指定完成事件数后，后续一波等待前一波完成。默认值 0 关闭分波屏障。[搜索参数](#本地候选与调参)

## 执行 IR

`stages` 是以阶段名为键的对象。每个阶段通过 `op` 引用任务操作，包含 `transfers` 和 `events`。同一操作可以拆成多个阶段，分别安排分块、传输和资源。区域由全局 rank、缓冲槽位、元素偏移和元素个数组成。[IR Schema](../src/collective/schema/collective-ir-v2.schema.json)

- 阶段的 `after` 列出必须整体完成的前驱阶段。每笔工序的 `after` 使用事件依赖，例如 `{"event":"rs0/reduce0","kind":"raw"}` 表示仅读取第一片已完成的归约数据。传输的 `complete` 表示目的数据可读、源区间可以复用。任务操作之间的纯控制依赖会保留完成屏障。阶段屏障是零时长依赖节点，跨卡握手可用 `sync` 和 `wait` 在拓扑的 `signal_ns` 下计时。[阶段依赖检查](../src/collective/ir/stages.rs)
- `protocol` 和 `channel` 按单笔传输、阶段、任务绑定取值。`ll` 按元素宽度计算有效字节，再应用 `ll_byte_factor` 并向上对齐到 16 字节。`port` 使用拓扑的提交开销。协议及线上字节比按任务操作核对。[传输代价](../src/collective/transport.rs)
- `resources` 申报每卡计算与并发预算。`scratch` 通过 `like` 引用缓冲槽位的类型，分配寿命持续到最后一个使用阶段。Rust 检查所有可能重叠的阶段组合，计算与并发按申报量核对，暂存峰值按实际分配重建。
- Rust 在全局事件图上检查读写依赖和跨操作数据就绪，再核对各操作的参考结果。语义指纹覆盖执行图、缓冲类型和参考值定义。可用 `source_map` 为事件附加源码位置。

### 编译与数据竞争

[编译器](../src/collective/compiler.rs) 将模板展开成 IR，绑定任务的类型、参数和物理拓扑，再将通过校验的阶段图转换为仿真计划。模型和用户提交的 JSON 走相同的编译流程。

对同一缓冲区的重叠区间，读取必须等到前序写入完成（RAW），覆盖必须等到旧值读完（WAR），两次写入也要有明确顺序（WAW）。例如，发送尚未完成时就覆盖源分块，会破坏仍在读取的数据。可以为写入添加对传输完成事件的依赖，或将结果写入另一段暂存区。

## 搜索策略

### 本地候选与调参

本地搜索从适用的内置调度和项目 `algorithms/` 目录开始。同名项目文件优先于内置模板。以下划线开头的草稿不会自动加入候选。每个结构默认最多测试 256 个参数点，`--tuning-budget all` 可扫描全部允许的参数组合。

Rust 枚举任务允许的 `chunks_per_rank`。内置 `direct` 与 `reuse` 起点同时比较 `wave` 的 0、4、16 三种取值。项目与模型提交的调度采用文件中的 `wave` 或显式阶段图。预算不足时，优先测试接近默认值的参数组合。[参数枚举](../src/search/parameters.rs)

`tuning.space_size` 统计网格点数，`evaluated` 和 `exhaustive` 记录扫描进度，`errors` 统计校验或仿真失败的点。获胜的 `wave` 触及端点时，`domain_boundaries` 记录取值。`sketch_id` 标识搜索空间，用于跳过重复的模型提案。

### Agent 迭代

初始 Agent 自主探索不同方向，在预算内生成 5 份通过复验的 DSL。每个搜索岛从共享候选出发，结合仿真耗时、瓶颈和最近的失败记录独立改写调度。岛内搜索会跳过重复的搜索空间。

每阶段结束后，Rust 合并已验证候选并按仿真耗时排序。达到目标、耗尽预算、满足停滞条件或所有服务不可用时，Agent 停止迭代。可在[模型配置](usage.md#模型配置)调整调用预算，在[系统架构](architecture.md#agent-的调用顺序)查看会话协议。

## 正确性验证

候选经过 Rust 的全局依赖、区域类型与区间数据来源校验后进入仿真。保存最优方案前，搜索内核在空缓存中重新编译并核对耗时和计划指纹，再用整数样本验证实际归约树的结果。[验证实现](../src/collective/ir/stages.rs)

抽样使用小整数。浮点舍入误差需要在真机上另行验证。

## 归档与缓存

`task_identity` 由规范化任务、档案、绑定拓扑和编译版本生成。历史最佳方案按任务身份和仿真模型归档，默认写入 `$XDG_STATE_HOME/DSL/winners`，未设置时使用 `$HOME/.local/state/DSL/winners`。可用 `--winners-dir` 指定独立目录。[归档逻辑](../src/search/archive.rs)

归档保留原始 JSON `source`、绑定后提交编译的 `execution_source`、选定的 `point` 和复验回执。下一轮模型参考 `execution_source`。手动评估该调度时，用 `--param chunks_per_rank=N` 指定 `point.chunks`。模型尝试的原始回复、逐点测量和复验回执见 `attempts`。

候选编号根据任务身份、调度 JSON 和分块参数计算。按编号回放默认查找 `.cache/covnnl/compiled`。Agent 默认保留该目录下的候选。`search` 默认使用临时缓存，需要跨进程复跑时请传入 `--cache-dir .cache/covnnl/compiled`。[编译与缓存](../src/collective/compiler.rs)

```text
.cache/covnnl/compiled/<candidate_id>/
├── algorithm.json
├── collective-ir.json
├── source_map.json
└── request.json
```

导出的 IR 在 `contract` 中保存缓冲区类型、参考数据流、资源限制和仿真输入。将这份文件交给其他人后，对方可以使用 `verify --ir` 和 `evaluate --ir` 独立验证与计时。[导出和回放命令](usage.md#验证与回放)

[项目首页](../README.md) · [使用指南](usage.md) · [系统架构](architecture.md) · [网络仿真与性能分析](simulation.md)
