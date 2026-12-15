# 网络仿真与性能分析

[拓扑](#物理拓扑) · [模型](#选择拥塞模型) · [执行计划](#执行计划) · [性能结果](#性能结果) · [诊断](#瓶颈诊断) · [导出](#导出时间线和依赖图)

用 `run` 直接给手写计划计时，或用 `evaluate` 评估从[通信调度](communication.md)编译出的执行计划。`search` 输出的是候选排名和验证回执。要查看完整仿真时间线，先[复跑候选](usage.md#验证与回放)生成仿真报告。

## 选择仿真后端

| 场景 | 选项 | 观察内容 |
|---|---|---|
| 日常搜索与评估 | 默认 ASTRA-sim 解析后端 | 传输计时、关键路径和链路排队 |
| 看依赖下限 | `--network longest` | 只考虑依赖图最长路径 |
| 看整块排队 | `--network fifo` | 整块传输的先到先服务排队 |
| 估计带宽共享 | `--network flow` | 并发流共享带宽 |
| 研究拥塞控制 | `--network packet` | 数据包、ACK、DCQCN 和 PFC |

`--network` 用于 `run` 和 `evaluate`。搜索复验沿用本次搜索的模型。切换后端需要单独评估，比较不同候选时请固定拓扑、模型和参数。仓库里的 A2 参数尚未经真机标定。

## 物理拓扑

拓扑文件可用 YAML 或 JSON。设备从零开始编号，编号范围使用原生 32 位有符号整数。带宽按 **GiB/s**，即每秒 `2³⁰` 字节，延迟按整数或小数 **ns** 输入。拥塞模型中，两条方向相反的边各自计算带宽和排队。

### 规则拓扑

```yaml
topology:   [Ring, Switch]
npus_count: [4, 2]
bandwidth:  [50.0, 12.5]
latency:    [200, 1500]
```

| 字段 | 约定 |
|---|---|
| `topology` | 每维用 `Ring`、`Switch` 或 `FullyConnected`。环默认双向，交换网络经一台交换机，全连接有直达边 |
| `npus_count` | 每维至少 2 个 rank，所有维度大小的乘积是总 rank 数。第 0 维变化最快 |
| `bandwidth`、`latency` | 每维每条有向物理链路的带宽和传播延迟。带宽为有限正数，延迟为有限非负数 |

数组非空且等长。规则拓扑使用上游路由，例如四卡环的 `0 → 2` 两侧等长时，经 `0 → 1 → 2`。[固定版带宽换算](https://github.com/astra-sim/astra-network-analytical/blob/0f6d65e7de09b5fa0a5c6e5f9a8a943981d6106c/common/NetworkFunction.cc)

### 显式设备图

```yaml
devices: [GPU, GPU, NIC, NVSwitch]
links:
  - {src: 0, dst: 2, bandwidth: 50, latency: 100}
  - {src: 2, dst: 3, bandwidth: 25, latency: 300}
  - {src: 3, dst: 1, bandwidth: 50, latency: 100}
```

`devices` 的数组下标就是设备 ID。省略 `rank_devices` 时，按从 0 开始的连续 GPU 设备编号分配 rank。每项 `links` 只建立一条有向边。上例提供从 0 到 1 的路径，需要返回路径时为每一跳加反向边。Rust 按最少跳数寻路，等长时按邻居 ID 升序访问。自环、重复有向边和不可达的传输会报错。

各流经过同一条有向边时共享该边的 FIFO。设备类型用于标识中继，也可以通过显式共享边表达共同出口。[拓扑解析与路由检查](../src/simulation/topology/mod.rs) · [路由实现](../src/simulation/plan/mod.rs)

### 机器归属和 rank 映射

`rank_devices[rank]` 指向任意设备位置里的 GPU，每张 GPU 必须恰好出现一次。`device_nodes[device]` 枚举每个设备的机器 ID。GPU 和 NIC 都要有归属，机间交换机可用 `null`。机器 ID 可以从 0 连续编号，也可以通过 `nodes` 显式声明，附带的 `ranks` 须与映射一致。`covnnl topology FILE` 用 Rust 仿真器的校验代码检查拓扑，返回 rank 映射、每机卡数和可用传输模型。Rust 任务绑定用同一份校验结果对照档案，并检查任务所需的传输方向是否可达。[拓扑校验](../src/simulation/topology/mod.rs)

同机链路的 `kind` 为 `hccs`、`pix`、`phb` 或 `sys`。机间链路使用 `roce` 或 `sys`，离开或进入一台机器时从该机器的 NIC 通过。已写入链路的带宽和延迟优先使用。绑定任务时，只有 `kind` 的 HCCS/RoCE 链路可分别从档案的 `hccs` 和 `roce` 填充。HCCS 使用 `capacity_bytes_per_s` 与 `alpha_ns`，缺少容量时可从 `beta_ps_per_byte` 换算。RoCE 使用 `nic_bps / (8 × oversubscription)` 与 `alpha_ns`。独立提交原始网络计划时，提供解析后的链路参数。

执行计划的端点是 rank，逐跳跟踪与链路表使用设备 ID。有机器归属时，报告给出 `cross_node_traffic`。它按传输两端所在机器计算线上字节与比例，每笔传输计一次。链路表用 `inter_node` 标记跨机链路。[多机拓扑](../work/hardware/topologies/a2-2x4x8.yml) · [对应档案](../work/hardware/profiles/a2-910b2c-64.yaml)

### 时延与带宽参数

α 表示固定耗时，β 表示每字节的耗时。传输 `B` 字节的链路时间约为 `α + β × B`，计算前先统一单位。配置可选 `alpha_us` 和 `beta_ps_per_byte` 这一对参数，Rust 将它们换成 `latency = α × 1000`（ns）和 `bandwidth = 10¹² / (2³⁰ × β)`（GiB/s）。

```yaml
devices: [GPU, GPU]
links:
  - {src: 0, dst: 1, alpha_us: 18.392, beta_ps_per_byte: 49.297}
```

α 为有限非负数，β 为有限正数。每条显式边只选一组参数，规则拓扑用与维度等长的数组。完整报告中的 `network` 保存换算后的带宽和延迟。上例把 A2 HCCS 的端到端拟合表示为一条等效边，单独发送 1 MiB 得到 **70083 ns**。建模多跳时，每跳使用自身的参数。[八卡 HCCS 参考配置](../work/hardware/topologies/a2-hccs8.yml)

### 操作代价

规则拓扑和显式设备图均可在顶层设置 `op_costs`。省略时采用以下值。

```yaml
op_costs:
  signal_ns: 0
  port_channel: null
  ll_byte_factor: 2
```

| 字段 | 含义 |
|---|---|
| `signal_ns` | 每对跨卡信号到等待的附加延迟，单位 ns，有限且非负 |
| `port_channel` | 默认关闭。写成 `{issue_ns: 500}` 时启用，每个代理请求占用指定的非负有限 ns。500 ns 为示例假设值 |
| `ll_byte_factor` | LL 包的线上字节倍数，有限且至少为 1。最终字节数向上对齐至 16 字节 |

候选诊断列出生效值。启用并使用 PortChannel 时，可查看代理发出开销加倍的模拟结果。

### 选择拥塞模型

`--model` 决定**同一条拓扑上的排队如何计算**。下表适用于默认 ASTRA-sim 后端。

| `--model` | 可用拓扑 | 计算与观测 |
|---|---|---|
| `congestion_aware`，默认 | 一维规则拓扑或显式设备图 | 每个方向独立排队。整块到达中继后转发，可查逐跳等待、释放和到达 |
| `congestion_unaware` | 一维或多维规则拓扑 | 独立计算每笔传输的端到端耗时，可查任务和依赖时间线 |

无争用模型按 `floor(跳数 × latency + bytes / 带宽[B/ns])` 计算单笔传输。多维规则拓扑要求每笔传输只改变一个坐标，例如上面的两维示例可把 `0 → 5` 写成 `0 → 1` 再 `1 → 5`。两个模型的多跳计时公式有差异。查实际排队请读拥塞模型的 `queue_wait_ns`。

## 流级与包级仿真

以下命令使用 Demo 的 [A2 全连接拓扑](../work/hardware/topologies/a2-hccs8.yml)和[广播计划](../work/project/demo/plans/broadcast.json)，由 rank 0 向 rank 1、2、3 各发送 1 KiB。该拓扑包含目标包级模型所需的 α、β 参数。

```sh
target/release/covnnl run --project demo --topology a2-hccs8 --plan broadcast \
  --network flow --flow-profile work/hardware/models/a2-910b2c.yaml --summary
target/release/covnnl run --project demo --topology a2-hccs8 --plan broadcast \
  --network packet --packet-profile work/hardware/models/l1p-910b2c.yaml --summary
```

先检查 `out_of_domain`。若其中包含错误原因，即使命令正常退出，也不能用空的 `makespan_ns` 比较性能。例如，直接将上述拓扑换成 `ring4` 时，目标包级模型会报告缺少 α、β 参数。

### 生成 A2 拓扑

拓扑生成器从 [A2 参数](../work/hardware/models/a2-910b2c.yaml)生成四机拓扑，每机分别采用八卡全互联和两个四卡域。生成的 JSON 仅保存在本地。`generate-a2 --work-dir DIR` 默认读取 `DIR/hardware/models/a2-910b2c.yaml`，写入 `DIR/hardware/topologies/`。重新生成后可使用仓库内的 SHA-256 清单核对文件。

```sh
target/release/covnnl generate-a2
(cd work/hardware/topologies && sha256sum -c a2-910b2c.sha256)
```

## 执行计划

```json
{
  "transfers": [
    {"id": "copy-0", "src": 0, "dst": 1, "bytes": 1024},
    {"id": "forward", "src": 1, "dst": 2, "bytes": 1024, "after": ["reduce-chunk"]}
  ],
  "events": [
    {"id": "reduce-chunk", "kind": "compute", "rank": 1, "duration_ns": 200, "after": ["copy-0"]}
  ]
}
```

- `transfers` 描述通信。每笔包含唯一非空 `id`、不同的 GPU rank `src` 与 `dst`、正整数 `bytes`。
- `events` 可省略。它与传输共享 ID 和模拟时钟，支持 `compute`、`sync`、`wait`，需要指定 `rank`。`duration_ns` 默认 0，时长由计划提供。
- `after` 默认空数组。所有前驱完成后任务才就绪。没有前驱的任务在 0 ns 就绪，独立任务可以重叠。依赖可以引用文件后面的 ID，循环依赖、无效端点和不可达路径会在提交前报错。

上例表示先传输，再在 rank 1 等待计算完成，最后转发。手写计划中的 `duration_ns` 可以建模本地开销。集合通信 IR 中的本地访存、Port 提交与跨卡信号分别使用档案或拓扑声明的代价。[手写重叠计划](../work/project/demo/plans/overlap.json)

## CLI 和 Rust 入口

以下 CLI 命令均使用 `target/release/covnnl`。常用选项见 `--help`。

| 命令 | 输入 |
|---|---|
| `run --topology ring4 --plan broadcast` | 从项目目录选择两个配置，可加 `--project NAME`。计划名用 `-` 时从标准输入读取 |
| `run NETWORK.yml PLAN.json` | 直接给两个文件路径，可选 `--model MODEL` |
| `evaluate REQUEST.json` | JSON 对象包含 `network` 和 `plan`，可选 `model`。也可用 `algorithm`（`ring` 或 `tree`）与 `message_bytes` 生成预设计划。参数为 `-` 时读标准输入 |
| `analyze REPORT.json` | 读取完整仿真报告，路径用 `-` 时读标准输入 |
| `analyze --candidate ID` | 重放缓存候选，生成瓶颈和数据依赖诊断。使用与评估相同的 `--cache-dir` 和 `--model` |
| `preset ring RANKS BYTES` | 生成网络级 AllReduce 计划。算法可改成 `tree`，`BYTES` 是每 rank 输入字节数 |
| `export FORMAT RESULT.json` | 从完整仿真报告导出 `perfetto`、`dot`、`graphml` 或 `json`，可加 `--output FILE` |

`run` 和 `evaluate` 默认输出完整 JSON。用 `--output FILE` 保存报告，或用 `--output -` 明确写到标准输出。`--trace FILE` 另存原始事件，两个文件可以分开放置。指定 `--summary` 只输出评分字段，适合批量搜索。同时指定 `--summary` 和 `--trace` 时仍会收集逐跳事件，终点报告保持摘要格式。CLI 参数或运行错误写到标准错误并返回非零退出码。[算法评估和复跑命令](usage.md#手动比较分块)

| Rust 入口 | 输入与输出 |
|---|---|
| `simulate(&Network, &Plan, Model)` | 返回 `Result<RunResult, String>`，含传输、链路和关键路径 |
| `simulate_summary(&Network, &Plan, Model)` | 返回 `Result<RunSummary, String>`，含模型、rank 数、耗时、逻辑字节数和传输数 |
| `simulate_with_trace(&Network, &Plan, Model, &mut dyn Write)` | 一次运行返回完整报告，并把原始 JSON Lines 写到接收端 |
| `json::write_report(&RunResult, &mut dyn Write)` | 把现有结果编码为 JSON |
| `presets::build_allreduce(algorithm, ranks, message_bytes)` | 按 `ring` 或 `tree` 创建可修改的 `Plan` |
| `export::export(&RunResult, format)` | 生成所选格式的文本 |

从 Rust 调用时，使用 `covnnl` 的[公共接口](../src/lib.rs)。

```rust
use covnnl::{presets::build_allreduce, simulate_summary, Model, Network};

fn evaluate(network_yaml: &str) -> Result<u64, String> {
    let network: Network = serde_yaml_ng::from_str(network_yaml).map_err(|error| error.to_string())?;
    let plan = build_allreduce("ring", 4, 1 << 20)?;
    Ok(simulate_summary(&network, &plan, Model::CongestionAware)?.makespan_ns)
}
```

## 性能结果

本节介绍默认 ASTRA-sim 后端的报告。仿真开始时为零点，时刻和时长都以整数 ns 表示。`bytes` 按字节计。序列化耗时和含传播的到达耗时各自截断为整数 ns，同一纳秒内的事件仍有顺序。

| 字段 | 含义 |
|---|---|
| `makespan_ns` | 从仿真开始到最后一笔传输或本地事件完成。用它比较同一任务和拓扑下的候选 |
| `payload_bytes` | 所有逻辑传输的字节数之和。一笔传输经过多跳时，每一跳各计入该物理边的流量 |
| `transfers[]` | 计划 ID、端点、字节数、依赖和 `start_ns`、`finish_ns`、`duration_ns`。开始指提交传输，完成指整个块到达终点 |
| `transfers[].hops[]` | 每跳的物理端点及 `enqueue_ns`（请求边）、`start_ns`（开始发送）、`tx_end_ns`（释放链路）、`arrival_ns`（到达下一设备） |
| `queue_wait_ns` | 每跳的等待等于开始发送减去请求时刻。按传输或物理边求和后，并发等待可使累计值大于总耗时 |
| `links[]` | 有流量的有向链路，含字节数、占用时长 `busy_ns`、累计排队、峰值等待块数 `peak_queue_depth` 和利用率。利用率为 `busy_ns / makespan_ns`，总时长为零时为 `null` |
| `events[]`、`ranks[]` | 前者记录本地事件的起止。后者统计每个 rank 的端点与本地事件时间区间并集，覆盖期间的等待也算在 `active_ns`，其余时间为 `idle_ns` |
| `critical_path[]` | 一条解释总耗时的因果路径。沿任务依赖和链路释放回溯，并列时取一条 |

无争用报告的 `links`、逐跳明细和链路等待为 `null`。摘要只含 `model`、`rank_count`、`makespan_ns`、`payload_bytes`、`transfer_count`。按 Task 评估时还包含 `evaluation`，其中有候选编号、分块数和编译缓存状态。[结果类型](../src/simulation/report/mod.rs)

### 瓶颈诊断

以下候选查询使用[快速开始](../README.md#快速开始)保存的报告和缓存。

`analyze` 输出 `covnnl.diagnosis.v1`。摘要含时间瀑布、关键路径分解、候选参考值、发现和延迟与带宽敏感度。`--text` 显示便于阅读的摘要。

| 视图 | 参数与内容 |
|---|---|
| `path`、`chains` | 关键路径和线程块链。`chains` 可用 `rank` 与 `tb` 选择组内线程块 |
| `links` | 链路占用、排队、带宽和传播延迟。用物理 `src` 和 `dst` 查看某条有向边上的逐跳记录 |
| `dependencies` | Task 候选的数据依赖和多余等待位置，包含可用的源码行与阶段 |
| `ops` | 按 `id_prefix`、`kind`、`from_ns` 和 `to_ns` 筛选指令。明细默认 10 条，可用 `limit`、`offset` 翻页 |
| `whatif` | 用 `latency_scale`、`bandwidth_scale` 或 `sync_latency_ns` 做估计更改参数的影响。评分仍采用原参数 |

```sh
target/release/covnnl run --topology ring4 --plan broadcast | target/release/covnnl analyze - --text
candidate_id=$(jq -r '.best_candidate.receipt.candidate_id' work/project/demo/results/optimization.json)
target/release/covnnl analyze --candidate "$candidate_id" --view links --param src=0 --param dst=1
target/release/covnnl analyze --candidate "$candidate_id" --whatif sync_latency_ns=18392
```

### 包级瓶颈回执

```sh
target/release/covnnl run --project demo --topology a2-hccs8 --plan broadcast --network packet \
  --packet-profile work/hardware/models/l1p-ns3-adaptive.yaml --bottlenecks --summary
```

`bottlenecks.critical_path` 从最后完工的操作沿实际最晚就绪的前驱回溯。并列时选一条可复现的链，并保留并列数。链上的计算、本地操作、数据传输阶段、最后一次 ACK 尾部和就绪到释放的空档相加，等于 `makespan_ns`。带计算元数据的操作还记录计算量、HBM 字节、两项代价下限和模型计算出的 SM 重叠开销。

`bottlenecks.links` 包含全部有向链路的实际发送字节、串行化占用、队列峰值和 PFC 暂停。`mean_egress_wait_ns` 是在出队组起发时按帧加权的平均等待，`busy_fraction` 的分母是整步时长。传输条目附实际使用的数据与 ACK 路由。关键链描述本次计时，链路负载和队列用于定位要复测的资源。超时或越出包模型适用范围时，`bottlenecks` 为 `null`，原因见 `out_of_domain`。

可同时保存 `--trace-file TRACE.json`，用逐操作轨迹重算依赖时刻以及每条边上的数据与 ACK 字节。包级关键路径单独报告 Port 提交的 `issue_ns` 和跨卡信号等待的 `signal_delay_ns`。两项都计入总耗时。 [包级轨迹实现](../src/simulation/backend/packet.rs)

### 原始事件与逐跳查询

`--trace` 的每行含 `seq`、`time_ns`、`event`、`id` 和 `src/dst`。传输记录含 `bytes`，物理事件含从 0 开始的 `hop`。按 `seq` 读取可保留同一纳秒的事件顺序。

| 事件 | 发生时刻 |
|---|---|
| `task_start`、`task_finish` | 任务发起和最终完成，也适用于本地事件 |
| `link_request` | 块请求物理边，记录决定是否排队前的状态 |
| `enqueue`、`dequeue` | 等待块入队或出队，记录修改后的队列深度 |
| `tx_start`、`tx_end` | 块占用或释放链路。释放后下一个块可发送 |
| `hop_arrival` | 整块到达下一设备，可继续下一跳 |

链路请求及状态变更带 `queue_depth` 和 `link_busy`。前者表示等待块数，后者表示链路是否正在发送。无争用模式记录任务发起和完成。[事件记录定义](../src/simulation/events.rs)

```sh
target/release/covnnl run --project demo --topology ring4 --plan broadcast \
  --output work/project/demo/results/broadcast.json --trace work/project/demo/results/events.jsonl
jq '.transfers[] | select(.id == "to-2") | .hops' work/project/demo/results/broadcast.json
jq -c 'select(.time_ns == 953 and .src == 0 and .dst == 1) | [.seq,.id,.event,.queue_depth]' work/project/demo/results/events.jsonl
```

广播中 `to-2` 与 `to-1` 同时需要 `0 → 1`。`to-1` 在 **953 ns** 释放链路，`to-2` 出队并开始发送，接着在 **2006 ns** 到达 rank 1，在 **3059 ns** 到达 rank 2。请求至开始的 **953 ns** 就是第一跳的排队时间。

### 导出时间线和依赖图

以下命令使用上一节保存的 `broadcast.json` 完整仿真报告。Perfetto 读取时间线 JSON，Graphviz 读取 DOT，Gephi 可读取 GraphML。Perfetto 的事件区间由模拟 ns 换算为 µs。

```sh
target/release/covnnl export perfetto work/project/demo/results/broadcast.json --output work/project/demo/results/timeline.json
target/release/covnnl export dot work/project/demo/results/broadcast.json --output work/project/demo/results/dag.dot
target/release/covnnl export graphml work/project/demo/results/broadcast.json --output work/project/demo/results/dag.graphml
```

[项目首页](../README.md) · [使用指南](usage.md) · [系统架构](architecture.md) · [通信任务与优化](communication.md)
