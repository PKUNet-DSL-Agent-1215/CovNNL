# 使用指南

[工作区](#工作区) · [模型配置](#模型配置) · [运行与结果](#运行与结果) · [Agent 日志](#agent-日志) · [验证与回放](#验证与回放) · [常见问题](#常见问题)

## 安装与构建

从[快速开始](../README.md#快速开始)完成安装。下文的命令都在仓库根目录执行。查询 JSON 的例子需要 `jq`。

```sh
target/release/covnnl run --project demo --topology ring4 --plan broadcast --summary
```

这条安装检查使用手写广播计划。预期结果为 4 个 rank、3 笔传输、`makespan_ns = 3059`。下文的 `grad_sync` 是独立的 AllReduce 任务，耗时不同。

## 工作区

工作区默认是 `work/`。Git 跟踪共享硬件、模型配置模板和 Demo 输入。自建项目、算法草稿、报告和私有配置都留在本地。

| 位置 | 用途 |
|---|---|
| [hardware/](../work/hardware/) | 多个项目共用的硬件档案、物理拓扑与模型参数 |
| [agent-config/](../work/agent-config/) | Agent 默认读取工作区中的 `agent-config/default.yaml`，可用 `--agent-config FILE` 覆盖 |
| [project/demo/tasks/](../work/project/demo/tasks/) | 通信任务。用 `--task grad_sync` 选择 `grad_sync.yaml` |
| [project/demo/profiles/](../work/project/demo/profiles/) | 集群档案。优先查找项目内的档案，再查找 `hardware/profiles/` |
| [project/demo/topologies/](../work/project/demo/topologies/) | 拓扑。任务的 `cluster.topology` 决定选用哪一份 |
| [project/demo/plans/](../work/project/demo/plans/) | 手写传输计划，供 `run` 单独测试网络 |
| 项目内的 `algorithms/`、`results/` | 可选的 JSON 调度和用户指定的输出目录 |

任务、档案和拓扑支持 YAML 或 JSON。命令按名称选择文件时省略扩展名。部分拓扑是指向共享硬件目录的相对符号链接，复制到仓库外时可用 `cp -RL` 展开。

### 创建自己的项目

从 Demo 复制最少的输入。下面的命令使用一个新目录，避免把运行结果带入新项目。

```sh
(
  set -e
  project=work/project/my-cluster
  mkdir "$project"
  mkdir "$project/tasks" "$project/profiles" "$project/topologies"
  cp work/project/demo/tasks/grad_sync.yaml "$project/tasks/"
  cp work/project/demo/profiles/demo-ring4.yaml "$project/profiles/"
  cp work/project/demo/topologies/ring4.yml "$project/topologies/"
)
target/release/covnnl configs --project my-cluster
target/release/covnnl task grad_sync --project my-cluster
```

修改[任务与集群档案](communication.md)后，用 `task` 核对逻辑通信图、物理映射和 `search_supported`。运行时将 `--project demo` 换成 `--project my-cluster`，同时更新输出路径。

`--work-dir DIR --project NAME` 选择 `DIR/project/NAME` 和 `DIR/hardware/`。也可以单用 `--config-dir DIR` 指向项目目录。独立放在 `project/` 外的目录会从当前目录的 `work/hardware/` 读取共享档案。

## 模型配置

首次使用请复制[模板](../work/agent-config/default.example.yaml)为 `work/agent-config/default.yaml`。使用 `--work-dir DIR` 时默认读取 `DIR/agent-config/default.yaml`。用 `--agent-config FILE` 直接指定主配置文件。

| 设置 | 用法 |
|---|---|
| `model.model_name` | 服务提供的模型名，可带 `openai/` 前缀 |
| `model.model_kwargs.api_base` | API 根地址，如 `http://127.0.0.1:11434/v1`。程序追加 `/chat/completions` |
| `model.model_kwargs.timeout` | 单次模型请求的总超时，单位为秒。模板和默认值均为 300。建立连接最多等待 15 秒 |
| `api_key` | 直接填写密钥，无需加 `Bearer` 前缀。留空或保留占位值会跳过该模型。无需认证的本地服务可删除整行 |
| `search.islands` | 默认 3 个并行搜索分支。也可填模型配置路径列表，路径相对主配置文件，`null` 复用主配置 |
| `search.rounds_per_stage` | 每个分支每阶段迭代次数，模板为 4，省略此字段时为 2 |
| `search.model_calls` | 冷启动和所有岛共用的请求上限。省略时取岛数 × 每阶段轮数 × 2，模板为 24 次。命令行 `--model-calls N` 优先 |

在 `default.yaml` 顶层填写 `api_key: "你的密钥"`。各岛使用独立配置时，在各自的文件中填写。密钥以明文保存在本地，Git 仅跟踪配置模板，请保留模板中的占位值。运行前确认服务地址允许接收任务、集群配置、候选源码与诊断数据。

## 运行与结果

`target/release/covnnl agent` 默认使用 `--project demo --task grad_sync`。首次检查服务可加 `--model-calls 1`，只请求第一份初始 DSL。切换项目时同时选择新任务，例如 `--project my-cluster --task grad_sync`。用 `--model-calls 0` 可在没有配置文件时运行本地搜索。

冷启动以 5 份通过复验的 DSL 为目标，失败时重写当前方案。每次请求都计入总预算。例如有 1 次重写时，冷启动共用 6 次，模板的 24 次预算还剩 18 次供各岛搜索。`--model-calls 5` 最多请求 5 次，可能只得到部分方案。

Agent 默认更新项目内的 `results/optimization.json`。终端显示进度，重定向或管道仍可从标准输出取得完整 JSON。`--output FILE` 更改报告位置，运行记录仍在项目内。`--output -` 仅向标准输出写报告，跳过日志文件。Agent 默认将编译缓存保留在当前目录下的 `.cache/covnnl/compiled`，供后续验证与回放。

直接调用内核时，使用以下命令保留相同的报告和缓存。

```sh
target/release/covnnl search --project demo --task grad_sync \
  --cache-dir .cache/covnnl/compiled --output work/project/demo/results/optimization.json
```

`covnnl search` 默认使用临时缓存，报告仅写到标准输出。两个入口共享以下搜索参数。

| 参数 | 用途 |
|---|---|
| `--tuning-budget N\|all` | 每个调度结构最多测试的参数点数，默认 256 |
| `--target-ns NS` | 复验耗时达标后提前结束。未指定时报告的 `success` 为 `null` |
| `--model MODEL` | 选择仿真拥塞模型，默认 `congestion_aware`。语言模型名称在 YAML 中配置 |
| `--cache-dir DIR` | 指定持久化编译缓存目录，便于跨进程按候选编号复跑 |
| `--winners-dir DIR` | 单独保存历史最佳方案，实际位置见报告的 `winner_path` |

### 读懂搜索报告

```sh
jq '{stop_reason, calls: (.calls | length), best_ns: .best_candidate.makespan_ns,
     receipt: (.best_candidate.receipt | {candidate_id, data_check, race_count})}' \
  work/project/demo/results/optimization.json
```

在全新工作区使用默认本地搜索，Demo 的参考结果为 **1,464,940 ns**，`data_check` 为 `sampled_match`，`race_count` 为 0。模型提案、手写调度或历史方案可能改变最佳耗时。

`calls` 记录模型请求，`attempts` 记录候选及失败详情，`stages` 记录各岛阶段排名。用下列命令按提交顺序查看初始方案。

```sh
jq '.attempts[] | select(.phase == "cold_start") |
    {number, design, strategy, outcome, makespan_ns, detail, proposal}' \
  work/project/demo/results/optimization.json
```

`ranked` 表示提交时进入排名，`not_ranked` 表示复验通过但未入围，两者都计入冷启动进度。`rejected` 表示评估失败。用 `winner_origin_this_run` 判断是否复用历史方案。通过 `--local-usd-per-hour` 指定本机成本，缺少成本数据时总费用可能未知。汇总达标成本时需设置 `--target-ns`，再用 `target/release/covnnl search-cost` 读取同一任务的一份或多份报告。

### 退出码

`agent` 与 `search` 使用相同的搜索退出码。若本地已有可用候选，模型请求失败时也可能返回 0。请结合 `calls` 和 `stop_reason` 检查模型调用情况。

| 命令 | 退出码 | 含义 |
|---|---|---|
| `search` | 0 | 产生候选并满足所给时限 |
| `search` | 1 | 搜索失败或未达标 |
| `search --mode reference` | 3 | 已显式计时参考图，不计为优化结果 |
| `search`（默认） | 4 | 任务超出后端能力，报告标注阻塞原因 |
| `agent`、`search` | 2 | 参数、配置或搜索会话错误 |
| 其他 | 非零 | 参数或运行错误，原因写到标准错误 |

## Agent 日志

在 `info` 或 `debug` 级别下，终端首行的 `log=` 给出本次运行的日志路径。每次运行单独写一份 `agent.log`，时间为 UTC。可从最新报告的 `cost_record.run_id` 找到对应的日志。

```sh
# 在仓库根目录跟踪最近启动的 Demo
tail -f "$(ls -1d work/project/demo/results/runs/*/agent.log | sort | tail -n 1)"
```

| 查看位置 | 记录内容 |
|---|---|
| 终端 | 请求预算、初始方案和评估结果、初始排名、各岛每轮评估、阶段合并、告警、用量和停止原因 |
| `work/project/demo/results/runs/<run_id>/agent.log` | 包含终端默认进度，以及每次请求的模型、延迟、已知 Token 和费用、候选评估与复验结果 |

用 `number` 关联请求和结果。冷启动中，`design` 为方案序号，重写时保持不变，`verified` 为已通过份数。

每岛每轮一行。以下示例中，岛 2 测试了 3 个参数点，本轮耗时 976,960 ns，岛内最优仍为 732,720 ns。

```text
INFO  岛内评估  number=14  island=2  stage=1  round=3  points=3  candidate_ns=976960  best_ns=732720  outcome=verified
```

`candidate_ns=-` 表示本轮没有计时结果。`best_ns` 在阶段合并后同步到各岛。`latency_ms` 为模型请求耗时，`elapsed_ms` 为步骤实际用时。费用不完整时显示 `model_usd=unknown`。

`RUST_LOG` 只控制终端级别。默认是 `info`，用 `warn` 只看告警和错误，`debug` 显示全部明细。用以下命令可以查看实际生效的模型名、超时秒数、是否携带认证头和请求结果。

```sh
RUST_LOG=info,covnnl::call=debug target/release/covnnl agent
```

日志不记录密钥、完整提示词或模型回复正文。结果报告的 `attempts[].proposal` 含模型原文，分享前请检查内容。

## 验证与回放

以下示例使用 `jq` 从本地搜索报告取出候选编号。先核对样本，再导出可独立回放的 IR、仿真报告、原始事件和时间线。

```sh
candidate_id=$(jq -r '.best_candidate.receipt.candidate_id' work/project/demo/results/optimization.json)

target/release/covnnl verify --candidate "$candidate_id"
target/release/covnnl analyze --candidate "$candidate_id" --text
target/release/covnnl analyze --candidate "$candidate_id" --view ir \
  --output work/project/demo/results/plan.ir.json
target/release/covnnl verify --ir work/project/demo/results/plan.ir.json
target/release/covnnl evaluate --candidate "$candidate_id" \
  --output work/project/demo/results/best-report.json --trace work/project/demo/results/best-events.jsonl
target/release/covnnl export perfetto work/project/demo/results/best-report.json \
  --output work/project/demo/results/best-timeline.json
```

如果原会话使用了自定义 `--cache-dir` 或 `--model`，请在候选复跑、分析和验证时传入相同设置。清理缓存前可导出 IR。导出后只需该文件即可执行 `evaluate --ir` 与 `verify --ir`。[诊断参数与示例](simulation.md#瓶颈诊断)

## 手动比较分块

手动评估需要项目内的源码。以下命令只在文件不存在时写入内置模板。

```sh
mkdir -p work/project/demo/algorithms
test -e work/project/demo/algorithms/comm_two_shot.json || \
  printf '%s\n' '{"format":"collective-schedule/v1","strategy":"two_shot"}' \
    > work/project/demo/algorithms/comm_two_shot.json
for chunks in 4 8; do
  target/release/covnnl evaluate --project demo --task grad_sync \
    --algorithm comm_two_shot --param "chunks_per_rank=$chunks" --summary
done
```

两次评估使用同一任务、拓扑和源码。Rust 对各自分块产生的 IR 校验数据来源及读写依赖，再交给仿真计时。比较 `makespan_ns`，并用 `evaluation.candidate_id` 复跑或分析候选。

## 项目工具会话

`covnnl project-tools` 提供交互式项目操作。每行发送一个 JSON 请求并收到一条回复。`context` 列出当前可用的工具，后续请求通过本会话的 `run_id` 引用结果。[工具参数](../src/interfaces/project/tools.json)

```sh
target/release/covnnl project-tools --project demo --plan broadcast --topology ring4 <<'JSON'
{"tool":"context","input":{}}
{"tool":"simulate","input":{}}
{"tool":"analyze","input":{"run_id":1,"view":"path"}}
{"tool":"runs","input":{"limit":5}}
JSON
```

| 用途 | 操作 |
|---|---|
| 手写计划 | `simulate` 使用默认计划、按名选取计划，或提交内联计划和预设。 |
| 任务草稿 | 用 `--task grad_sync` 打开任务会话。`write_algorithm` 按 `name` 保存草稿，可提供 `source` 或 `from`，都省略时生成直发模板。`view_algorithm` 按行查看，`edit_algorithm` 用唯一原文或起止行号替换。草稿写入项目的 `algorithms/`。 |
| 检查与评估 | `check` 验证完整任务的读写依赖、数据来源和资源。`evaluate` 接受算法名和可选的 `params.chunks_per_rank`，每批最多四个不同值。用 `parent_run_id`、`target` 和 `intent` 对照父候选。`verify` 按 `run_id` 复验，`--optimize` 会话自动验证。 |
| 查看运行 | `runs` 按用时排序，`result` 取回完整记录。`analyze` 可选 `path`、`chains`、`links`、`whatif`、`ops` 等视图。比较两份候选时，用 `diff` 或 `compare` 并传入 `other_run_id`。 |

## 常见问题

- **构建提示缺少 ASTRA-sim**。运行 `sh integrations/astra/init.sh` 初始化固定版本的后端及 yaml-cpp。普通源码压缩包缺少 Git 子模块信息，请使用 Git 克隆仓库。
- **没有模型请求**。`--model-calls 0` 和 `--mode reference` 总会跳过模型。检查 `stop_reason`，其中 `target_reached` 表示已达标，`model_credentials_unavailable` 表示没有可用凭据。
- **请求超时**。连接超时先检查服务地址、代理和网络。模型响应较慢时可调高 `model.model_kwargs.timeout`。同一请求不会自动重发。
- **有请求但没有新方案**。检查 `calls[].error` 和 `attempts[].detail`。服务异常、返回非 JSON 或重复提案时仍可能保留有效的本地结果。
- **无法按编号复跑**。确认搜索时保留了缓存，并传入相同的缓存目录和仿真模型。跨机器复现建议使用导出的 IR 文件。

[项目首页](../README.md) · [系统架构](architecture.md) · [通信任务与优化](communication.md) · [网络仿真与性能分析](simulation.md)
