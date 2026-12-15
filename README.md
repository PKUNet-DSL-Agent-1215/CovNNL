# CovNNL

[![License · Apache-2.0](docs/assets/license.svg)](LICENSE)

CovNNL 是面向 AI 集群的集合通信算法搜索与仿真工具。给定通信任务、硬件档案和网络拓扑，Rust 内核会搜索调度方案，检查数据依赖与资源限制，通过网络仿真计时，保存已验证候选中用时最短的方案。



![通信任务与集群配置进入 Rust 内核。可选 Agent 根据仿真反馈提出调度，内核校验并保存通过复验的最佳候选。](docs/assets/workflow.png)

## 快速开始



### 1. 安装与构建

在 Linux 上准备 Git、Rust 1.89+、CMake 3.15+ 和 C++17 编译器。

```sh
git clone https://github.com/PKUNet-DSL-Agent-1215/CovNNL
cd CovNNL
sh integrations/astra/init.sh
cargo build --release --locked
```

### 2. 配置模型

复制[配置模板](work/agent-config/default.example.yaml)，在本地 `default.yaml` 填写 `api_key`、`model.model_name` 和 `model.model_kwargs.api_base`。

```sh
cp -n work/agent-config/default.example.yaml work/agent-config/default.yaml
chmod 600 work/agent-config/default.yaml
nano work/agent-config/default.yaml
```

### 3. 运行 Demo

```sh
RUST_LOG=info target/release/covnnl agent # --project demo --task grad_sync
# `--project` 指定项目，默认为 `demo`;`--task` 指定任务，默认为 `grad_sync`。
```


| 报告字段 | 含义 |
|---|---|
| `best_candidate.makespan_ns` | 最佳候选的仿真耗时，单位为纳秒 |
| `best_candidate.receipt` | 候选编号、抽样验证结果和数据竞争计数 |
| `calls`、`stop_reason` | 模型请求记录和搜索停止原因 |

## 测试

请在提交前自行运行以下测试

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
```

## 项目结构

```text
CovNNL/
├── work/                   用户工作区
│   ├── agent-config/       模型与搜索配置
│   ├── hardware/           共享硬件档案、拓扑和仿真参数
│   └── project/demo/       示例任务、拓扑、传输计划和运行结果
├── agent/                  Rust Agent
│   ├── src/                模型客户端、配置、上下文与多岛搜索
│   └── prompts/            编译时嵌入的系统提示词
├── src/                    Rust 内核与命令行
│   ├── collective/         任务绑定、调度编译、校验和诊断
│   ├── search/             参数搜索、复验和方案归档
│   ├── simulation/         网络拓扑、仿真后端和报告
│   ├── interfaces/         命令行与交互会话
│   └── tools/              项目文件与通用工具
├── integrations/astra/     原生仿真接口和构建脚本
├── third_party/            固定版本的外部依赖
├── Cargo.toml              工作区和根包配置
└── docs/                   使用与开发文档
```

## 文档

| 文档 | 适合解决的问题 |
|---|---|
| [使用指南](docs/usage.md) | 如何配置模型、创建项目、运行搜索和复跑结果？ |
| [系统架构](docs/architecture.md) | Agent 如何与内核协作？如何扩展模块、运行测试？ |
| [通信任务与优化](docs/communication.md) | 如何定义任务、编写调度、理解搜索和验证结果？ |
| [网络仿真与性能分析](docs/simulation.md) | 如何选择网络模型、定位瓶颈和导出时间线？ |

## 许可证

CovNNL 采用 [Apache License 2.0](LICENSE)。第三方依赖 [ASTRA-sim](https://github.com/astra-sim/astra-sim) 和 [yaml-cpp](https://github.com/jbeder/yaml-cpp) 各自遵循上游许可证。
