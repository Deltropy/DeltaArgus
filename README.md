# DeltaArgus (Argus 自适应调研引擎)

**通用型自适应调研引擎（Acquisition & Orchestration Layer）**——由 Agent 自主维护的「快慢双环动态工作流 + L0–L3 自适应采集路由 + Project↔Topic 网状复用 + OpenClaw 分层过程性记忆」，与外部长期重型知识库 / RAG 通过 Append-Only 事件流彻底解耦。

## 核心架构特性

- **快慢双环分离**：快环为确定性 DAG 与沉淀的 L0 脚本（默认零 LLM 成本）；慢环 `Topic Engineer` 仅在冷启动探路、节点失效自愈、向后兼容扩展与定期降维巡检时按工单唤醒。
- **四层采集路由（L0a / L0b / L1 / L2 / L3）**：内置 Fake-200 拦截分类器（区分 `captcha` / `waf` / `login_redirect` / `geo_block` / `spa_shell`）、Native Markdown 协商、Next.js RSC Flight 抽取、`curl_cffi` TLS 指纹拟真、`Scrapling` 自适应解析、`Crawl4AI` 渲染与 `Patchright` 有状态浏览器抓包降维。
- **生产级治理与安全护栏**：
  - 付费请求幂等回执账本与滚动预算熔断（崩溃零重复计费）；
  - 信源 90 天自身中位节奏静默检测与 5 类故障分诊；
  - 去噪规范化哈希与截断 Line Diff（防虚假变更误唤醒下游）；
  - 反间接提示注入（IPI）+ Python AST 静态校验 + 逐跳 SSRF 拦截 + Git 原子回滚。
- **网状数据模型（Project ↔ Topic Pub/Sub）**：多 Project 通过带 Filter、权重与 Trigger 的订阅边复用共享底座 Topic，只采集一次，按实质性 Diff 精准唤醒增量重算。

## 目录结构

```text
DeltaArgus/
├── docs/
│   ├── ARCHITECTURE.md              # V1 完整工程设计规格与 ADRs
│   └── ECOSYSTEM_CONTRACTS.md       # Argus ↔ WorldRAG ↔ Decision-System 三层边界契约备忘
├── engine/                          # 【核心引擎，Agent 只读】
│   └── argus/
│       ├── contracts.py             # 全系统 Pydantic v2 核心数据契约
│       ├── fast_loop/               # 确定性 DAG 执行器、Diff 引擎、事件总线
│       ├── slow_loop/               # Per-Topic Actor、工单队列、7 态状态机、Memory Curator
│       ├── routing/                 # L0a–L3 适配器、Fake-200 分类、SSRF 防护、能力注册表
│       ├── sandbox/                 # AST 审查、隔离 Dry-Run、契约锁、Git 原子操作
│       ├── storage/                 # SQLite WAL、付费回执账本、Append-Only JSONL 流
│       └── eval/                    # ArgusBench 双分母离线评测框架
├── workspace/                       # 【Git 版本化自维护工作区】
│   ├── registry/capabilities.yaml   # L0–L3 工具能力注册表
│   ├── memory/                      # OpenClaw 分层过程性记忆（SOURCES/STRATEGIES/RECIPES/runs）
│   ├── topics/                      # 生产者（含德国移民案例基准 Topic：de_ba_jobs / de_daad_masters）
│   ├── projects/                    # 消费者（读研 vs 双元制双路线订阅示例）
│   └── tickets/                     # 慢环工单与回执审计归档
├── data/                            # 【.gitignore】SQLite 状态库与 Append-Only Snapshot 流
└── tests/                           # 单元测试与 ArgusBench 回归集
```

## 快速开始（开发环境）

本项目锁定 **Python 3.12+** 与 [`uv`](https://docs.astral.sh/uv/) 包管理：

```bash
# 安装基础依赖（含测试工具）
uv sync --extra dev

# 运行契约与配置校验测试
uv run pytest

# 按需安装 L2 / L3 采集依赖
uv sync --extra l2 --extra l3
```

详细架构决策、协议字段、SQLite 账本设计与 V1 MVP 里程碑请阅读 [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)。
