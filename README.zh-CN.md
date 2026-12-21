<p align="center">
  <img src="docs/assets/argus-cover.png" alt="Argus — Adaptive Research Acquisition & Orchestration Engine" width="100%" />
</p>

<h1 align="center">Argus</h1>

<p align="center">
  <strong>通用型自适应调研采集与编排引擎（Adaptive Research Acquisition & Orchestration Layer）</strong>
</p>

<p align="center">
  <a href="README.md">English</a> · <strong>简体中文</strong>
</p>

<p align="center">
  <img src="https://img.shields.io/badge/Python-3.12%2B-3776AB?style=flat-square&logo=python&logoColor=white" alt="Python 3.12+" />
  <img src="https://img.shields.io/badge/Pydantic-v2-E92063?style=flat-square&logo=pydantic&logoColor=white" alt="Pydantic v2" />
  <img src="https://img.shields.io/badge/SQLite-WAL%20Outbox-003B57?style=flat-square&logo=sqlite&logoColor=white" alt="SQLite WAL" />
  <img src="https://img.shields.io/badge/asyncio-Local--First-4B8BBE?style=flat-square" alt="asyncio" />
  <img src="https://img.shields.io/badge/uv-Package%20Manager-DE5FE9?style=flat-square" alt="uv" />
  <img src="https://img.shields.io/badge/TLS-curl__cffi%20JA4-0EA5E9?style=flat-square" alt="curl_cffi" />
  <img src="https://img.shields.io/badge/mypy-strict-2A6DB2?style=flat-square" alt="mypy strict" />
  <img src="https://img.shields.io/badge/ruff-checked-D7FF64?style=flat-square&logo=ruff&logoColor=111" alt="ruff" />
  <img src="https://img.shields.io/badge/Event%20Stream-V1%2FV2%20Dual--Read-F59E0B?style=flat-square" alt="V1/V2 Event Stream" />
</p>

---

## 项目定位

**Argus** 是面向长期演化调研任务的**感知与自适应采集编排层**，专注于交付**可复核、可追溯、确定性**的观测事件流，并与下游长期世界建模 / RAG（World）及量化决策层（Decision）彻底解耦：

- **Argus 负责**：意图拆解与信源侦察、L0a–L3 自适应采集与降维、独立子进程沙盒执行、原件留存与字段级溯源、事务性 Outbox 投递与来源治理。
- **下游 World / Decision 负责**：跨来源实体归一、时间解释、冲突裁决、知识图谱重建与基于信息价值（VoI）的反向补采派单。

> 下一阶段出站契约演进与联调验收标准见 [ROADMAP.md](ROADMAP.md)，完整工程架构与生态边界契约见 [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) 与 [docs/ECOSYSTEM_CONTRACTS.md](docs/ECOSYSTEM_CONTRACTS.md)。

---

## 系统架构与核心流程

### 1. 快慢双环与生态闭环架构

```mermaid
flowchart TB
    subgraph Triggers["混合触发与事件总线"]
        CRON["Cron 定时调度 (argus daemon)"]
        SIGNAL["外部信号 Webhook / CLI\n(DeltaWorld 缺口 / DeltaCassandra VoI)"]
    end

    subgraph FastLoop["快环：确定性执行器（零 LLM 成本）"]
        SANDBOX["独立子进程沙盒\n(AST 校验 / 无密钥环境 / 30s 超时)"]
        ROUTE["L0a-L3 采集路由\n(SQLite 304 缓存 + SSRF 逐跳拦截)"]
        GROUND["去噪哈希 + Line Diff + 原件留存\n(JSON Pointer 溯源 / AtomicClaim 子串校验)"]
        HEALTH["90 天自身节奏监控 & 5 类故障分诊"]
    end

    subgraph SlowLoop["慢环：Meta-Agent 维护者（按工单唤醒）"]
        PA["ProjectArchitect\n(发散 -> 侦察 -> 拓扑收敛)"]
        TE["TopicEngineer 7 态状态机\n(DIAGNOSE -> PROBE -> PATCH -> VERIFY -> COMMIT)"]
        GOV["治理护栏\n(RECIPES 配方 / 缺口去重预算 / 付费幂等账本)"]
    end

    subgraph Storage["双域持久化与出站契约"]
        WS["workspace/ (Git 版本化)\ntopics / projects / registry / memory"]
        OUTBOX["SQLite WAL Outbox + ArtifactStore\n(同事务索引与原件权限隔离)"]
        STREAM["data/streams/*.jsonl\n(Append-Only V2 快照流 + 轻量运行回执)"]
        DOWNSTREAM["下游 World / Decision 系统"]
    end

    CRON --> SANDBOX
    SIGNAL --> GOV
    SIGNAL --> SANDBOX
    SANDBOX --> ROUTE --> GROUND --> OUTBOX --> STREAM --> DOWNSTREAM
    ROUTE --> HEALTH
    HEALTH -- "派发 TOPIC_HEAL" --> TE
    PA -- "派发 TOPIC_CREATE / EXTEND" --> TE
    GOV <--> TE
    TE -- "沙盒 VERIFY + Git 原子提交" --> WS
    WS --> SANDBOX
    DOWNSTREAM -. "知识缺口 / VoI 反向派单" .-> SIGNAL
```

### 2. L0a–L3 自适应升级与降维巡检流程

```mermaid
flowchart LR
    START["DIAGNOSE\n读取 RECIPES.md 域名配方"] --> L0A["L0a: httpx\nREST / RSS / Markdown / RSC"]
    L0A -- "ok" --> VERIFY["VERIFY\n子进程脱离重放 + 契约锁"]
    L0A -- "WAF / 403 / 429" --> L0B["L0b: curl_cffi\nChrome/Safari JA4 指纹拟真"]
    L0B -- "ok" --> VERIFY
    L0A -- "SPA 空壳" --> L2["L2: Firecrawl <-> Jina\nCapability Registry 健康度动态选路"]
    L0B -- "仍受限" --> L2
    L2 -- "ok" --> VERIFY
    L0A -- "CAPTCHA / 登录墙\n(跳过 L2 省额度)" --> L3["L3: Patchright CDP\nXHR 抓包 / 人工断点挂起"]
    L2 -- "强反爬" --> L3
    L3 -- "抓获 XHR 尝试降维" --> VERIFY
    VERIFY -- "通过" --> COMMIT["COMMIT\n原子提交并写回 RECIPES.md"]
    VERIFY -- "脱离重放失败\n(动态签名/短时 Token)" --> COOLDOWN["写回 RECIPES.md\n标记 30 天降维冷却期"]
    COMMIT -. "定期 argus downgrade-scan" .-> L0A
```

---

## 核心特性

| 能力域 | 核心设计 |
| :--- | :--- |
| **三阶段发散侦察（`ProjectArchitect`）** | 接收宽泛调研目标后，执行「四轴发散（上游账本 / 制度编码 / 非对称杠杆 / 对抗排雷）→ 实时 L1 侦察与 Open-API 探针 → 因果拓扑收敛」，产出带 2-Hop 依赖的 `Project`、`Topic`、`STRATEGY.md` 与 `RECON.md`。 |
| **四层自适应采集路由（L0a–L3）** | 覆盖 `httpx`（L0a）、`curl_cffi` TLS 指纹拟真（L0b）、多引擎 `SearchRouter`（L1：Tavily / Exa Keyless / AIHOT JSON API / SocialData X）、Firecrawl ↔ Jina Reader 容灾（L2）及 `Patchright` XHR 抓包（L3）；由 `CapabilityRegistry` 按成功率 EMA、覆盖域、成本与延迟动态选路。 |
| **快慢双环与独立子进程沙盒** | 快环在剥离宿主机密钥环境变量、30s 硬超时与内存护栏的独立子进程中运行 `fetcher.py`，支持 SQLite 持久化 HTTP 304 零流量缓存；慢环由 `TopicEngineer` 7 态状态机驱动，串行 Per-Topic Actor 加锁、AST 审查、防硬编码兜底校验与 Git 原子回滚。 |
| **V2 记录身份与事务性 Outbox（A1）** | Topic 声明版本化 `identity_fields`（作用域限定于 `producer + topic + source`，无稳定键标为 `provisional` 禁止自动覆盖）；SQLite 同事务写 `snapshot_index` 与 `stream_outbox` 再可重试刷盘；支持 A→B→A 版本链、共键 2-Hop 读取、分区游标恢复、尾部半行重读、坏行隔离、缺号补发与同 `event_id` 冲突告警。 |
| **可复核原件与四态缺失语义（A2）** | `ArtifactStore` 按许可与访问范围（`public` / `internal` / `restricted`）留存原始响应并剥离敏感请求头；结构化字段绑定 JSON Pointer 与原文区间，`AtomicClaim` 显式区分 `grounded_in="raw_artifact"` 与 `"derived_payload"`；严格区分 `present` / `explicit_false` / `not_provided` / `parse_failed` / `explicitly_cleared` 以及 `404` / `fetch_failed`，绝不伪造世界事实删除。 |
| **来源治理、混合触发与定向补采（A3）** | `SourceRegistry` 维护发布者、转载链与等级依据（未知来源显式标 `unknown`，转载链不重复计为多份独立来源）；`argus daemon` 提供 Cron 调度与本地异步 Webhook；`GapGovernanceGuard` 对 `requester.kind="delta_world"` 知识缺口执行去重、冷却、尝试上限与累计预算熔断。 |

---

## 采集层级对比（L0a–L3）

| 层级 | 技术栈 | 典型场景 | 成本 |
| :--- | :--- | :--- | :--- |
| **L0a** | `httpx` + `feedparser` + Native Markdown + Next.js RSC | 公开 REST API、RSS、文档站、静态 SSR | 零成本 |
| **L0b** | `curl_cffi`（Chrome/Safari JA3/JA4 TLS 拟真）+ `BeautifulSoup` | TLS 指纹风控站、逆向成功的 XHR JSON 接口 | 零成本 |
| **L1** | `SearchRouter`（Tavily / Exa Keyless / AIHOT / SocialData X） | 广度信源发现、失效 URL 替补、跨站线索检索 | 极低 / 免费 |
| **L2** | Firecrawl ↔ Jina Reader（由 `CapabilityRegistry` 自学习选路） | 纯前端 SPA 渲染、复杂页面转 Markdown | 低–中 |
| **L3** | 本地常驻 Chrome CDP + `Patchright` XHR 抓包 + 人工断点恢复 | 登录墙、SSO/Cookie 维持、CAPTCHA 与冷启动抓包降维 | 高（按需） |

---

## 目录结构

```text
Argus/
├── ROADMAP.md                        # A1/A2/A3 出站契约演进与验收清单
├── docs/
│   ├── ARCHITECTURE.md               # V1 核心架构规格与 ADRs
│   ├── ECOSYSTEM_CONTRACTS.md        # Argus <-> World <-> Decision 三层契约备忘
│   ├── assets/argus-cover.png        # 项目概念封面图
│   └── schemas/                      # V1/V2 JSON Schema 与脱敏样例
├── engine/                           # 【核心引擎，Agent 只读】
│   └── argus/
│       ├── contracts.py              # Pydantic v2 全系统数据契约（V1/V2、Signal、ArtifactRef 等）
│       ├── cli.py                    # 统一 CLI 入口
│       ├── ranking.py                # 时效半衰期衰减、权威排序与转载链去重
│       ├── fast_loop/                # 快环执行器、Diff/Claim/溯源、事件总线、Cron 守护、降维巡检、健康监控
│       ├── slow_loop/                # ProjectArchitect、TopicEngineer、Actor 邮箱、缺口治理、Memory Curator
│       ├── providers/                # OpenAI 兼容 LLM、Tavily、Exa、Firecrawl、Jina、SocialData、AIHOT
│       ├── routing/                  # Guarded HTTP (httpx/curl_cffi)、Fake-200、SSRF、RECIPES、能力与来源注册表
│       ├── sandbox/                  # AST 审查、独立子进程沙盒 (worker/subprocess_runner)、Schema 校验、Git 原子操作
│       ├── storage/                  # SQLite WAL、Outbox、分区恢复双读、受控原件库、HTTP 304 缓存、付费回执账本
│       └── eval/                     # ArgusBench 双分母与 V2 完整交付/原件可定位评测
├── workspace/                        # 【Git 版本化自维护工作区】
│   ├── registry/                     # capabilities.yaml（能力健康度）与 sources.yaml（来源/转载链/等级）
│   ├── memory/                       # OpenClaw 分层记忆（RECIPES / SOURCES / STRATEGIES / runs）
│   ├── topics/                       # 生产者声明与沉淀的确定性 fetcher.py
│   ├── projects/                     # 消费者目标、订阅边与策略/侦察报告
│   └── tickets/                      # 慢环工单回执归档
├── data/                             # 【.gitignore】SQLite 状态库、受控原件与 Append-Only JSONL 流
└── tests/                            # 单元、门禁与 A1/A2/A3 验收测试集
```

---

## 快速开始（开箱即用）

环境要求：**Python 3.12+** 与 [`uv`](https://docs.astral.sh/uv/)。

```bash
# 1. 克隆并安装依赖（含开发与测试工具）
git clone https://github.com/Deltropy/DeltaArgus.git
cd DeltaArgus
uv sync --extra dev

# 2. 运行首次引导向导（配置 .env 模型预设、初始化 SQLite 并做环境体检）
uv run argus init          # 随时可运行 `uv run argus doctor` 检查运行状态
uv run argus check-providers

# 3. 消费侧：Stage-0 高分叉澄清提问，随后自动执行五轴发散-侦察-收敛并生成 Topics、GoalGraph 与 Tickets
uv run argus clarify "你的宽泛调研目标"
uv run argus onboard-project "你的调研目标与约束条件" --interactive

# 4. 生产侧：自主探测、生成脚本、沙盒验证并原子提交
uv run argus create-topic <topic_id>
uv run argus extend-topic <topic_id> "补充过滤或富化规则"

# 5. 快循环：独立子进程沙盒 + HTTP 304 + V2 Outbox & 原件溯源落盘
uv run argus run-topic <topic_id>
uv run argus run-all --auto-heal          # 默认遵守失败退避窗口（--force 可强制覆盖）
```

### 常用运维与集成命令

```bash
# 常驻 Cron 调度 + 周期性 SourceScout 巡检 + 本地异步 HTTP Webhook（默认 127.0.0.1:8787）
# 提供：GET /health、GET /v1/tickets、GET /v1/sources/scores、GET /v1/candidates、
#       GET /v1/topics/<topic_id>/history、GET /v1/projects/<project_id>/goal-graph、
#       POST /v1/clarify、POST /v1/signals
uv run python -m argus daemon --webhook-port 8787 --auto-heal --scout-interval-hours 24

# 注入外部信号（DeltaWorld 知识缺口 / DeltaCassandra VoI / Webhook）
uv run python -m argus dispatch-signal \
  --source delta_world --kind knowledge_gap \
  --topic-id <topic_id> --gap-id gap_001 --query "补充缺失指标"

# 定期巡检 L2/L3 Topic 是否可降维至 L0a/L0b（遵守 RECIPES.md 30 天冷却期）
uv run python -m argus downgrade-scan --dry-run

# 分析非线性 AND/OR 目标路径图（瓶颈/倒推/阻断模拟）与社交已达成者逆向画像挖掘
uv run python -m argus goal-graph <project_id> --backchain <stage_id> --simulate-block <topic_or_node_id>
uv run python -m argus mine-personas <project_id> --stage <stage_id> --apply-graph

# 查看动态信源评分、自动退市检查与主动新信源侦察晋升
uv run python -m argus source-scores --retire-check
uv run python -m argus scout-sources --promote

# 查看挂起工单并在人工解决登录墙/验证码后一键恢复执行
uv run python -m argus list-tickets --status suspended
uv run python -m argus resume-ticket <ticket_id> --note "已完成本地登录" --execute

# SQLite Outbox 补刷、分区流回放、时间旅行/版本对照与原件离线核验
uv run python -m argus flush-outbox
uv run python -m argus replay-stream <topic_id> --redeliver-gaps
uv run python -m argus history <topic_id> --as-of 2026-12-20
uv run python -m argus history <topic_id> --item-key <key> --from-rev 1 --to-rev 2
uv run python -m argus verify-artifact <topic_id> <event_id> <field_name> --scopes public,internal

# 离线评测与全套质量门禁
uv run python -m argus bench
uv run ruff check && uv run mypy engine && uv run pytest -q
```

---

## 文档与契约索引

| 文档 / 资产 | 说明 |
| :--- | :--- |
| [ROADMAP.md](ROADMAP.md) | Argus 自适应、时间知识库、目标路径图、澄清闸门与开箱体验路线图（A1–A13） |
| [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) | 工程技术规格、架构决策记录（ADRs）与安全护栏 |
| [docs/ECOSYSTEM_CONTRACTS.md](docs/ECOSYSTEM_CONTRACTS.md) | Argus ↔ World ↔ Decision 三层生态边界契约备忘 |
| [docs/schemas/snapshot_event.v2.schema.json](docs/schemas/snapshot_event.v2.schema.json) | V2 `SnapshotEvent` 标准 JSON Schema（兼容 [V1 Schema](docs/schemas/snapshot_event.v1.schema.json)） |
| [docs/schemas/run_receipt.v2.schema.json](docs/schemas/run_receipt.v2.schema.json) | 轻量运行回执 `RunReceiptEvent` JSON Schema |
| [docs/schemas/samples/](docs/schemas/samples/) | 脱敏 V1 / V2 完整事件样例 |

---

## 致谢（Acknowledgements）

Argus 的多项生产级采集与治理机制受到开源项目 **[AIHOT](https://github.com/KKKKhazix/AIHOT)**（by [KKKKhazix](https://github.com/KKKKhazix)）深度启发，特此致谢：

- **Fake-200 拦截分类器与防误杀不变量**：准确区分真实长正文与 Cloudflare / Radware / SPA 空壳 / 登录跳转页；
- **付费回执幂等账本与预算熔断（`PaidReceiptLedger`）**：`pending` / `received` / `failed` / `unknown` 状态机确保网络超时或崩溃后零重复扣费；
- **信源 90 天自身中位节奏静默检测与首导隔离**：避免历史回灌刷屏与固定窗口误报；
- **多引擎互补接入**：集成 Jina Reader L2 容灾、SocialData X 搜索与分桶 5xx 风暴熔断，以及 [AIHOT 官方 JSON API](https://aihot.news)。
