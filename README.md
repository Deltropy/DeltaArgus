# DeltaArgus (Argus 自适应调研引擎)

**通用型自适应调研引擎（Acquisition & Orchestration Layer）**——由 Agent 自主维护的「快慢双环动态工作流 + 三阶段发散侦察收敛 + L0–L3 自适应采集路由 + 2-Hop 因果联查 + OpenClaw 分层过程性记忆」，与外部长期重型知识库 / RAG（如 WorldRAG）及决策系统通过 Append-Only JSONL 事件流彻底解耦。

下一阶段见 [Argus → DeltaWorld 路线图](ROADMAP.md)。其中区分现有实现、拟议字段和联调验收条件。

## 核心架构特性

- **消费侧三阶段发散引擎（`ProjectArchitect`）**：拿到宽泛自然语言目标后，不盲猜下游网页，而是执行 **Stage 1 四轴发散（上游账本 / 制度编码 / 非对称杠杆 / 对抗性排雷）→ Stage 2 实时 L1 侦察 + 自动 Open-API 探针 → Stage 3 因果拓扑收敛**，输出零幻觉 URL 溯源的 `Project`、`Topic`、`STRATEGY.md` 与 `RECON.md`。
- **快慢双环分离 + 2-Hop 实体联查 + 独立子进程沙盒**：
  - **快环（零 LLM 成本）**：在剥离宿主机密钥、30s 硬超时与内存护栏的独立子进程沙盒中执行 `fetcher.py`，内置 SQLite 持久化 HTTP 304 零流量缓存、确定性 `AtomicClaim` 原文子串校验、受控原件留存（`ArtifactStore` + JSON Pointer/文本区间溯源 + 四态缺失语义）、SQLite 同事务 Outbox 投递与 `upstream_topic_id` 共键 2-Hop 联查。
  - **慢环（`TopicEngineer` 7 态状态机）**：支持 `RECIPES.md` 域名配方读写闭环与 30 天降维冷却、`downgrade-scan` 定期降维巡检、DeltaWorld 知识缺口去重/冷却/预算治理（`requester.kind="delta_world"`）与人工介入断点恢复（`list-tickets` / `resume-ticket`）。
- **按需多引擎搜索、健康度自学习路由与常驻守护**：
  - **Capability Registry 自适应选路**：动态加载 `capabilities.yaml`（含 `aihot_api` / `jina_reader` / `socialdata_x`），按历史成功率 EMA、覆盖域、成本与延迟动态排序并写回健康度。
  - **L0–L3 分层采集**：L0a `httpx` + L0b `curl_cffi` 真 TLS JA3/JA4 指纹拟真 + L1 多引擎 `SearchRouter` + L2 Firecrawl ↔ Jina 容灾 + L3 `PatchrightXhrSniffer` 抓包探路。
  - **混合触发守护（`argus daemon`）**：按各 Topic `schedule_cron` 常驻调度，并提供 `argus dispatch-signal` 与本地异步 HTTP Webhook（`/v1/signals`、`/v1/tickets`、`/health`）承接 DeltaWorld 知识缺口与 DeltaCassandra VoI 反向补采。
- **生产级治理与安全护栏**：
  - 付费请求幂等回执账本（`PaidReceiptLedger`）与滚动预算熔断（崩溃零重复计费）；
  - 信源 90 天自身中位节奏静默检测与 5 类故障分诊；
  - 反间接提示注入（IPI）+ Python AST 静态校验 + 逐跳 SSRF 拦截 + 凭证同源重定向锁。

## 目录结构

```text
DeltaArgus/
├── docs/
│   ├── ARCHITECTURE.md              # V1 完整工程设计规格与 ADRs
│   ├── ECOSYSTEM_CONTRACTS.md       # Argus ↔ WorldRAG ↔ Decision-System 三层边界契约备忘
│   └── schemas/                     # V1/V2 标准化 JSON Schema 与脱敏样例
├── engine/                          # 【核心引擎，Agent 只读】
│   └── argus/
│       ├── contracts.py             # 全系统 Pydantic v2 核心数据契约（V1/V2、ExternalSignal、ArtifactRef 等）
│       ├── cli.py                   # CLI 入口（run-topic / daemon / dispatch-signal / downgrade-scan / replay-stream / verify-artifact 等）
│       ├── fast_loop/               # 确定性执行器、Diff/Claim/溯源、事件总线、Cron 守护、降维巡检、90 天健康检测
│       ├── slow_loop/               # ProjectArchitect、Per-Topic Actor、工单队列、7 态状态机、缺口治理、Memory Curator
│       ├── providers/               # DeepSeek LLM、Tavily、Exa Keyless、Firecrawl、Jina、SocialData、AIHOT、SearchRouter
│       ├── routing/                 # L0a/L0b(curl_cffi)–L3(Patchright)、Fake-200 分类、SSRF、RECIPES、能力与来源注册表
│       ├── sandbox/                 # AST 审查、独立子进程沙盒(worker/subprocess_runner)、防硬编码与 Schema 校验、Git 原子操作
│       ├── storage/                 # SQLite WAL、Outbox/分区恢复双读、受控原件存储、HTTP 304 缓存、付费回执账本
│       └── eval/                    # ArgusBench 双分母与 V2 完整交付/原件可定位离线评测框架
├── workspace/                       # 【Git 版本化自维护工作区】
│   ├── registry/                    # capabilities.yaml（能力健康度）与 sources.yaml（来源/转载链/等级治理）
│   ├── memory/                      # OpenClaw 分层过程性记忆（SOURCES/STRATEGIES/RECIPES/runs）
│   ├── topics/                      # 生产者（已跨德/澳/美三领域实跑验证：Arbeitnow / ARC API / ClinicalTrials v2 / DOJ 28 CFR 202 等）
│   ├── projects/                    # 消费者订阅与策略拆解（含 STRATEGY.md 与 RECON.md）
│   └── tickets/                     # 慢环工单与回执审计归档
├── data/                            # 【.gitignore】SQLite 状态库与 Append-Only Snapshot 流
└── tests/                           # 单元测试与门禁回归集
```

## 快速开始

本项目锁定 **Python 3.12+** 与 [`uv`](https://docs.astral.sh/uv/) 包管理：

```bash
# 1. 安装依赖（含开发测试工具）
uv sync --extra dev

# 2. 配置 .env（必填 LLM_API_KEY；TAVILY_API_KEY / FIRECRAWL_API_KEY / JINA_API_KEY / SOCIALDATA_API_KEY 按需选配）
# 检查所有可用模型与搜索引擎连通性（含零 Key 的 Exa Keyless、AIHOT 与 Jina 兜底）
uv run python -m argus check-providers

# 3. 消费侧：输入一句宽泛目标，自动执行三阶段发散-侦察-收敛并生成 Topics & Tickets
uv run python -m argus onboard-project "你的宽泛调研目标与个人约束"

# 4. 生产侧：自主探测、写脚本、过门禁并原子提交
uv run python -m argus create-topic <topic_id>
uv run python -m argus extend-topic <topic_id> "补充过滤或富化要求"

# 5. 快循环：零 LLM 成本确定性增量采集（子进程沙盒 + HTTP 304 + V2 Outbox & 原件溯源）
uv run python -m argus run-topic <topic_id>

# 6. 常驻调度、外部信号触发、降维巡检、工单恢复与流回放/原件核验
uv run python -m argus daemon --webhook-port 8787
uv run python -m argus dispatch-signal --source delta_world --kind knowledge_gap --topic-id <topic_id> --gap-id gap_01 --query "补充缺失指标"
uv run python -m argus downgrade-scan --dry-run
uv run python -m argus list-tickets --status suspended
uv run python -m argus resume-ticket <ticket_id> --note "已人工完成登录/验证" --execute
uv run python -m argus flush-outbox
uv run python -m argus replay-stream <topic_id> --redeliver-gaps
uv run python -m argus verify-artifact <topic_id> <event_id> <field_name> --scopes public,internal

# 7. 运行全套质量门禁
uv run ruff check && uv run mypy engine && uv run pytest -q
```

详细架构决策、协议字段、SQLite 账本设计与三层边界契约请阅读 [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) 与 [docs/ECOSYSTEM_CONTRACTS.md](docs/ECOSYSTEM_CONTRACTS.md)。

## 灵感来源与致谢（Acknowledgements）

DeltaArgus 的多项生产级采集与治理设计深受开源项目 **[AIHOT](https://github.com/KKKKhazix/AIHOT)**（by [KKKKhazix](https://github.com/KKKKhazix)）启发，特此致谢：

- **Fake-200 拦截分类器与防误杀不变量**：借鉴自 AIHOT 的网页正文判定思想，区分真实长正文与 Cloudflare/Radware/SPA/登录跳转拦截页；
- **付费回执幂等账本与预算熔断（`PaidReceiptLedger`）**：借鉴自 AIHOT 的 `receipts.ts`（`pending` / `received` / `failed` / `unknown` 状态机与崩溃不重复扣费原则）；
- **信源 90 天自身中位节奏静默检测与首导隔离**：借鉴自 AIHOT 的 `health.ts` 与 `first-import` / 48 小时回填隔离机制；
- **多引擎生态互补**：复刻并集成了 AIHOT 实践验证的 **Jina Reader**（L2 容灾渲染）、**SocialData**（X/Twitter 搜索、X Article 长文与分桶 5xx 风暴熔断）以及 **[AIHOT 官方只读 JSON API](https://aihot.news)**（按需补充 X、微信公众号与 AI 实验室动态）。
