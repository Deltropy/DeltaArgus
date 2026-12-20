# DeltaArgus (Argus 自适应调研引擎)

**通用型自适应调研引擎（Acquisition & Orchestration Layer）**——由 Agent 自主维护的「快慢双环动态工作流 + 三阶段发散侦察收敛 + L0–L3 自适应采集路由 + 2-Hop 因果联查 + OpenClaw 分层过程性记忆」，与外部长期重型知识库 / RAG（如 WorldRAG）及决策系统通过 Append-Only JSONL 事件流彻底解耦。

## 核心架构特性

- **消费侧三阶段发散引擎（`ProjectArchitect`）**：拿到宽泛自然语言目标后，不盲猜下游网页，而是执行 **Stage 1 四轴发散（上游账本 / 制度编码 / 非对称杠杆 / 对抗性排雷）→ Stage 2 实时 L1 侦察 + 自动 Open-API 探针 → Stage 3 因果拓扑收敛**，输出零幻觉 URL 溯源的 `Project`、`Topic`、`STRATEGY.md` 与 `RECON.md`。
- **快慢双环分离 + 2-Hop 实体联查**：
  - **快环（零 LLM 成本）**：确定性执行沉淀的 `fetcher.py` 脚本，支持 `upstream_topic_id` 上游流自动注入（Hop 1 注册库 → Hop 2 实体富化），按规范化哈希与 Line Diff 精准唤醒下游订阅。
  - **慢环（`TopicEngineer` 7 态状态机）**：仅在冷启动建源（`TOPIC_CREATE`）、增量扩展（`TOPIC_EXTEND`）或失效自愈（`TOPIC_HEAL`）时唤醒，串行 Per-Topic Actor 加锁、AST 静态审查、确定性 Schema 契约锁、防硬编码兜底门禁、Soft-404 / 字典字符串泄漏拦截，通过后 Git 原子提交，失败全量回滚。
- **按需多引擎搜索与采集路由（L0a–L3）**：
  - **统一按需 `SearchRouter`**：主路 Tavily → 零 Key Exa 容灾；AI/科技/公众号/X 脉搏自动叠加 **AIHOT 官方 JSON API（零 Key）**；X/Twitter 实时搜索与 X Article 长文按需路由至 **SocialData**（带 `search`/`lookup` 分桶 5xx 风暴熔断）。
  - **L0–L3 分层采集**：内置 Fake-200 分类器（`captcha` / `waf` / `login_redirect` / `geo_block` / `spa_shell` / 浏览器壳页）、Native Markdown 协商、Next.js RSC Flight 抽取、**Firecrawl ↔ Jina Reader 自动容灾**与可选 `Patchright` L3 浏览器抓包降维。
- **生产级治理与安全护栏**：
  - 付费请求幂等回执账本（`PaidReceiptLedger`）与滚动预算熔断（崩溃零重复计费）；
  - 信源 90 天自身中位节奏静默检测与 5 类故障分诊；
  - 反间接提示注入（IPI）+ Python AST 静态校验 + 逐跳 SSRF 拦截 + 凭证同源重定向锁。

## 目录结构

```text
DeltaArgus/
├── docs/
│   ├── ARCHITECTURE.md              # V1 完整工程设计规格与 ADRs
│   └── ECOSYSTEM_CONTRACTS.md       # Argus ↔ WorldRAG ↔ Decision-System 三层边界契约备忘
├── engine/                          # 【核心引擎，Agent 只读】
│   └── argus/
│       ├── contracts.py             # 全系统 Pydantic v2 核心数据契约（含 2-Hop 与 disqualifiers）
│       ├── cli.py                   # CLI 入口（onboard-project / create-topic / extend-topic / run-topic 等）
│       ├── fast_loop/               # 确定性执行器、Diff 引擎、事件总线、90 天静默健康检测
│       ├── slow_loop/               # ProjectArchitect、Per-Topic Actor、工单队列、7 态状态机、Memory Curator
│       ├── providers/               # DeepSeek LLM、Tavily、Exa Keyless、Firecrawl、Jina、SocialData、AIHOT、SearchRouter
│       ├── routing/                 # L0a–L3 适配器、Fake-200 分类、SSRF 防护、Live Prober
│       ├── sandbox/                 # AST 审查、防硬编码门禁、Schema/Soft-404/字典泄漏校验、Git 原子操作
│       ├── storage/                 # SQLite WAL、付费回执账本、Append-Only JSONL 流
│       └── eval/                    # ArgusBench 双分母离线评测框架
├── workspace/                       # 【Git 版本化自维护工作区】
│   ├── registry/capabilities.yaml   # L0–L3 工具能力注册表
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

# 5. 快循环：零 LLM 成本确定性增量采集并写入 Append-Only JSONL
uv run python -m argus run-topic <topic_id>

# 6. 运行全套质量门禁
uv run ruff check && uv run mypy engine && uv run pytest -q
```

详细架构决策、协议字段、SQLite 账本设计与三层边界契约请阅读 [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) 与 [docs/ECOSYSTEM_CONTRACTS.md](docs/ECOSYSTEM_CONTRACTS.md)。

## 灵感来源与致谢（Acknowledgements）

DeltaArgus 的多项生产级采集与治理设计深受开源项目 **[AIHOT](https://github.com/KKKKhazix/AIHOT)**（by [KKKKhazix](https://github.com/KKKKhazix)）启发，特此致谢：

- **Fake-200 拦截分类器与防误杀不变量**：借鉴自 AIHOT 的网页正文判定思想，区分真实长正文与 Cloudflare/Radware/SPA/登录跳转拦截页；
- **付费回执幂等账本与预算熔断（`PaidReceiptLedger`）**：借鉴自 AIHOT 的 `receipts.ts`（`pending` / `received` / `failed` / `unknown` 状态机与崩溃不重复扣费原则）；
- **信源 90 天自身中位节奏静默检测与首导隔离**：借鉴自 AIHOT 的 `health.ts` 与 `first-import` / 48 小时回填隔离机制；
- **多引擎生态互补**：复刻并集成了 AIHOT 实践验证的 **Jina Reader**（L2 容灾渲染）、**SocialData**（X/Twitter 搜索、X Article 长文与分桶 5xx 风暴熔断）以及 **[AIHOT 官方只读 JSON API](https://aihot.news)**（按需补充 X、微信公众号与 AI 实验室动态）。
