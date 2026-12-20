# Argus V1 — 工程架构与技术规格说明书

> **版本**：v1.0-spec  
> **日期**：2026-12-20  
> **项目定位**：通用型自适应调研引擎（Acquisition & Orchestration Layer），将多源自适应采集与长期重型知识库 / RAG 彻底解耦。  
> **架构来源融合**：原始 Argus 双环 + 网状 Pub/Sub + OpenClaw 记忆设计 × 2025–2026 反爬/编排生态调研 × `KKKKhazix/AIHOT` 生产源码深度审计。

---

## 1. 架构决策记录（ADRs）

### ADR-001：核心技术栈锁定 **Python 3.12+ (`uv` + `Pydantic v2` + `SQLite WAL` + `asyncio`)**
* **决策**：V1 采用纯 Python 3.12+ 单语言栈，不引入 TypeScript/Python 双语言跨进程桥接。
* **依据**：
  1. **L0–L3 采集与反爬护城河压倒性集中在 Python 生态**：`curl_cffi`（TLS/JA3/JA4 拟真）、`Scrapling`（自适应抗 DOM 改版解析）、`Crawl4AI`（Apache 2.0 自托管 JS 渲染转 Markdown）、`Patchright`（CDP 反检测 Chromium）、`Camoufox`（C++ 源码级反指纹 Firefox）均为 Python 一等公民。
  2. **LLM 生成与静态护栏最顺滑**：`Topic Engineer` 生成 L0 Python 脚本成功率最高；Python 标准库内置 `ast` 模块，可零依赖实现执行前静态安全审查。
  3. **AIHOT 精华可无损移植**：AIHOT 源码中最具价值的模块（Fake-200 拦截分类、Next.js RSC Flight 抽取、规范化去噪哈希与 Diff、SSRF 逐跳检查、付费请求幂等回执、90 天信源节奏检测、双分母评测）均属纯算法/正则/SQL 逻辑，移植到 Python 成本极低，同时天然衔接下游 Python RAG / DuckDB / Parquet 生态。

### ADR-002：运行环境锁定 **Local-First 常驻单机（V2 演进混合架构）**
* **决策**：V1 部署在单台常驻主机（如本地 Mac / Linux 主机 + Tailscale 远程可达），L3 直接复用本地持久化 Chrome CDP Profile（`--user-data-dir`）；V2 规模化后再演进为“低价云 VPS 跑快环 L0/L1/L2 + 本地节点经 Tailscale 承接 L3 强风控/登录态站点”。
* **依据**：零云浏览器月费与住宅代理流量黑洞；人工介入过一次 CAPTCHA/SSO 即可长期继承真实 Cookie 与家庭 IP；Chrome `SingletonLock` 单 Profile 串行约束与 Argus 的 Per-Topic 串行 Actor 模式天然契合。

### ADR-003：编排与状态机锁定 **自研轻量 SQLite WAL Actor 队列 + 显式 7 态状态机**
* **决策**：V1 不引入 Temporal（运维集群重、严格确定性 Replay 与 Agent 迭代摩擦大）也不重度绑定外部 Agent 框架；使用 SQLite WAL 单文件持久化实现 Per-Topic 串行邮箱、工单状态机、定时调度与预算账本。预留抽象 `TicketExecutor` 接口，V2 如需多机水平扩展可平滑迁移至 **Restate（单二进制 Virtual Object）** 或 **DBOS**。

### ADR-004：工作区与数据流物理隔离（Git-Backed Workspace + Append-Only Event Stream）
* **决策**：严格切分三层边界：
  1. `engine/`：核心引擎源码，**对 Agent 严格只读**，禁止自我修改。
  2. `workspace/`：Git 版本化声明式工作区（Topics、Projects、Subscriptions、Capabilities、OpenClaw 记忆、L0 脚本与回归 Fixtures），`Topic Engineer` 每次变更必须经沙盒 `VERIFY` 通过后以一次原子 `git commit` 落盘，失败自动 `git checkout/clean` 回滚。
  3. `data/`（`.gitignore` 排除）：`argus.db`（SQLite WAL 调度/去重/回执账本）与 `data/streams/<topic_id>/YYYY-MM.jsonl`（Append-Only 不可变 Snapshot + Grounded Claim 事件流），作为与外部 RAG / 知识库的唯一解耦契约。

### ADR-005：反间接提示注入（IPI）与双层沙盒护栏
* **决策**：遵循 OWASP / Meta *Agents Rule of Two* 原则——`Topic Engineer` 同时接触不可信网页输入与代码写入权，因此**物理剥夺其接触宿主机敏感凭据与内网的能力**：
  1. **输入脱敏（Spotlighting）**：抓包/HTML 喂给代码生成上下文前，剥离不可见标签并优先提供 JSON Schema 样本与字段路径，不灌入大段任意自然语言正文；Prompt 注入强制声明不可信数据边界。
  2. **静态 AST 审查**：`VERIFY` 执行 L0 脚本前强制扫描 Python AST，拒绝 `os`、`subprocess`、`shutil`、`socket`、`ctypes`、`pickle` 等危险导入与 `eval`/`exec`。
  3. **隔离执行 + 逐跳 SSRF 拦截**：Dry-Run 与快环运行在受限沙盒（优先 Rootless Docker `--cap-drop=ALL` + 禁用私网/回环/云元数据 `169.254.0.0/16` & `100.100.100.200` + 30s/512MB 硬上限，开发态可降级为受限子进程 + AST + Guarded HTTP Client）；凭据按 Topic 最小白名单注入。

---

## 2. 系统总体架构（快慢双环 + 网状 Pub/Sub）

```mermaid
flowchart TB
    subgraph Triggers["统一事件总线（Event Bus）"]
        CRON["Cron 定时调度<br/>(scheduled)"]
        HOOK["Webhook / RSS 异动 /<br/>Email Newsletter Inbound (signal)"]
    end

    subgraph FastLoop["快环：确定性执行器（默认零 LLM 调用）"]
        SCHED["Per-Topic 调度器<br/>+ 自适应频率 + 304 跳过"]
        ROUTE["四层采集路由 L0a→L0b→L1→L2→L3<br/>+ Fake-200 拦截分类器"]
        DIFF["规范化去噪哈希 + 截断 Line Diff<br/>+ 首次导入/48h 旧文隔离"]
        HEALTH["信源 90 天自身节奏监控<br/>+ 5 类故障分诊"]
    end

    subgraph SlowLoop["慢环：Meta-Agent 维护者（按工单唤醒）"]
        PA["Project Architect<br/>（消费侧：意图拆解/Topic 复用/订阅配置）"]
        TE["Topic Engineer（Per-Topic Actor）<br/>DIAGNOSE→PROBE→PATCH→VERIFY→COMMIT"]
        MC["Memory Curator<br/>（后台异步日志反思与记忆晋升）"]
        LEDGER["付费请求幂等回执账本<br/>(Receipts + 滚动预算熔断)"]
    end

    subgraph Storage["双域持久化与解耦边界"]
        WS["workspace/（Git 版本化）<br/>topics / projects / memory / recipes"]
        STREAM["data/streams/*.jsonl<br/>不可变 Snapshot + 原文校验 Claim"]
        RAG["外部 RAG / 知识库<br/>（独立演进，按 offset 消费）"]
    end

    CRON --> SCHED
    HOOK --> SCHED
    SCHED --> ROUTE --> DIFF --> STREAM --> RAG
    DIFF -- "实质性 Diff 沿订阅边触发" --> PA
    ROUTE -- "连续失败 / 200 空解析 / 噪声修订" --> HEALTH
    HEALTH -- "派发 TOPIC_HEAL 工单" --> TE
    PA -- "派发 TOPIC_CREATE / TOPIC_EXTEND" --> TE
    TE <--> LEDGER
    TE -- "沙盒 VERIFY + Git Commit" --> WS
    WS --> SCHED
    MC <--> WS
```

---

## 3. 四层采集路由（L0a–L3）与确定性升级矩阵

吸收 AIHOT `web-page.ts` 与 `json-list.ts` 的生产经验，将 L0 细分为 **L0a / L0b**，并引入 **Fake-200 拦截分类器** 作为确定性路由判别依据：

| 层级 | 执行栈 | 适用场景 | 成本等级 |
| :--- | :--- | :--- | :--- |
| **L0a** | `httpx` + `feedparser` + Native Markdown 协商（`Accept: text/markdown` / `<link rel="alternate">`）+ Next.js RSC Flight 抽取 + `window.*` 内嵌 JSON | 公开 REST/RSS、现代文档站、静态 SSR、Next.js App Router 页面 | 极低（\$0） |
| **L0b** | `curl_cffi`（Chrome/Safari TLS JA3/JA4 指纹拟真）+ `Scrapling`（自适应抗小改版 DOM 解析）+ 可选白名单 Cookie 注入 | TLS 指纹风控站、逆向成功的无动态签名 XHR JSON 接口、频繁微调 class 的 HTML 列表 | 极低（\$0） |
| **L1** | Capability Registry 路由：默认 **Serper.dev**（\$0.3–1/1k），冷启动语义找源升级 **Exa**（\$7/1k）或 **Tavily** | 广度发现、未知入口探测、跨站交叉验证（只找线索，不深挖正文） | 低 |
| **L2** | 默认自建 **Crawl4AI**（Apache 2.0）；高难反爬/复杂 PDF 兜底 **Firecrawl**（受控配额） | 纯前端 SPA 渲染、PDF 解析、轻度展开/翻页交互 | 中 |
| **L3** | 本地常驻 Chrome CDP + **`Patchright`**（默认，原生支持 CDP 抓包 `Network.responseReceived`）；极限企业级 WAF 兜底 **`Camoufox`** | 登录墙、SSO/Cookie 维持、强交互、强风控站点与冷启动 XHR 探路 | 高 |

### 3.1 Fake-200 拦截分类器与自动升级规则（移植自 AIHOT `web-page.ts`）
每次 HTTP 响应（含 200 与 4xx/5xx）均经过 `classify_web_response()` 判别，严格遵守**防误杀不变量**（具备正常 `<article>` 或 `>= 3` 个 `<p>` 且正文 `>= 260` 字符的文章绝不因正文提及 Cloudflare/502/CAPTCHA 而误判为拦截页）：

| 判别结果 (`PageBlockKind`) | 典型特征 | 自动路由动作 |
| :--- | :--- | :--- |
| `ok` | 正文有效且非空壳 | 停留在当前层级，写回 `RECIPES.md` 成功记录 |
| `spa_shell` | 正文 `< 80` 字符且存在 `#root`/`#__next` 空挂载或 "Enable JavaScript" | 直接升级至 **L2（Crawl4AI）** |
| `waf` | HTTP 403/429 或短页 "Access Denied / Request Blocked" | L0a 升 **L0b（`curl_cffi`）**；若 L0b 仍失败则升 L2/L3 |
| `captcha` | `cf_chl_opt` / Turnstile / reCAPTCHA / GeeTest 独立挑战页 | **跳过 L2（避免浪费 Firecrawl 额度）**，直转 **L3 或触发 `SUSPEND` 人工介入** |
| `login_redirect` | HTTP 401 或重定向至 `/login` / `/signin` / SSO 路径 | **跳过 L2**，直转 **L3**（复用本地已登录 Profile 或挂起等待 Cookie 授权） |
| `geo_block` | HTTP 451 或 `REGION_NOT_AVAILABLE` 提示 | 切换该域名配方中的区域出口代理 |
| `soft_404` / `error` | 软 404/502 错误页 | 不盲目升层级，按退避策略重试，达阈值触发 `TOPIC_HEAL` |

### 3.2 网络安全与兼容细节（移植自 AIHOT `http-fetch.ts` & `url.ts`）
* **全链路单超时预算**：DNS + 所有 Redirect 跳转 + Body 流读取共享同一个截止时间。
* **逐跳 SSRF 校验 + 同源凭据锁**：关闭自动重定向，每跳校验解析 IP（封禁内网、链路本地、NAT64、AWS `169.254.169.254`、阿里云 `100.100.100.200`）；带自定义 Header 或 Body 的请求强制同源重定向（`same-origin`），严防凭据外泄。
* **政府站老旧 TLS 降级**：遇 `ERR_SSL_BAD_ECPOINT` 自动切 P-256（`prime256v1`）重试。
* **HTTP 304 条件抓取 & Per-Origin 并发限制**：持久化 `ETag` / `Last-Modified`，单域名默认最大并发 8。

---

## 4. 数据契约与防漂移机制（解耦外部 RAG）

### 4.1 不可变快照（`SnapshotEvent`）与规范化去噪 Diff
每次快环运行向 `data/streams/<topic_id>/YYYY-MM.jsonl` 追加记录，永不覆盖历史：
* **去噪哈希（移植自 AIHOT `web-page.ts`）**：在计算 `canonical_hash` 前，先剥离导航/Footer/Cookie 横幅，并对实时时间戳、相对时间（`"5 minutes ago"`）、在线/浏览计数器、倒计时、UUID/CSRF/Nonce、版权年份进行正则掩码（`<TS>`、`<REL_TIME>`、`<COUNTER>`、`<TOKEN>`）。
* **首次导入与存量防刷屏（移植自 AIHOT `materials.ts`）**：新 Topic 首次运行标记 `backfill_reason="first-import"`，仅入库归档、**绝不触发下游 Project 实时唤醒**；`published_at` 早于发现时间 48h 亦标记为历史归档。
* **精准 Diff**：仅当 `canonical_hash` 发生变化时计算截断式 LCS Line Diff（上限 3,000 字符），供订阅边 Trigger 判定是否唤醒消费侧 Project。

### 4.2 原文强校验轻量断言（`AtomicClaim`）
可选在采集后抽取结构化断言（`subject`、`predicate`、`object`、`value`、`effective_at`、`evidence_quote`、`conditions[]`），移植 AIHOT `analyze.ts` 的**代码层子串强校验**：
* 每条 `evidence_quote` 与 `conditions[].quote` 必须能在归一化原文正文里**精确连续子串命中**（`quote in normalized_source_text`），禁止改写、翻译或 `...` 拼接；未命中的引文在代码层直接丢弃，从源头杜绝幻觉污染下游 RAG。
* 超长正文截断统一采用**首尾保留截断（Head + Tail）**，防止文末价格/适用地区/截止门槛被裁掉。

### 4.3 透传给下游的时效衰减与信源权重纯函数（移植自 AIHOT `hot.ts` & `representative.ts`）
抽成无副作用纯函数模块 `engine/argus/ranking.py` 供 Project 视图与外部 RAG 复用：
* **独立参与方去重**：同一主体多渠道按 `owner_entity_id` 合并，社区多作者源按作者拆分，每窗口仅计最新一次发声。
* **半衰期衰减**：$\text{score} = \sum_{p} w_p \cdot 0.5^{(\Delta t_p / H)}$（默认半衰期 $H=24\text{h}$，可按 Topic 配置）。
* **时钟完备性护栏**：计算趋势增幅时自动排除“落后采集（超过 $\max(3 \times \text{interval}, 90\text{m})$）”或“窗口开始后才新接入”的信源，消除虚假飙升。

---

## 5. 慢环治理：Topic Engineer 状态机、付费账本与健康触发器

### 5.1 付费请求幂等回执与滚动预算锁（移植自 AIHOT `receipts.ts`）
所有付费调用（LLM、Serper/Exa/Tavily、Firecrawl）统一走 `engine/argus/storage/receipts.py`：
1. **确定性逻辑键**：`logical_key = f"{service}:{purpose}:{model}:{prompt_hash}:{sha256(canonical_input)}:{attempt_tag}"`。
2. **先记账后发请求 + 滚动窗口限额**：SQLite 事务内校验 per-minute / per-hour / per-day 上限及单工单 `max_cost_usd` 上限。
3. **`failed` vs `unknown` 严格区分**：厂商明确拒收（4xx/5xx 未计费）记 `failed` 可重试；网络超时/进程中断（可能已扣费）记 `unknown`，自动禁止盲目重发，30 分钟后最多自动放行一次，再次 `unknown` 需人工确认。
4. **欠费/限流级联熔断**：识别 402 及各厂商欠费码后写入 `(service, model)` 900s 冷却键，防止队列雪崩。

### 5.2 信源健康分诊与自动派发 `TOPIC_HEAL`（移植自 AIHOT `health.ts` & `collect.ts`）
* **故障归因三分**：区分 `budget`（等待 15m，不增加 `fail_count`）、`provider`（原间隔重试）、`source`（退避至最高 6h，连续 5 次触发 `failing`）。
* **90 天自身节奏静默模型**：对过去 90 天产出日去重到天（首次导入折叠为 1 天），求中位间隔 `median_gap_days`（至少 4 个产出日），仅当 `quiet_days > 4 × median_gap_days` 才报异常静默。
* **5 类确定性自愈触发条件**：
  1. `failing`：连续非预算失败 ≥ 5 次；
  2. `unstable`：HTTP 200 但解析出 0 条（剔除瞬态网络错，7 天内 ≥ 5 次且占比 ≥ 10%）；
  3. `revisions`：同一条目 7 天内反复触发 Diff ≥ 5 次（噪声泄漏进正文）；
  4. `schema_drift`：必填字段非空率跌破契约阈值，或值域校验失败；
  5. `overdue`：超出自身 4 倍中位更新节奏。
* **精准诊断上下文**：L0 解析器失败时（借鉴 AIHOT `json-list.ts` 的 `stoppedAt`），在 `failure_summary` 中附带精确断层路径、该层真实 Keys 与上游错误原话，助力 `Topic Engineer` 单步定位修复。

### 5.3 `Topic Engineer` 7 态状态机与“脱离重放测试”
状态流转：`DIAGNOSE → PROBE → PATCH → VERIFY → COMMIT / SUSPEND / FAIL`（Per-Topic SQLite Actor 串行互斥，`VERIFY→PATCH ≤ 2` 次，`VERIFY→PROBE ≤ 1` 次）。
* **L3 → L0 降维必过“脱离重放测试（Detached Replay Check）”**：
  * `PROBE` 阶段抓到 XHR JSON 并生成 L0 脚本后，必须在 `VERIFY` 中剥离浏览器上下文、清空非白名单瞬态 Cookie 独立重放（对敏感站点做二次延迟重放验证）；
  * 若接口依赖短生命周期前端动态签名/Turnstile Token 导致脱离重放失败，则直接标记 `downgrade_feasible: false` 与冷静期（如 30 天内不再派发降维巡检工单），保留 L2/L3 稳定上线，避免快慢环抖动死循环。
* **代码层双契约锁（`VERIFY` 全程禁止 LLM 自评）**：
  1. **Schema 锁**：必填字段非空率 ≥ 配置下限、最小样本数达标、老订阅者 `regression_guards` 全绿；
  2. **值域与去重锁**：Pydantic 类型/范围/日期合法性断言，防止网页改版把邮编抓成薪资。

---

## 6. 离线评测规范（ArgusBench，移植自 AIHOT `SelectBench`）

为防止 Prompt 或代码迭代引发隐性退化，在 `engine/argus/eval/` 与 `tests/bench/` 建立离线评测基线：
* **金标集**：JSONL 格式，强制划分 `development`（调优用）与 `holdout`（验收用），支持 `sampling_stratum` 分层与 `either` 模糊样本缓冲。
* **双分母反作弊指标**：同时输出 `accuracy`（有效输出准确率）、`coverage`（合法结构化输出占比）与 **`complete_accuracy`**（全量分母，把超时/格式错误/幻觉引文全计入失败），杜绝模型隐藏难例刷高分。
* **回执零成本复跑**：评测直接调用生产代码路径并复用 `receipts` 账本。

---

## 7. V1 MVP 垂直切穿里程碑（3–4 周）

* **Phase 1（第 1 周）：快环底座 + 安全网络层 + 契约沙盒**
  * 落地 `argus/routing`（Guarded HTTP + SSRF + Fake-200 分类器 + L0a/L0b `curl_cffi`/`Scrapling`）、`argus/fast_loop`（Canonical Hashing + Line Diff + Backfill 隔离 + Append-Only JSONL）、`argus/sandbox`（AST 审查 + Dry-Run + Pydantic 契约锁 + Git Commit/Rollback）与 `argus/storage`（SQLite WAL + Receipts 账本）。
  * 以 **德国联邦劳工局 `de_ba_jobs`（`rest.arbeitsagentur.de`）** 跑通 L0a 快环基准对照。
* **Phase 2（第 2 周）：核心差异化闭环 —— `Topic Engineer` 探路降维与自愈**
  * 接入 `Patchright` 本地 Chrome CDP 抓包录制 + 7 态状态机 + Detached Replay 测试。
  * 对 **DAAD 国际项目库 `de_daad_masters`** 派发真实 `TOPIC_CREATE` 工单，端到端跑通 `DIAGNOSE → PROBE → PATCH → VERIFY → COMMIT` 并自动写回 `workspace/memory/RECIPES.md`；人为破坏一次字段验证 `TOPIC_HEAL` 自愈与预算熔断。
* **Phase 3（第 3–4 周）：网状 Pub/Sub 复用 + 统一事件总线 + 记忆晋升**
  * 接入 L1（Serper.dev）、L2（Crawl4AI）、Cron + Webhook/Email Inbound 统一事件总线、90 天健康节奏监控。
  * 上线共享底座的双 Project（`de_migration_master` 读研 vs `de_migration_ausbildung` 双元制）订阅边过滤联动 + `Memory Curator` 后台日志压缩晋升 + `ArgusBench` 首批金标集。
