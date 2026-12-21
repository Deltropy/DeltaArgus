# Argus 路线图

2026-12-21 · 持续演进路线图，复选框表示尚待验收。保留 [V1 原里程碑](docs/ARCHITECTURE.md) 和 [生态契约备忘](docs/ECOSYSTEM_CONTRACTS.md)。当前可用契约字段以 [contracts.py](engine/argus/contracts.py) 为准。

Argus 交付能复核的观测。World 负责跨来源实体归一、时间解释、冲突裁决和知识重建。Project 与 Topic 保留采集上下文，不能充当世界实体 ID。World 可以先读旧 JSONL，无须等待以下所有改动。

## 当前基线（已完成 V1 缺口收口 + A1–A3）

- 已完成 `RECIPES.md` 读写与 30 天降维冷却、快环 `AtomicClaim` 原文校验、L0b `curl_cffi` TLS 拟真、L3 `Patchright` XHR 探路、`downgrade-scan`、`daemon` Cron + Webhook、`CapabilityRegistry` 健康度自学习选路、SQLite HTTP 304 持久化缓存与独立子进程沙盒。
- 已完成 A1（作用域版本化 `identity_fields`、SQLite 同事务 Outbox、A→B→A 版本链、共键 2-Hop、分区恢复/半行/坏行隔离/缺号补发/冲突告警、V1/V2 Schema）、A2（受控原件留存 `ArtifactStore`、JSON Pointer/原文区间溯源、四态缺失语义与时间精度）、A3（来源注册表 `sources.yaml`、转载链去重、`delta_world` 缺口治理与 ArgusBench V2 交付指标）。

## 深度代码审计发现的真实缺陷与理论必补闭环（A4–A6）

对照“真正自适应调研引擎”的理论要求与源码逐行审计，识别出 6 项必须补齐的真实缺陷与核心闭环：

1. **订阅过滤 `exclude_keywords` 逻辑反转缺陷（P0 Bug）**：`ProjectArchitect` 在 14 条真实订阅边中生成了 `exclude_keywords`，但 `event_bus.py` 的 `matches_filter()` 未特判该键，反而把它当成必须存在的普通字段做正向匹配，导致干净条目被误丢弃、含排除词条目反而放行。
2. **健康遥测表 `topic_run_logs` 零写入、`unstable`/`revisions` 触发器处于休眠态（P0 缺陷）**：`db.py` 已建 `topic_run_logs` 表，但快环从未写入；`scheduler.py` 硬编码传 `runs_7d=0, zero_item_ok_runs_7d=0, noisy_revision_items_7d=0`，导致 5 类自愈中 2 类永不触发；且故障未按 `budget` / `provider` / `source` 三分归因，预算/厂商瞬态故障会误伤 `fail_count`。
3. **缺少单域名并发控制与指数退避调度（P0 工程护栏）**：`GuardedHttpClient` 尚未接入 Per-Origin 信号量限制；`daemon` 未检查失败退避窗口，异常源站会在每个 Cron 周期被持续击打。
4. **缺少动态信源评分与生命周期自动退市/替补（P0 理论必补）**：目前仅有静态等级（`T1`/`T1_5`/`T2`/`unknown`）与工具级路由分（`capabilities.yaml`），缺少针对“信息源本身”的动态多维评分（权威 × 可用率 × 原件可验证率 × 信噪比 × 新鲜度），也缺少永久失效信源的 `active → degraded → quarantined → retired` 自动退市与自动切换机制。
5. **缺少主动信源侦察（Source Scout）与候选晋升流水线（P1 理论必补）**：目前只能被动等 `onboard-project` 或外部缺口信号加源，缺少定期为活跃/退化 Topic 发现新官方入口/API/RSS、做 L0 连通探测与权威初评、写入 `source_candidates` 并晋升至 `sources.yaml` 的主动扩源环。
6. **策略记忆 `STRATEGIES.md` 只写不读（P1 闭环缺失）**：`Memory Curator` 晋升的运维教训尚未回灌给 `TopicEngineer` / `LLMPatchGenerator`，导致同类解析陷阱仍会重复踩坑。

---

## A1 · P0 · 先稳定记录身份和交付

- [x] 为 Topic 声明版本化 identity_fields，输出 schema_version、producer_id、run_id、item_key、revision、previous_event_id、采集器版本及字段契约版本。键限定在生产者、Topic、来源内。无稳定键时标为临时身份，禁止自动覆盖。键规则变更需提供迁移映射。
- [x] 二跳读取与写入共用记录键。保留 event_id 作为单次逻辑投递标识，重试复用。canonical_hash 只判内容等价。A→B→A 写三次版本。未变化时以轻量运行回执记录最后成功观测及覆盖范围。
- [x] SQLite 同事务提交索引与待投递事件，再由可重试任务追加 JSONL。允许重复投递。提供按分区游标恢复、尾部半行重读、坏行隔离与缺号补发。
- [x] 发布脱敏 V1/V2 样例和 JSON Schema。V1 无版本字段时走旧适配器，不猜前驱。双读稳定后再切换写入，旧文件不回写。

**验收**　同 URL 的两条规则均能进入二跳。重复投递、写后崩溃及乱序恢复后，按版本链得到相同当前状态。相同事件 ID 不同内容必须报警。旧流仍可离线导入。

## A2 · P0 · 让证据和缺失状态可复核

- [x] 区分原始响应、派生记录与摘要。按许可保留原始资料或受控引用，提供 artifact_ref、原件摘要算法与值、类型、访问范围、保留策略。凭据及敏感请求头不进入事件。不能留存时声明不可复核原因。
- [x] 结构化字段绑定 JSON Pointer，文本绑定版本和原文区间，记录转换步骤。claims 可选，标注 grounded_in 为原件或载荷。摘要与推断不冒充原文。
- [x] 区分 false、未提供、解析失败、明确清空。区分部分列表、完整快照、来源明确撤回、访问失败和未变化。404、缺字段、列表缺项均不直接发世界事实删除。
- [x] fetched_at 表示采集时刻。发布时间、生效时间保留原值、精度、时区和依据。未知留空。World 自行记录提交时间。保留 backfill_reason，回灌不触发实时变更通知。

**验收**　从样例事件可离线定位原件中的金额或返回明确的不可验证原因。正文失效、抓取失败、遗漏字段和明确否定产生四种可辨结果。无权限的消费者不能读取原件。

## A3 · P1 · 来源治理与定向补采

- [x] 来源注册表维护发布者、原始出处、转载关系、等级依据及版本。未知等级显式表示，停止统一赋 T1。区分计划频率、实际成功采样和变化事件频率。
- [x] 增加 requester.kind=delta_world，沿用 TOPIC_EXTEND / TOPIC_CREATE。payload 包含 gap_id、问题、目标标识、证据要求和既有来源。预算放在 envelope.budget。回执关联 ticket_id、gap_id 和新增 event_id，可返回无新增证据。
- [x] 同一缺口按范围与问题去重，设冷却、尝试上限和累计预算。采集器故障交 TOPIC_HEAL。由 Cassandra 独立发起决策价值工单。

**验收**　同一转载链不计多份独立来源。重复缺口只启动一次任务，超预算或无进展时停止。补采结果经标准流回到 World，保留失败回执。

---

## A4 · P0 · 修复核心缺陷、激活全量健康遥测与自适应退避

- [x] 修复 `event_bus.py` `matches_filter()` 对 `exclude_keywords` 反向过滤的缺陷，并支持 `min_*` / `max_*` 数值阈值匹配。
- [x] 快环每次执行写入 `topic_run_logs`，并实施 `budget` / `provider` / `source` 三分故障归因（`budget` 冷却 15m 且不增 `fail_count`，`source` 指数退避最高 6h 写入 `next_allowed_fetch_at`）。
- [x] `scheduler.py` 从 `topic_run_logs` 与 `stream_outbox` 真实计算 7 天 `runs_7d`、`zero_item_ok_runs_7d` 与 `noisy_revision_items_7d`，彻底激活 `unstable` 和 `revisions` 两类自愈触发器。
- [x] 为 `GuardedHttpClient` 接入单 Origin 并发信号量（默认 8），并让 `daemon` 尊重 `next_allowed_fetch_at` 退避窗口。

**验收**　带 `exclude_keywords` 的订阅边正确放行干净条目、拦截命中排除词的条目；预算/厂商错误不累加 `fail_count`；连续 200 空解析与高频噪声修订均自动派发 `TOPIC_HEAL`；退避期内 Cron 跳过异常源。

## A5 · P0 · 动态信源评分与生命周期自动退市 / 替补

- [x] 建立 SQLite `source_metrics` 与 `SourceScorer`，综合权威等级（转载折减）、30 天可用率、原件可验证率与字段填充率、反噪声信噪比、新鲜度输出 `0.0–1.0` 动态 `source_score`，并透传至 `SourceWeightMeta.source_score` 与 `sources.yaml` 健康摘要。
- [x] 实现信源生命周期状态机 `active → degraded → quarantined → retired`（连续恢复成功可回升至 `active`），支持 `argus source-scores [--retire-check]` 审计与自动状态跃迁。
- [x] 主信源进入 `retired` 时自动暂停对应失效 Topic（防止预算黑洞），记录退市审计日志，并自动触发一次同领域替代源侦察。

**验收**　一手权威高可用源评分稳定高于低可用或转载源；连续失效/修复无果的信源自动经 `degraded → quarantined → retired` 并暂停失效 Topic，同时触发替代源发现；恢复可用后可自动回升为 `active`。

## A6 · P1 · 主动信源侦察（Source Scout）与策略记忆回灌

- [x] 新增 `SourceScout`（`argus scout-sources` + `daemon` 低频巡检），基于活跃/退化 Topic 的 `search_queries`、权威域名偏好与 Open-API 探针主动发现新信源，过滤低质与已退市域名，经零成本 L0 探测与评分写入 SQLite `source_candidates`，支持高置信自动晋升写入 `sources.yaml` 并派发 `TOPIC_EXTEND` / `TOPIC_CREATE`。
- [x] 打通 `STRATEGIES.md` 读写闭环：`Memory Curator` 提供按 Topic/全局加载已晋升启发式规则并注入 `LLMPatchGenerator` 上下文；`daemon` 支持周期性日志压缩晋升。

**验收**　Scout 能发现并校验新官方入口/API，自动过滤已退市域名和重复域名，晋升后写入 `sources.yaml` 并生成幂等工单；`STRATEGIES.md` 中的历史教训真实进入 `TopicEngineer` 补丁生成提示词。

## A7 · P1 · 全链路闭环：自治换源、守护进程自演化与跨子系统生命周期协同

对 A4–A6 跨模块联调做二次审查后，发现 4 处尚未彻底打通的链路断点，须在 A7 收口：

- [x] **Scout → TopicEngineer → LiveProbeBackend 自治换源热切闭环**：`TopicEngineer` 执行携带 `candidate_url` / `candidate_domain` / `replaced_source` 的 `TOPIC_EXTEND` 工单时，向 `LiveProbeBackend` 透传候选 URL 覆盖已失效的旧 `seed_url`，在 `VERIFY` 通过后于 `COMMIT` 阶段同步将 `topic.yaml` 的 `scope.seed_url` / `scope.source_domain` / `scope.candidate_urls` 热切换至新源并将被暂停 Topic 重新置为 `active`（不改动 `required_schema` 契约锁），同时在 `RECIPES.md` 记录新域名配方。
- [x] **守护进程与批调度全闭环**：`run_daemon_tick()` 补齐与 `scheduler.py` 对齐的 `record_heal_outcome` → 退市暂停 → 替补源侦察链路；`ArgusDaemon` 增加低频周期性 `SourceScout` 巡检；`scheduler.py` (`run_all_active_topics`) 支持 `respect_backoff=True`（跳过退避窗口内异常源，CLI 提供 `--force` 覆写），并在 `cli.py` 为 `run-all` / `daemon` 注入 `SourceScout`；`SignalWebhookServer` 新增只读观测端点 `GET /v1/sources/scores`、`GET /v1/candidates` 并将 `/health` 服务名统一为 `argus`。
- [x] **跨子系统生命周期感知（ProjectArchitect + Ranking）**：`ProjectArchitect` 在 Stage 2 Recon 中读取 `sources.yaml`，自动排除 `retired` 域名并在证据摘要中标注已知信源分与降级警告，避免新项目再次选中已退市信源；`ranking.py` 为 `EvidenceCandidate` 引入 `lifecycle_status`（`retired`/`quarantined` 不得压过 `active` 信源）与动态 `source_score` 排序融合。
- [x] **端到端自治验收测试**：覆盖「源站彻底失效 → 退市暂停 → Scout 发现替补源 → TopicEngineer 探测替补 URL + 沙盒验证 + 热切 `topic.yaml` 复活 Topic」、Daemon 周期巡检与 `/v1/sources/scores` HTTP 观测、以及 Architect 排雷与 Ranking 生命周期保护。

**验收**　失效源退市后无需人工改 `topic.yaml`，经替补侦察与工单执行即可端到端自动切至新源恢复 `active`；新项目规划绝不再推荐已 `retired` 域名；Webhook 可直接查询实时信源评分卡与候选池。

---

## 下一阶段路线图（Phase II：时间知识库、版本对照与自适应评测 · A8–A9）

在 A1–A7 打通「自适应采集 + 弃旧纳新 + 证据溯源」基线后，下一阶段聚焦**长期知识沉淀的时间可追溯性、任意历史截面回放、字段级版本对照**以及**四维健康评测**：

## A8 · P0 · 时间旅行、结构化版本对照与多格式时间锚点抽取

- [x] **多格式与可配置时间锚点抽取**：升级 `parse_temporal_anchor()` 支持整数年份（如 `funding_commencement_year: 2026`）、斜杠日期（`YYYY/MM/DD`）、中文年月日（`2026年7月1日` / `2026年7月`）及常见英文日期，保留 `raw_value` 与精确 `precision`；在 `SnapshotEvent` 增加可选 `expires_time`（向后兼容 V1/V2）；`runner.py` 支持 `topic.yaml` 的 `scope.temporal_fields` 显式配置 + 通用别名自动抽取（`published` / `effective` / `expires`）。
- [x] **时间旅行与结构化字段级版本对照引擎（`storage/history.py`）**：基于不可变 `YYYY-MM.jsonl` 与 `item_key`（自动归并 `migrated_from_item_key`）构建版本链查询 `load_topic_version_history()`、任意时刻历史截面还原 `snapshot_as_of(as_of, time_axis=...)`，以及结构化字段级差异对照 `diff_item_versions(v_old, v_new)`（区分新增/删除/值变化/状态变化与原件溯源）。
- [x] **CLI、Webhook 历史对照入口与订阅时效过滤**：新增 `argus history <topic_id> [--item-key ...] [--as-of ...] [--from-rev N --to-rev M]` 与 `GET /v1/topics/<topic_id>/history` HTTP 查询端点；在 `event_bus.py` `matches_filter()` 支持 `max_age_days` 时效守卫，避免陈旧内容误唤醒下游订阅。

**验收**　含整数年份/中英文日期/自定义时间字段的记录均准确落盘 `TemporalAnchor`；A→B→A 三版记录可通过 `argus history` 与 HTTP API 还原任意历史时刻截面并输出字段级结构化差异；超期条目被 `max_age_days` 精确拦截。

## A9 · P1 · ArgusBench 时间线与自适应健康四维评测

- [x] **时间线与版本链完整性审计**：在 `eval/bench.py` 新增 `audit_topic_history()` 与 `TemporalHistoryAudit`，核验版本链连续性（无断链/无倒序 revision）、时间锚点覆盖率、多版本演进条目数与冲突事件数。
- [x] **四维统一评测输出**：升级 `argus bench` 聚合输出「交付契约达标率 × 区域分层指标 × 时间线/版本链完整性 × 动态信源健康总览（`active/degraded/quarantined/retired` 分布与均分）」，为长期运维提供单一可信仪表盘。

**验收**　`argus bench` 零成本离线输出完整四维指标，能检出版本链断链、同 `event_id` 冲突及信源退化分布。

---

## Phase III 路线图：非线性 AND/OR 目标路径图、反向推理与社交逆向画像（A10–A11）

面向多阶段、多路径、含隐性门槛的复杂长期目标，升级策略规划层与信源拓扑：让 Argus 能**自主发现并拆解大目标为非线性 AND/OR 阶段路径图**，具备**从下游终态倒推前置约束的双向推理能力**，并引入**认识论严格隔离的社交媒体“已达成者逆向画像”信源**来校准路径真实门槛并反向发现新分支。

## A10 · P0 · 自主目标拆解、非线性 AND/OR 路径图与双向推理引擎

- [x] **正式 AND/OR 目标路径图契约与确定性推理引擎（`planning/goal_graph.py`）**：定义 `GoalNode`、`TransitionRule`（显式支持 **OR 汇聚**：如 `B1 / B2 / B3 → C1` 多路可达，以及 **AND 合取**：如 `C1 ∧ C2 → D` 多条件同时满足）、`BackwardConstraint` 与 `GoalGraph`（持久化为 `workspace/projects/<project_id>/goal_graph.yaml`）。
- [x] **正推多路径枚举 + 逆向约束传播 + 瓶颈识别**：实现确定性 DAG 环检测、`enumerate_viable_routes()`（展开全部可行策略组合，跳过已失效节点/边）、`backchain_constraints()`（从任意下游节点 D 倒推前置硬条件，识别所有路线必经的 **Choke Point 瓶颈关口** 与可替代分支），以及 `evaluate_topic_change_impact()`（将 Topic 的政策/规则变更精确映射为受影响路线与幸存备选路线）。
- [x] **ProjectArchitect 升级为自主目标拆解与图谱生成**：将 `DivergencePlan` 扩展为支持阶段节点、多方法分支（`B1/B2/B3 → C1`）与逆向约束的 5 轴发散规划，在 `onboard()` 中自动落盘 `goal_graph.yaml` 并将生成的 `Topic` 绑定至具体节点/边。

**验收**　对含 OR 汇聚（`B1/B2/B3 → C1`）与 AND 合取（`C1 ∧ C2 → D`）的非线性目标图，确定性枚举全部可行组合路线、准确标出 Choke Point 与反向倒推约束；模拟阻断单条边（如 `B1` 失效）时自动报告受影响路线与可用替代路线（`B2/B3`）。

## A11 · P0 · 社交媒体“已达成者逆向画像”信源与认识论隔离闭环

- [x] **双层域名治理与 `precedent_persona` 信源角色**：将原一刀切黑名单拆分为「永久垃圾/中介黑名单」与「受控社交/社区经验信源池（`x.com` / `reddit.com` / `zhihu.com` / `xiaohongshu.com` / `linkedin.com` / `github.com` / `1point3acres.com` 等）」；在 `T1` 官方规则/台账轴继续严禁社交源，在新增 **Axis 5（下游已达成者逆向画像轴）** 主动定向采集；`TopicRole` 新增 `"precedent_persona"`，`SourceWeightMeta` 新增 `evidence_class` 显式区分 `official_rule` / `primary_registry` / `empirical_precedent`。
- [x] **逆向画像挖掘器与反污染护栏（`slow_loop/persona_miner.py`）**：定义 `AchieverPersonaSignal` 与 `PersonaPrecedentMiner`，复用 `SocialDataXClient` 与受控社区搜索从已达成阶段 C/D 的真实个体倒推背景特征、实测门槛、隐性踩坑与实际走过的路径（`observed_path`）；强制实施 **独立作者去重**（`community_author`）、**时间半衰期衰减**（防止旧年成功样本冒充现状），并自动生成 `T1` 官方交叉核验查询；支持将新发现的隐藏路径（如 `B4`）作为 `unverified_precedent` 候选边反哺写入 `goal_graph.yaml`。
- [x] **CLI 与 Webhook 推理/画像入口**：新增 `argus goal-graph <project_id> [--backchain <node_id>] [--simulate-block <id>]`、`argus mine-personas <project_id> [--stage <node_id>] [--apply-graph]` 及 `GET /v1/projects/<project_id>/goal-graph` HTTP 接口。

**验收**　官方 Recon 通道严格屏蔽社交域，Axis 5 逆向画像通道定向采集社交达成者并完成独立作者去重与时间衰减；社交样本永远标注 `empirical_precedent` 不覆盖 `T1` 官源；从达成者案例中发现的新替代路径可作为未核验候选边合入 `GoalGraph` 并生成 `T1` 核验线索。

---

## Phase IV 路线图：Stage-0 高信息价值澄清闸门与真机信噪比加固（A12）

基于真实模糊目标端到端实测暴露的 4 项高影响问题，补齐前置交互式澄清与信源提纯闭环：

## A12 · P0 · Stage-0 高信息价值（High-VoI）澄清闸门与信源提纯

- [x] **Stage-0 高分叉问题诊断与双模式澄清（`contracts.py` + `project_architect.py`）**：新增 `ClarificationQuestion`、`ClarificationPlan`、`ClarifiedGoalBrief` 与 `ProjectArchitect.triage_clarification()`；在进入 Stage 1 之前诊断目标中决定路径剪枝的关键缺失槽位（最多 3–5 题，每题标明 `why_it_matters`、选项与默认假设），信息充分时自动跳过；支持 CLI 交互问答（`argus clarify`、`argus onboard-project --interactive / --answers-json / --no-clarify`）与 Webhook 非交互端点（`POST /v1/clarify`），未回答项以显式 `assumptions` 落盘，绝不阻塞自动化流水线。
- [x] **社交逆向画像反中介/反 AI 软文过滤（`persona_miner.py`）**：识别并剔除知乎/小红书/LinkedIn 等社区里的留学中介机构号、营销软文与“内容疑似 AI 生成”账号，保留一手个人复盘样本并在 `PersonaCohortReport` 记录 `filtered_promo_count`。
- [x] **`GoalGraph` 节点 `persona_queries` 自动回填**：`ProjectArchitect.onboard()` 落盘 `goal_graph.yaml` 时，将 Stage 1 `achiever_personas` 的精准社区查询自动回填至对应里程碑/终态节点，避免 `mine-personas` 回退到泛搜词。
- [x] **动态过期文档/旧年份 PDF 降权**：将 `_score_hit_authority()` 的硬编码旧年份惩罚升级为动态年份判定（早于当前年份 4 年以上的归档 PDF 自动降权），确保最新政策与现行官页优先排序。

**验收**　模糊目标触发 3–5 个高分叉澄清题且附带剪枝说明，充分目标自动判定 `is_sufficient=True` 跳过；回答或默认假设均结构化注入 Stage 1–3 与 `project.yaml`；中介营销号/AI 生成帖被 `PersonaPrecedentMiner` 剔除并计数；`goal_graph.yaml` 节点自动带回填 `persona_queries`；2013 年等陈旧 PDF 排序低于现行官页。

## A13 · P1 · CLI 开箱体验优化与跨地域相关性过滤

- [x] **跨地域无关社交帖过滤（`persona_miner.py`）**：新增 `detect_regions()` 与 `is_offtopic_region()`，在挖掘特定国家/地区项目的社交逆向画像时，自动过滤纯属其他无关地域的泛匹配噪声并在 `PersonaCohortReport` 记录 `filtered_offtopic_count`。
- [x] **零门槛 CLI 入口与向导（`pyproject.toml` + `onboarding.py`）**：注册 `[project.scripts] argus = "argus.cli:main"`（支持直接 `uv run argus ...`）；新增 `argus init`（交互式/非交互式配置 `.env`、模型预设、初始化 SQLite 与目录）与 `argus doctor`（一键诊断环境、密钥、工作区与信源健康状态）。

**验收**　新用户仅需 `uv sync` → `uv run argus init` → `uv run argus doctor` 即可完成环境就绪并直接运行 `uv run argus onboard-project "..." --interactive`；跨地域无关社区帖被精确拦截计数。

## 联调顺序

先用 ARC 同编号双入口和合规规则同页多条验证 A1，再用奖学金字段缺失和 404 验证 A2，再用来源冲突验证 A3，随后按 A4（订阅过滤 + 遥测退避）→ A5（信源评分 + 自动退市替补）→ A6（主动探源 + 策略记忆回灌）完成自适应闭环验收。ArgusBench 按全量样本报告完整交付率、可定位原件比例、误合并和静默丢失数。World 单独评估语义准确率及状态回放。
