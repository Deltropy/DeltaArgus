# Argus ↔ WorldRAG ↔ Decision-System 三层生态边界契约（备忘）

> **状态**：设计备忘（WorldRAG 与 Decision-System 当前处于 Idea 阶段；本文档用于锁定 Argus V1 需提前预留的最小接口与防退化护栏，避免三系统未来集成时推倒重来）。  
> **日期**：2026-12-20

---

下一阶段见 [Argus → DeltaWorld 路线图](../ROADMAP.md)。其中区分现有实现、拟议字段和联调验收条件。

## 1. 核心定位与 `1+1+1 > 3` 成立条件

三系统分别对应闭环决策架构（类 Palantir Foundry / Ontology / AIP Simulation）的三层解耦职责：

```mermaid
flowchart LR
    A["Argus<br/>(感知与自适应采集层)"]
    W["WorldRAG<br/>(双时态世界建模与图谱检索层)"]
    D["Decision-System<br/>(决策模型 + 量化统计仿真层)"]

    A -- "Append-Only 事件流<br/>(双时态 Snapshot + 原文校验 Claim + 采样规律元数据)" --> W
    W -- "无矛盾时序状态 + 实体/因果依赖图<br/>(Bi-temporal Context + Dependency Graph)" --> D
    D -. "VoI 反向派单闭环<br/>(高信息价值缺失因子 → TOPIC_CREATE / TOPIC_EXTEND)" .-> A
```

### 为什么只有在闭环下才大于 3？（实证依据）
1. **Argus → WorldRAG（双时态燃料）**：Zep / Graphiti（arXiv:2501.13956）在 LongMemEval 基准上证明，区分 **Valid Time（现实生效时间）** 与 **Ingestion Time（系统摄取时间）** 的双时态图谱相比静态 RAG 准确率最高提升 18.5%、延迟降 90%。Argus 必须原样产出双时态字段，使 WorldRAG 无需猜测事件发生与入库顺序。
2. **WorldRAG → Decision-System（校准概率 × 量化仿真）**：2026 年落地的非生成式决策模型（**Jev**、**Gemini Decision 2**）能在 ~150ms、零输出 Token 费下批量给出**统计校准的概率分布**（Calibrated Probabilities），解决蒙特卡洛仿真“先验拍脑袋”与传统生成式 LLM 概率欠校准的痛点；ForecastBench / Metaculus 亦证实“检索脚手架 + 分解 + 概率聚合”能持续压低 Brier Score。
3. **Decision-System → Argus（反向 VoI 闭环，真正 `> 3` 的来源）**：当蒙特卡洛敏感度分析识别出对方差贡献最大的缺失因子，或决策模型落入模糊灰区（如 $P \in [0.40, 0.60]$）时，按 **信息价值（Value of Information, VoI，ACL 2026）** 反向派单驱动 Argus 定向采证，且高价值信息通过 Argus 的多 Project 共享 Topic 跨任务摊销复用（arXiv 2026.10 证实跨任务摊销贡献超过 34% 收益）。

---

## 2. 防退化红线（避免 `1+1+1 < 1`）

| 退化风险 | 实证 / 数学依据 | 强制契约护栏 |
| :--- | :--- | :--- |
| **未校准噪声倒灌** | DeR2 Benchmark (2026) 证实：含噪/未校准检索会让模型决策显著差于零检索 | Argus 必须在出站前执行去噪规范化哈希、48h/首次导入 `backfill` 隔离，以及**代码层原文连续子串校验**（未精确命中的 `evidence_quote` / `conditions` 直接丢弃） |
| **三层误差级联** | $0.9^3 = 72.9\%$ 乘法衰减（ACL 2026 / HGMem 2026） | 每层边界独立配备确定性校验与双分母离线评测（`coverage` + `complete_accuracy`），严禁把解析失败从分母隐藏 |
| **傅里叶变换（FFT）前提违背** | 奈奎斯特定理要求**等间隔采样 + 足够完整周期 + 弱平稳性**；稀疏不规则新闻硬跑 FFT 会产生虚假周期 | Argus 必须显式透传 `cadence_regularity`（`regular_interval` vs `irregular_event`）；仅前者允许进入 FFT/频谱分析，后者必须路由至 **Lomb-Scargle / 贝叶斯变点检测（BOCPD）** |
| **蒙特卡洛“独立性幻觉”** | 现实宏观/政策因子高度相关，独立抽样会严重低估尾部风险 | WorldRAG 向 Decision-System 输出的不仅是独立文本块，必须包含实体关联/因果依赖边提示，供仿真层构造联合分布（如 Copula / 条件树） |

---

## 3. Argus V1 需提前锁定的 3 个边界接口

### 3.1 出站给 WorldRAG 的事件流契约（`SnapshotEvent`）
所有采集记录以 Append-Only JSONL 写入 `data/streams/<topic_id>/YYYY-MM.jsonl`，强制携带：
- **双时态坐标**：`fetched_at`（Ingestion Time）、`published_at`（Valid Time 候选）、`claims[].effective_at`（断言生效期）及 `backfill_reason`（防历史回灌污染实时事件流）。
- **不可变幂等与增量指针**：`event_id`、`canonical_hash`、`line_diff`（≤ 3,000 字符），支撑 WorldRAG 增量失效旧边而非全量重建。
- **采样规律性元数据（`cadence_regularity`）**：显式标注该记录来自固定等间隔数值监控（`regular_interval` + `expected_interval_sec`）还是不规则事件流（`irregular_event`），作为下游量化算法准入闸门。
- **来源权重元信息（`source_meta`）**：透传 `tier`（`T1`/`T1_5`/`T2`）、`owner_entity_id`、`consecutive_failures`，支撑下游按“权威 × 时效半衰期”加权。

### 3.2 接收来自 Decision-System 的反向派单接口（VoI Trigger）
Argus 的 `TicketEnvelope.requester.kind` 原生支持 `"decision_system"`，允许未来 Decision-System 通过同一工单队列反向驱动采集：
- `payload` 中可选携带 `voi_score`（信息价值估计）、`target_variables`（需消歧的不确定因子）与 `max_cost_usd`（硬预算不超过期望信息增益）。
- 依然受 Argus Per-Topic Actor 串行锁、去重 `idempotency_key` 与冷却窗口保护，防止决策环路死循环派单。

### 3.3 Argus 内部提前引入决策模型（Gemini Decision 2 / Jev）的切入点
无需等待完整 Decision-System 建成，Argus V1/V1.5 即可先在内部高吞吐判定节点采用非生成式决策模型（低延迟 ~150 ms、零输出 Token 费、概率校准）：
1. **实质 Diff 过滤**：判定一段 `line_diff` 属于实质信息变动还是版面微调噪声；
2. **订阅边语义路由**：并发判定新 Snapshot 是否命中多个 Project 的语义 `filter_expr` 与 `trigger_on` 唤醒条件；
3. **高置信自动放行 + 灰区升级**：高置信度（如 $P \ge 0.90$ 或 $P \le 0.10$）由代码直接路由，仅将灰区交给重型生成式 LLM 或人工介入。
