# 中国 AI 肺结节 CT 算法进入美国市场：监管路径 / 报销结构 / 合作站点 / 地缘合规 四线并行侦察 — 调研架构拆解

## 1. 上游台账与官方编码 SOP（以 recon 实证为准）

**FDA 侧（唯一能反推 predicate 链的台账）**
- 肺结节 CT CAD 的官方产品分类入口是 FDA Product Classification 数据库，recon 已实证 **product code `OEB`**（"lung computed tomography system, computer-aided detection"，Regulation Description: Medical image management and processing system；定义明确写 "To assist radiologists in the review of multi-slice computed tomography (msct) exams of the chest and highlight potential nodules that the radiologist should review"）。这是 CADe（检出/伴随读片）语义，**不是 CADx 恶性概率分层**——两者产品码与路径不同，误判会把成本从 510(k) 抬到 De Novo/PMA 级。
- 已实证的 predicate 候选（须逐份读 510(k) Summary 的 Indications for Use 原文）：`K203258`（Siemens syngo.CT Lung CAD VD20，CAD 工具，solid + subsolid/part-solid/ground-glass 结节）、`K201501`（Veolity，CT 实性肺结节 CAD 包）、`K221592`（Coreline Soft，韩国主体，说明非美主体可走 510(k)）、`K240554`（**Infervision 推想医疗，北京海淀主体，2025-05-16**——这是中国注册主体走通 510(k) 的直接先例，必须逐字拆解其 predicate 选择、适应症措辞与临床证据规模）。
- 注意 `K201560` 的 product code 是 **`MYN`**（Chest X-ray CADe，2020-02-21 由 Class III 重分类为 Class II）——**胸片 ≠ 胸部 CT**，把 MYN 当 CT predicate 是致命错误。
- 必查：FDA 官方维护的 "Artificial Intelligence-Enabled Medical Devices" 清单（可一次性导出全部肺结节相关已获批 AI），以及 510(k)/De Novo 数据库按 decision date 2020–2026 的放射 AI 全量拉取。

**CMS 侧（报销真相在原始文件，不在白皮书）**
- **`71271`** = "Computed Tomography, thorax, low dose for lung cancer screening, without contrast materials"，自 **2021-01-01** 起取代已停用的 **`G0297`**（CMS HETS 270/271 公告实证）。`G0296` = 筛查宣教/共享决策访视。
- **NCD 210.14 复议（MM12691 / CR 12691）**：MAC 对 **2022-02-10 及之后**的服务日期，允许为 **50–77 岁**患者计费 `G0296` 与 `71271`。**注意 77 岁上限 vs USPSTF 2021 的 50–80 岁、≥20 包年**——这个版本差是产品默认人群设计与支付方实际覆盖脱节的直接来源，必须逐字比对 NCD 原文与 USPSTF 版本年份。
- 打包陷阱的量化证据：OPPS Addendum B 的 Comprehensive APC（C-APC）与 MS-DRG 180–182（呼吸系统肿瘤）会把放射 AI 变成成本项；`R1775B3.pdf` 显示 CMS 历史上仅对**乳腺摄影 CAD** 有专门计费指令——**不要假设肺结节 CAD 有对等独立码**，必须在当年 PFS/OPPS/HCPCS 原始文件中逐条验证。
- 过渡支付入口：NTAP（住院端新技支付）与 2024 年落地的 TCET（突破性器械过渡覆盖）是仅有的两个结构性入口，均以 Breakthrough Device Designation 为前提。

**机构与体量侧**
- `data.cms.gov` 的 **Medicare Physician & Other Practitioner Look-up Tool** 可按 provider 反查 `71271` 的 Number of Services / Beneficiaries / Average Medicare Payment（recon 已实证多条 provider 记录，含 Linda Broyde Haramati、Michael Rosenberg、Jonathan Perry、Morgan Miller 等）。这是唯一能按真实报销体量排序买单方的官方台账。
- ACR **Lung Cancer Screening Registry (LCSR)** 站点名录 + **Lung-RADS v2022**（0/1/2/3/4A/4B/4X）是临床与保险体系的通用语义标准；算法输出不映射到 Lung-RADS 就无法嵌入报告与转诊路径。

## 2. 非对称杠杆与目标优先级

- **不要冲 Mayo/MGH/Stanford**。用 `71271` 理赔体量倒推**高筛查量但无自研 AI 预算的社区医院群与多专科集团**，再叠加 ACR LCSR 站点名录筛出"已具备合规筛查资质、有真实业务流、采购链短"的次密集机构。这类站点临床验证成本低、不要求顶刊背书，且痛点恰是人工维护 Lung-RADS 随访清单。
- **切更窄的工作流而非拼检出灵敏度**：伴随肺结节（ICD-10 `R91.1`）随访管理与 Lung-RADS 自动化，客户是医院质量/运营部门而非放射科读片预算；可先以非诊断性工作流软件试点，再叠加诊断声明。第二条窄切口是"为筛查机构做 LCSR 质量指标自动上报"，把合规负担转成付费点。
- **渠道白标优于自建销售**：接入美国本土影像 AI 分发层（Blackford 类 vendor-neutral marketplace、Nuance Precision Imaging Network、GE HealthCare / Siemens Healthineers / Philips 的 AI 伙伴计划、Fujifilm Synapse、Intelerad）。监管上仍需你的清关，但集成、BAA、客户关系与销售周期由平台承担。同时评估**购买/许可现存已清关 510(k) 资产或与持证方联合申报**以压缩时间。
- **Q-Sub 是整条路径性价比最高的一笔钱**：在 Pre-Submission 阶段就锁定 FDA 对适应症措辞（concurrent read / second reader / triage-and-notification）、MRMC reader study 设计、PCCP 是否可行的书面反馈；同时引入 1–2 家美国站点作为临床研究合作方，让读者招募、病例来源、LCSR 数据反馈一次到位。
- **低成本外部验证**：LIDC-IDRI / LUNA16 / NLST / DLCS 去标识化数据 + NIBIB 资助的 MIDRC 公共影像枢纽；再用 ClinicalTrials.gov 反查正在使用竞品算法的站点，直接对接其"研究用算法替换/对比"需求，让站点科研经费承担成本。
- **SBIR 硬约束**：SBIR 要求美国小企业 51% 美国所有权，中国注册主体不可直接申请——不要把它写进融资叙事。

## 3. 对抗性排除项与红线清单（任一命中即停）

1. **28 CFR Part 202（EO 14117 实施规则）**：Subpart C 禁止交易（含 §202.303 人类组学数据与生物样本、§202.304 规避/共谋）、Subpart D 限制交易（§202.401 明确点名 vendor agreement、employment agreement 等）。作为中国注册主体，即使只是向美国站点提供技术支持、接收匿名化影像或做模型再训练，都可能构成 covered data transaction——**与是否 HIPAA 合规无关**。这是无需临床问题即可静默终结交易的雷。
2. **HIPAA + 州级健康隐私法叠加**：HHS 官方 FAQ 明确 CSP 可将 ePHI 存于美国境外服务器但须满足 BAA 与合规管道；华盛顿 My Health My Data、加州 CMIA/CPRA、德州 TDPSA 对消费健康数据另有同意与出售限制。云端推理与售后远程访问都会触发。
3. **报销结构性陷阱**：住院端 MS-DRG 打包、门诊端 C-APC 打包 + NCCI 编辑，导致拿证后无独立收费路径，收入模型在签约前即不成立。
4. **NCD 210.14 资格口径错配**：50–77 岁（CMS 计费口径）vs USPSTF 2021 的 50–80 岁/≥20 包年；且要求机构资质与 G0296 共享决策。产品默认人群若按 USPSTF 扩展，会与支付方脱节。
5. **FD&C Act §524B 网络器械**：premarket 必须提交 SBOM、协调漏洞披露政策、安全监控与更新计划（2023-03 起）；境外制造商还须按 **21 CFR 807.40** 指定美国代理人并完成 establishment registration/listing 与年费。忽略即被拒收（RTF）。
6. **Predicate 范围 + 算法版本双陷阱**：可借用 predicate 可能仅限"伴随读片/第二读者"措辞，超出即不适用；无预先批准的 **PCCP**，任何模型版本更新都可能需重新递交 510(k)，持续合规成本失控。
7. **中国侧数据出境**：HGRAC（人类遗传资源管理条例及实施细则）对中国人源数据（含影像+标注）出境有审批/备案要求，叠加《数据安全法》《个人信息保护法》。"把中国队列发到美国服务器做验证"可能同时违反中国法并触发美方审查。
8. **采购端地缘排除**：FASCSA 与 NDAA 相关条款、VA/DoD/TRICARE 及部分大型卫生系统对中国来源软件的限制——即便有 FDA 清关也可能进不去。
9. **州级 AI 医疗法与 AKS/Stark**：加州 SB 1120 类医师监督要求；以免费赠送算法换取影像转介可能构成 Anti-Kickback Statute / Stark 风险。

## 4. 多跳执行路线图

- **Hop 1（上游台账，L0a/L0b 优先）**：`fda_cdrh_device_registry` 拉全量肺结节 CAD 清关记录（product code OEB + MYN 区分、K 号、predicate 链、Indications for Use 原文、AI-Enabled Device List 导出）→ 产出"最省钱 predicate 候选表"与竞品适应症矩阵。并行 `cms_payment_packaging_ledger` 拉 PFS/OPPS Addendum B/HCPCS/NCD 210.14/NTAP/TCET 原文，产出"是否存在独立收费路径"的确定性结论。
- **Hop 2（实体富化，join_keys 回连 Hop 1）**：`cms_ldct_utilization_registry` 按 `71271` 体量导出买单方名单 → `acr_lcsr_site_enrichment` 用机构名/州/邮编回连 ACR LCSR 站点名录与 Lung-RADS 质量数据，筛出"高体量 + 已合规 + 无自研 AI"的目标站点池；`clinical_trials_site_enrichment` 用 sponsor/site 回连 ClinicalTrials.gov 与 NIH RePORTER，定位正在用竞品算法的站点作为低成本临床证据来源。
- **Hop 3（政策差分循环，policy_monitor）**：`us_geo_data_compliance_monitor` 持续监控 28 CFR Part 202（eCFR Subpart C/D 与 §202.401）、HHS HIPAA CSP FAQ、§524B、21 CFR 807.40、HGRAC 与 CAC 出境规则的**实质变更**；任何 material_diff 立即触发红线复核，因为这类变更可在无临床问题的情况下废掉整个方案。
- **循环**：Hop 1 台账 → Hop 2 站点/渠道 → Hop 3 政策差分 → 回写 Hop 1 的 predicate 与适应症策略（例如 NCD 口径变化会改变目标人群，进而改变 reader study 病例构成）。
