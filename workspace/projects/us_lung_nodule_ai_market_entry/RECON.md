# Project Architect — 4-Axis Divergence & Live Recon Dossier

## Domain Diagnosis

用户是中小体量、中国注册主体的 AI 医疗影像团队，核心资产是肺结节/早期肺癌 CT 算法（很可能基于中国人群 CT 数据训练），核心约束是预算有限、无美国实体/无 FDA 交互史、无美国临床数据、无法承担 PMA 级试验。真正瓶颈不是'算法好不好'，而是三件下游搜索几乎从不覆盖的事：(1) 监管路径必须区分 CADe（检出/伴随读片）与 CADx（恶性风险分层）——两者在美国分属不同产品码与不同路径，误判会直接把成本从 510(k) 抬到 De Novo/PMA 级；(2) 报销层存在结构性陷阱：即使拿到 FDA 清关，放射 AI 在住院端几乎必然被 MS-DRG 打包、在门诊端被 C-APC 打包，没有独立收费码，商业模式必须在拿证前就设计好，而不是拿证后再找钱；(3) 地缘合规雷区（DOJ 28 CFR Part 202 / EO 14117 涉华敏感健康数据交易限制、HIPAA BAA 与 PHI 出境、中国 HGRAC 数据出境）足以在没有任何临床问题的情况下静默废掉整个方案。朴素搜索只会命中'FDA 批准 AI 肺结节'新闻稿、市场报告与厂商博客，拿不到 FDA 产品码表、CMS 打包规则、NCD 210.14 资格口径、ACR 肺癌筛查登记处站点名录这些上游原始台账。

## Stage 1 Hypotheses

### 1. Upstream Primary Registries
- **FDA CDRH 器械清关与分类主数据库（510(k) / De Novo / Product Classification / AI-Enabled Device List）**: 竞品格局的真正答案不在新闻稿，而在这里：每个已清关肺结节 AI 的 K 号/DEN 号、predicate 链、product code、适应症原文（'concurrent read'还是'second reader'、是否含 CADx 恶性概率）、以及 FDA 官方维护的 AI/ML 启用器械清单（可一次性导出全部肺结节相关已获批 AI）。这是唯一能反推'最省钱 predicate 是谁'的台账。 (domains: .gov, accessdata.fda.gov, fda.gov)
- **CMS 收费与打包台账（Physician Fee Schedule 最终规则、OPPS Addendum AA/BB、HCPCS Level II 文件、NTAP、TCET、Medicare Coverage Database）**: '美国医保怎么报销 AI'的真正规则写在这些原始文件里，而不是咨询公司白皮书中。PFS 与 OPPS Addendum B 能证明放射 AI 是否被 C-APC 打包；HCPCS 文件能确认是否存在可申报的独立代码；NTAP 与 2024 年落地的 TCET 规则能确认新技术的过渡支付入口；Medicare Coverage Database 中的 NCD/LCD/LCA 决定适应症能否被覆盖。 (domains: .gov, cms.gov, data.cms.gov)
- **CMS 医疗保险理赔公开使用文件（Medicare Part B National Summary / Provider Data Catalog / Physician & Clinician PUF）**: 这是唯一能直接按 HCPCS/CPT 71271（LDCT 肺癌筛查）反查'谁在真正做、做了多少例'的官方报销台账。由此可直接导出实际买单方（高体量社区医院、多专科集团、肿瘤中心）名单，绕开所有'我想进 Mayo/MGH'的无效竞争。 (domains: .gov, data.cms.gov)
- **临床试验与联邦科研资助台账（ClinicalTrials.gov API v2 / NIH RePORTER / Federal RePORTER / NIH SBIR）**: 美国哪些医院在做肺结节 AI 研究、谁出钱、谁是 PI、用的是哪家厂商算法，全部先记录在 ClinicalTrials.gov 与 NIH RePORTER，远早于任何合作意向公告。可用来定位低成本临床合作站点，并顺带确认中国主体能否触及美国联邦资助池（SBIR 美国所有权门槛是硬约束）。 (domains: .gov, clinicaltrials.gov, reporter.nih.gov, sbir.gov)
- **美国专利与商标局（USPTO Patent Public Search / PatentsView / WIPO Patentscope）**: 竞品的技术护城河、被驳回的权利要求、以及'谁在把 CADx 风险分层专利化'先出现在专利台账而非产品发布。可用于规避 FTO 风险，也能发现被大厂放弃但仍有价值的已授权专利/5510(k) 资产。 (domains: .gov, ppubs.uspto.gov, patentsview.org)
- **ACR 肺癌筛查登记处（Lung Cancer Screening Registry, LCSR）与影像网络结构**: CMS 要求 LDCT 筛查必须有登记处上报，ACR 的 LCSR 因此沉淀了全部合规开展筛查的机构名录及其质量数据——这是预先筛选过的、真正有筛查业务流的美国机构池，比任何'Top Hospitals'榜单都精准。 (domains: .org, acr.org)
- **监管与地缘合规原始文本库（eCFR / Federal Register / DOJ 28 CFR Part 202 / FDA 指导原则）**: 真正的'死法'写在法规原文里而不是合规律师的推文里。28 CFR Part 202（EO 14117 实施规则）、FD&C Act §524B 网络安全条款、21 CFR 807.40 境外制造商美国代理人要求、PCCP 指导原则，都是可以在上会前逐条比对的硬条文。 (domains: .gov, ecfr.gov, federalregister.gov, justice.gov, fda.gov)

### 2. Institutional Taxonomies
- **FDA Product Code / Regulation Number 体系（CAD 类，候选码 JAK、QAS、QFM/POK 等——须在 FDA 产品分类数据库中逐一确认，勿凭记忆采用）与 21 CFR 892.2050 / 892.2080 体系**: 产品码决定了：是走 510(k) 借用现成 predicate，还是必须 De Novo 建新分类（成本相差数倍）。同时产品码直接锁定'预期用途措辞'（triage-and-notification / concurrent read / second reader / CADx），而这条措辞将反向决定临床试验设计、MRMC 读片人数与读片病例数。
- **CPT / HCPCS 收费码（71271 LDCT 肺癌筛查、71250/71260/71270 胸部 CT、G0296 筛查宣教访视；G0297 已停用；AI 独立码与 Category III 码需核对 AMA 与 CMS 当年文件）**: 71271 是唯一与'肺癌筛查'直接绑定的稳定支付码，也是判断买单方与市场规模的最小分析单元；同时决定了产品应嵌入筛查工作流还是 incidentally-detected nodule 工作流。任何声称'AI 可申报某码'的说法必须在 AMA CPT 与 CMS HCPCS 原始文件中验证——多数'AI 报销码'并不适用于放射。
- **Lung-RADS（ACR 肺部影像报告与数据系统，v2022）分级：0 / 1 / 2 / 3 / 4A / 4B / 4X 与结节测量/倍增时间定义**: 这是美国临床与保险体系的通用语义标准。算法输出若不映射到 Lung-RADS 类别，就无法嵌入放射报告与转诊路径，也无法与登记处质量指标对齐；反过来，Lung-RADS 自动化本身就是一个比'检出'更少竞争的商业切入点。
- **ICD-10-CM 与 MS-DRG（R91.1 孤立性肺结节、R91.8 其他肺占位、Z12.2 肿瘤筛查、C34.x 支气管/肺恶性肿瘤；MS-DRG 180–182 呼吸系统肿瘤——须核对当年 MS-DRG 定义手册）**: MS-DRG 是'住院端打包'的量化证据：肺结节管理若落在这些 DRG 内，AI 软件就是成本而非收入，必须靠 NTAP 或改变支付方。ICD R91.1 也是临床研究入组与商业保险分析的最小检索单元。
- **NCD/LCD/LCA 覆盖口径体系（NCD 210.14 肺癌 LDCT 筛查，配合 USPSTF 2021 推荐年龄 50–80 / 20 包年）**: CMS 覆盖口径与 USPSTF 推荐长期存在时滞，这既是合规陷阱也是叙事机会：若产品只服务 USPSTF 扩展人群但 NCD 未同步，则筛查端支付受限。必须逐字比对 NCD 原文资格条款与 USPSTF 版本年份。
- **NCI / NCORP 机构分类、NCI-Designated Cancer Center 名单、ACR LCSR 站点编码**: 这些分类把'合作方'从模糊的'美国医院'压缩为可枚举、可分层（NCI-designated vs community site vs NCORP affiliate）的机构池，并且社区站点（NCORP）通常采购决策链短、临床研究成本远低于学术旗舰。

### 3. Asymmetric Leverage & Proxy Signals
- Crowd: 所有人都去冲 Mayo、Mass General、Stanford、Cleveland Clinic，做'学术背书'式合作；同时把'FDA 510(k) 拿到后自然有人买'当作既定前提。 -> **Edge**: 用 Medicare 公开理赔数据（CPT 71271）倒推真实筛查体量最高的社区医院群与多专科集团，再叠加 ACR LCSR 站点名录筛选'已具备合规筛查资质但无 AI 预算、无自研能力'的次密集机构。这类机构的临床验证成本低、部署快、不要求'顶刊背书'，且恰恰是筛查流程最痛（人工维护 Lung-RADS 随访清单）的地方。
- Crowd: 自己独立完成 510(k) 或 De Novo，然后试图自建美国销售团队、逐家医院做采购。 -> **Edge**: 走'渠道白标 / AI 市场平台'路径：接入美国本土已有的影像 AI 分发层与 PACS/EHR 集成层（Blackford/Bayer、Nuance/Dragon 医疗生态、GE HealthCare / Siemens Healthineers / Philips 的 AI 伙伴计划、Fujifilm Synapse、Intelerad、以及云端影像平台的市场目录）。监管上仍需你的清关，但集成、BAA、客户关系、销售周期由平台方承担。同时考虑'购买/许可现存已清关 510(k) 资产或与持证方联合申报'以压缩时间与成本。
- Crowd: 把产品定位为'检出肺结节'的 CADe，与 Riverain/Aidoc/Qure.ai 等在同一维度拼检出灵敏度。 -> **Edge**: 切'伴随结节(incidental pulmonary nodule)的随访管理与 Lung-RADS 自动化'这一更窄但决策链更短的工作流：它绑定 ICD R91.1 与报告/转诊环节，客户是医院质量与运营部门而非放射科读片预算，且可先以'非诊断性'工作流软件形态快速试点，再叠加诊断声明。也可切'筛查筛查者'——为 LDCT 筛查机构提供质量指标自动上报（对接 ACR LCSR 字段），把合规负担转成付费点。
- Crowd: 把临床验证寄希望于与大学合作发论文，或直接用中国队列数据做验证提交。 -> **Edge**: 利用美国公开大型队列与联邦基础设施做低成本外部验证与本地化：LIDC-IDRI / LUNA16 / NLST / DLCS 去标识化数据、以及 NIBIB 资助的 MIDRC（医学影像与数据资源中心）作为公共影像数据与标注枢纽；再用 ClinicalTrials.gov 反查正使用竞品算法的站点，直接对接其 '研究用算法替换/对比' 需求，把研究站点变成你的美国临床证据来源，且成本可由站点科研经费承担。
- Crowd: 仅把'伙伴医院'理解为买方，等产品成熟再去谈。 -> **Edge**: 在 Q-Sub（Pre-Submission）阶段就引入 1–2 家美国站点作为'临床研究合作方'，让 reader study 的读者招募、病例来源、以及后续 LCSR 数据反馈一次性到位；Q-Sub 本身费用极低但能锁定 FDA 对适应症措辞、reader study 设计、PCCP 是否可行的书面反馈——这是整条路径上性价比最高的一笔钱。

### 4. Adversarial Disqualifiers
- `foreign_entity_sensitive_data_transaction_restriction`: DOJ 28 CFR Part 202（实施 EO 14117）数据安全规则：限制'受关注国家'（含中国）获取美国批量敏感数据，明确涵盖'个人健康数据'与'人类基因组数据'。作为中国注册主体，即使只是向美国站点提供技术支持、接收匿名化影像或做模型再训练，都可能构成受限/被禁的'covered data transaction'，且与是否 HIPAA 合规无关。这是无需临床问题即可静默终结交易的雷。
- `hipaa_phi_cross_border_and_state_health_privacy`: HIPAA 与美国州级健康隐私法叠加：PHI 出境需 BAA 与合规管道，且华盛顿 My Health My Data、加州 CMIA/CPRA、德州 TDPSA 等对'消费健康数据'另有同意与出售限制；云端推理与售后访问都可能触发。
- `bundled_payment_no_separate_reimbursement_path`: 报销结构性陷阱：放射 AI 在住院端几乎必然被 MS-DRG 打包、在门诊端被 C-APC 打包，且存在 NCCI 编辑限制，导致即便拿到 FDA 清关也没有独立收费路径；预期收入模型在签约前就已不成立。
- `ldct_ncd_eligibility_and_facility_requirement_mismatch`: Medicare NCD 210.14 肺癌 LDCT 筛查资格口径与 USPSTF 2021 推荐（50–80 岁、≥20 包年）长期存在版本差，且要求筛查机构满足 ACCR/放射机构资质、共享决策宣教(G0296)等硬条件；产品若默认扩展人群会与支付方实际覆盖脱节。
- `fda_cybersecurity_524b_and_us_agent_compliance`: FD&C Act §524B 网络器械合规：premarket 必须提交 SBOM、协调漏洞披露政策、安全监控与更新计划（2023-03 起生效）；境外制造商还须按 21 CFR 807.40 指定美国代理人并完成 establishment registration/listing 与年费。忽略此项会被直接拒收（RTF）。
- `predicate_scope_and_pccp_versioning_coverage`: Predicate 适应症范围与'算法更新'双重陷阱：可借用的 predicate 可能仅限'伴随读片/第二读者'措辞，超出即不适用；且若无预先批准的 PCCP，任何模型版本更新都可能需要重新递交 510(k)，导致持续合规成本失控。
- `china_hgrac_and_cross_border_data_export_compliance`: 训练数据来源的中国政策合规：中国《人类遗传资源管理条例》及实施细则对中国人源数据的出境（含影像+标注）有专门审批/备案要求，叠加《数据安全法》《个人信息保护法》跨境数据条款；团队在不知情下'把中国队列发到美国服务器做验证'可能同时违反中国法与触发美方合规审查。
- `federal_and_state_procurement_origin_exclusion`: 联邦/州采购与部署端的地缘排除：联邦采购供应链安全法（FASCSA）与相关 NDAA 条款、以及各州/医疗系统内部对'中国来源软件'的采购限制，可能导致即便有 FDA 清关也无法进入 VA、DoD/TRICARE 与部分大型卫生系统。
- `state_ai_healthcare_law_and_aks_stark_exposure`: 州级 AI 医疗法律与反回扣/自我转诊风险：部分州法要求保险公司使用 AI 时由执业医师监督（如加州 SB 1120）；同时若通过转诊绑定、免费赠送算法换取影像转介，可能构成 Anti-Kickback Statute / Stark 风险。

## Stage 2 Live L1 Recon Evidence

### [upstream_registry] Query: site:accessdata.fda.gov 510(k) "lung nodule" "computer-assisted" OR "CAD" OR "artificial intelligence"
- URL: https://www.accessdata.fda.gov/cdrh_docs/pdf20/K201560.pdf
  Title: August 31, 2021
  Snippet: # Section 5: 510(k) Summary The product code MYN has been reclassified from Class III to Class II since February 21, 2020. 7. Device Description Auto Lung Nodule Detection is a Computer-Aided Detection (CADe) device that is designed to perform CAD processing in Chest X-ray images
- URL: https://www.accessdata.fda.gov/cdrh_docs/pdf22/K221592.pdf
  Title: Dear Hyeyi Park:
  Snippet: # Lu Jiang Enclosure ## <u>510(k) Summary</u> K221592 ## 1 SUBMITTER Coreline Soft Co., Ltd. 4,5F (Yeonnam-dong), 49 World Cup buk-ro 6-gil, Mapo-gu, Seoul, 03991, Republic of Korea. Phone: 82.2.517.7321 Fax: 82.2.571.7324 Contact Person: Hyeyi. Park Date Prepared: 05.31.2022 ## 
- URL: https://www.accessdata.fda.gov/cdrh_docs/pdf20/K203258.pdf
  Title: https://www.accessdata.fda.gov/cdrh_docs/pdf20/K203258.pdf
  Snippet: 510(k) Number (if known) Device Name syngo.CT Lung CAD (VD20) Indications for Use (Describe) The syngo.CT Lung CAD device is a Computer-Aided Detection (CAD) tool designed to assist radiologists in the detection of solid and subsolid (part-solid and ground glass) pulmonary nodule
- URL: https://www.accessdata.fda.gov/cdrh_docs/pdf20/K201501.pdf
  Title: Dear Rolf Rzodeczko:
  Snippet: # 001_005: 510(k) Summary ## 2 <u>Device</u> Veolity 510(k) – K201501 001_005, Rev 2 – 02/22/2021 005-1 |3||Predicate Devices|| |---|---|---|---| optional/licensable CAD package that analyzes the CT images to identify findings with features suggestive of solid pulmonary nodules b
### [upstream_registry] Query: site:cms.gov Medicare Physician Fee Schedule final rule "computer-assisted" OR "artificial intelligence" radiology payment
- URL: https://www.cms.gov/files/document/mm14315-medicare-physician-fee-schedule-final-rule-summary-cy-2026.pdf
  Title: MM14315 - Medicare Physician Fee Schedule Final Rule Summary: CY 2026
  Snippet: # Medicare Physician Fee Schedule Final Rule Summary: CY 2026 ## Key Updates ### For CY 2026, we’re finalizing to: - Streamline the process for adding services to the Medicare telehealth services list. We’re removing the distinction between provisional and permanent services and 
- URL: https://cms.gov/newsroom/fact-sheets/calendar-year-cy-2026-medicare-physician-fee-schedule-final-rule-cms-1832-f
  Title: Calendar Year (CY) 2026 Medicare Physician Fee Schedule Final Rule (CMS-1832-F) | CMS
  Snippet: The calendar year (CY) 2026 PFS final rule is one of several final rules that reflect a broader Administration-wide strategy to create a health care system that results in better quality, efficiency, empowerment, and innovation for all Medicare beneficiaries. Background on the Ph
- URL: https://www.cms.gov/original-medicare-news-announcements
  Title: Original Medicare News & Announcements | CMS
  Snippet: # Original Medicare News & Announcements ## Past Announcements ### 2025 CMS issued the CY 2026 Physician Fee Schedule (PFS) final rule that announces final policy changes for Medicare payments under the PFS and other Medicare Part B issues. See a summary of key provisions effecti
- URL: https://www.cms.gov/Regulations-and-Guidance/Guidance/Transmittals/downloads/R1775B3.pdf
  Title: Medicare
  Snippet: In addition, this instruction allows for billing and payment of computer aided detection devices in conjunction with new technology screening and diagnostic mammography services. These instructions should be implemented within your current operating budget. DISCLAIMER: The revisi
### [upstream_registry] Query: site:data.cms.gov Medicare Physician Other Supplier data CPT 71271 lung cancer screening LDCT utilization
- URL: https://data.cms.gov/tools/medicare-physician-other-practitioner-look-up-tool/provider/1407047038
  Title: Medicare Physician & Other Practitioner Look-up Tool
  Snippet: 10 | HCPCS Code | Description | Drug | Place of Service | Number of Services | Number of Beneficiaries | Average Submitted Charge | Average Medicare Allowed Amount | Average Medicare Payment | | --- | --- | --- | --- | --- | --- | --- | --- | --- | | 71271 | Low dose ct scan of c
- URL: https://data.cms.gov/tools/medicare-physician-other-practitioner-look-up-tool/provider/1861679441
  Title: Medicare Physician & Other Practitioner Look-up Tool
  Snippet: 10 | HCPCS Code | Description | Drug | Place of Service | Number of Services | Number of Beneficiaries | Average Submitted Charge | Average Medicare Allowed Amount | Average Medicare Payment | | --- | --- | --- | --- | --- | --- | --- | --- | --- | | 71271 | Low dose ct scan of c
- URL: https://data.cms.gov/tools/medicare-physician-other-practitioner-look-up-tool/provider/1295173706
  Title: Medicare Physician & Other Practitioner Look-up Tool
  Snippet: # Jonathan Perry ## Services provided by this provider: 10 | HCPCS Code | Description | Drug | Place of Service | Number of Services | Number of Beneficiaries | Average Submitted Charge | Average Medicare Allowed Amount | Average Medicare Payment | | --- | --- | --- | --- | --- |
- URL: https://data.cms.gov/tools/medicare-physician-other-practitioner-look-up-tool/provider/1437443892
  Title: Medicare Physician & Other Practitioner Look-up Tool
  Snippet: # Michael Rosenberg ## Services provided by this provider: 10 | HCPCS Code | Description | Drug | Place of Service | Number of Services | Number of Beneficiaries | Average Submitted Charge | Average Medicare Allowed Amount | Average Medicare Payment | | --- | --- | --- | --- | --
### [taxonomy] Query: site:accessdata.fda.gov "Product Classification" "computer-assisted" radiology lung nodule device class
- URL: https://www.accessdata.fda.gov/scripts/cdrh/cfdocs/cfPCD/classification.cfm?ID=OEB
  Title: Product Classification
  Snippet: # Product Classification processing system. | Definition | To assist radiologists in the review of multi-slice computed tomography (msct) exams of the chest and highlight potential nodules that the radiologist should review. A computer aided diagnosis, lung computed tomography sy
- URL: https://www.accessdata.fda.gov/scripts/cdrh/cfdocs/cfpcd/classification.cfm?id=OEB
  Title: Product Classification
  Snippet: # Product Classification \- New Search | Back to Search Results Devicelung computed tomography system, computer-aided detection Regulation DescriptionMedical image management and processing system. DefinitionTo assist radiologists in the review of multi-slice computed tomography 
- URL: https://www.accessdata.fda.gov/cdrh_docs/pdf20/K201560.pdf [seen]
  Title: August 31, 2021
  Snippet: # Section 5: 510(k) Summary The product code MYN has been reclassified from Class III to Class II since February 21, 2020. 7. Device Description Auto Lung Nodule Detection is a Computer-Aided Detection (CADe) device that is designed to perform CAD processing in Chest X-ray images
- URL: https://www.accessdata.fda.gov/cdrh_docs/pdf24/K240554.pdf
  Title: May 16, 2025
  Snippet: # Lu Jiang ## 510(k) Summary K240554 ### Infervision Medical Technology Co., Ltd. This 510(k) Summary is in conformance with 21CFR 807.92 |Submitter:|Infervision Medical Technology Co., Ltd. Room B401, 4th Floor, Building 1, No.12 Shangdi Information Road, Haidian District, Beiji
### [taxonomy] Query: site:cms.gov HCPCS 71271 "low dose computed tomography" lung cancer screening annual
- URL: https://www.cms.gov/research-statistics-data-and-systemscms-information-technologyhetshelpmcare-notification-archive/medicare-hets-270271-information-bulletin-hets-hcpcs-code-change-effective-january-1-2021
  Title: Medicare HETS 270/271 - Information Bulletin - HETS HCPCS Code Change Effective January 1, 2021 | CMS
  Snippet: Medicare HETS 270/271 Submitters: Effective January 1, 2021 HCPCS code G0297 (Low dose CT scan \[LDCT] for Lung Cancer Screening) will no longer be a valid code. Code 71271 (Computed Tomography, thorax, low dose for lung cancer screening, without contrast materials) will replace 
- URL: https://www.cms.gov/files/document/r10906cp.pdf
  Title: SUBJECT: Waiver of Coinsurance and Deductible for Screening for Lung Cancer with Low Dose
  Snippet: # Computed Tomography (LDCT) ### SUBJECT: Waiver of Coinsurance and Deductible for Screening for Lung Cancer with Low Dose I. SUMMARY OF CHANGES: This change request (CR) instructs contractors to waive coinsurance and deductible for Screening for Lung Cancer with Low Dose Compute
- URL: https://www.cms.gov/files/document/mm12691-national-coverage-determination-ncd-21014-reconsideration-screening-lung-cancer-low-dose.pdf
  Title: MM12691 - National Coverage Determination (NCD) 210.14 Reconsideration – Screening for Lung Cancer with Low Dose Computed Tomography (LDCT)
  Snippet: # Computed Tomography (LDCT) ## Background ### MLN Matters: MM12691 Related CR 12691 With these changes, your MAC: - Will allow you to bill codes G0296 and 71271 for patients between the ages of 50 and 77 for claims with a date of service on or after February 10, 2022 - Won’t sea
- URL: https://www.cms.gov/files/document/r11388cp.pdf
  Title: SUBJECT: National Coverage Determination (NCD) 210.14 Reconsideration – Screening for Lung
  Snippet: # Attachment-Business Requirements ## I. GENERAL INFORMATION It is a unique Computerized Tomography (CT) scan technique that combines special x-ray equipment with sophisticated computers to produce multiple, cross- sectional images or pictures of the inside of the body. B. Policy
### [asymmetric_proxy] Query: site:data.cms.gov Medicare physician data CPT 71271 lung cancer screening volume by provider
- URL: https://data.cms.gov/tools/medicare-physician-other-practitioner-look-up-tool/provider/1497848634
  Title: Medicare Physician & Other Practitioner Look-up Tool
  Snippet: # Linda Broyde Haramati ## Services provided by this provider: 10 | HCPCS Code | Description | Drug | Place of Service | Number of Services | Number of Beneficiaries | Average Submitted Charge | Average Medicare Allowed Amount | Average Medicare Payment | | --- | --- | --- | --- 
- URL: https://data.cms.gov/tools/medicare-physician-other-practitioner-look-up-tool/provider/1437443892 [seen]
  Title: Medicare Physician & Other Practitioner Look-up Tool
  Snippet: # Michael Rosenberg ## Services provided by this provider: 10 | HCPCS Code | Description | Drug | Place of Service | Number of Services | Number of Beneficiaries | Average Submitted Charge | Average Medicare Allowed Amount | Average Medicare Payment | | --- | --- | --- | --- | --
- URL: https://data.cms.gov/tools/medicare-physician-other-practitioner-look-up-tool/provider/1295173706 [seen]
  Title: Medicare Physician & Other Practitioner Look-up Tool
  Snippet: # Jonathan Perry ## Services provided by this provider: 10 | HCPCS Code | Description | Drug | Place of Service | Number of Services | Number of Beneficiaries | Average Submitted Charge | Average Medicare Allowed Amount | Average Medicare Payment | | --- | --- | --- | --- | --- |
- URL: https://data.cms.gov/tools/medicare-physician-other-practitioner-look-up-tool/provider/1821564709
  Title: Medicare Physician & Other Practitioner Look-up Tool
  Snippet: # Morgan Miller ## Services provided by this provider: 10 | HCPCS Code | Description | Drug | Place of Service | Number of Services | Number of Beneficiaries | Average Submitted Charge | Average Medicare Allowed Amount | Average Medicare Payment | | --- | --- | --- | --- | --- | 
### [asymmetric_proxy] Query: AI marketplace radiology algorithm distribution partner program "Blackford" OR "Nuance AI marketplace" OR "GE HealthCare AI"
- URL: https://inferensys.com/differences/ai-medical-diagnostic-and-patient-risk-platforms/medical-imaging-ai-platforms/blackford-analysis-vs-nuance-precision-imaging-network
  Title: Blackford Analysis vs Nuance PIN: AI Platform Comparison | Inference Systems
  Snippet: # Blackford Analysis vs Nuance Precision Imaging Network ## When to Choose Which Platform ### Blackford Analysis for PACS Integration Strengths: Blackford operates as a true vendor-neutral, curated AI marketplace that sits as a middleware layer between your existing PACS and a wi
- URL: https://blogs.nvidia.com/blog/inception-alliance-ge-healthcare-nuance
  Title: NVIDIA Inception Alliance for Healthcare Accelerates AI Startups | NVIDIA Blog
  Snippet: # NVIDIA Launches Inception Alliance with GE Healthcare and Nuance to Accelerate Medical Imaging AI Startups The Nuance AI Marketplace brings AI into the radiology workflow by connecting developers directly with radiology subscribers. It offers AI developers a single API to conne
- URL: https://tavily.com/knowledge/company/60kUCL0krQ3x
  Title: Blackford
  Snippet: # Blackford www.blackfordanalysis.com Legal name: BLACKFORD ANALYSIS Ltd Industry: Hospitals and Health Care Headquarters: Edinburgh, Scotland, United Kingdom LinkedIn: www.linkedin.com/company/blackford-analysis-ltd · 7,359 followers [...] Description: Blackford are pioneers in 
- URL: https://www.artificialintelligence-news.com/news/nvidia-ge-healthcare-nuance-ai
  Title: Nvidia, GE Healthcare, and Nuance harness AI to improve radiology
  Snippet: # GE Healthcare The company will also power GE Healthcare’s analytics platform ‘Applied Intelligence’ to help ensure the faster deployment of deep-learning algorithms for future medical instruments. ### Nuance Next up is the partnership with Nuance who are announcing their ‘AI Ma
### [disqualifier] Query: site:ecfr.gov 28 CFR Part 202 covered data transaction prohibited restricted "personal health data"
- URL: https://www.ecfr.gov/on/2025-04-08/title-28/chapter-I/part-202/subpart-D
  Title: eCFR :: 28 CFR Part 202 Subpart D (Apr. 8, 2025) -- Restricted Transactions
  Snippet: # Title 28 ## Subpart D—Restricted Transactions (b) This subpart D does not apply to covered data transactions involving access to bulk human `omic data or human biospecimens from which such data can be derived, and which are subject to the prohibition in § 202.303. (c) Examples 
- URL: https://www.ecfr.gov/api/renderer/v1/content/enhanced/current/title-28?part=202&section=202.401
  Title: https://www.ecfr.gov/api/renderer/v1/content/enhanced/current/title-28?part=202&section=202.401
  Snippet: (a) Restricted transactions. Except as otherwise authorized pursuant to subparts E or H of this part or any other provision of this part, no U.S. person, on or after the effective date, may knowingly engage in a covered data transaction involving a vendor agreement, employment ag
- URL: https://drafting.ecfr.gov/current/title-28/chapter-I/part-202/subpart-C?toc=1
  Title: eCFR :: 28 CFR Part 202 Subpart C -- Prohibited Transactions and Related Activities
  Snippet: # Title 28 | | | | | --- | --- | --- | potential onward transfer to countries of concern or covered persons. | | | § 202.303 | Prohibited human `omic data and human biospecimen transactions. | | | § 202.304 | Prohibited evasions, attempts, causing violations, and conspiracies. | 
- URL: https://drafting.ecfr.gov/on/2025-04-08/title-28/chapter-I/part-202/subpart-C
  Title: 28 CFR Part 202 Subpart C (Apr. 8, 2025) -- Prohibited Transactions and Related Activities
  Snippet: # Title 28 1. Title 28 —Judicial Administration 2. Chapter I —Department of Justice 3. Part 202 —Access to U.S. Sensitive Personal Data and Government-Related Data by Countries of Concern or Covered Persons 4. Subpart C * Previous * Next * Top * Table of Contents###### Enhanced C
### [disqualifier] Query: site:hhs.gov HIPAA business associate agreement cloud service provider PHI offshore access
- URL: https://www.hhs.gov/hipaa/for-professionals/faq/do-the-hipaa-rules-allow-a-covered-entity-or-business-associate-to-use-a-csp-that-stores-ephi-on-servers-outside-of-the-united-states/index.html
  Title: Do the HIPAA Rules allow a covered entity or business associate to use a CSP that stores ePHI on servers outside of the United States? | HHS
  Snippet: # Answer: Yes, provided the covered entity (or business associate) enters into a business associate agreement (BAA) with the CSP and otherwise complies with the applicable requirements of the HIPAA Rules. [...] However, while the HIPAA Rules do not include requirements specific t
- URL: https://www.hhs.gov/hipaa/for-professionals/special-topics/health-information-technology/cloud-computing
  Title: Guidance on HIPAA & Cloud Computing | HHS.gov
  Snippet: # Questions ## 1. May a HIPAA covered entity or business associate use a cloud service to store or process ePHI? Among other things, the BAA establishes the permitted and required uses and disclosures of ePHI by the business associate performing activities or services for the cov
- URL: https://www.hhs.gov/hipaa/for-professionals/faq/2075/may-a-hipaa-covered-entity-or-business-associate-use-cloud-service-to-store-or-process-ephi/index.html#_edn3
  Title: May a HIPAA covered entity or business associate use a cloud service to store or process ePHI? | HHS.gov
  Snippet: # Answer: OCR has created guidance on the elements of BAAs.\[i] A covered entity (or business associate) that engages a CSP should understand the cloud computing environment or solution offered by a particular CSP so that the covered entity (or business associate) can appropriate
- URL: https://www.hhs.gov/hipaa/for-professionals/faq/business-associates/index.html
  Title: Business Associates FAQs | HHS.gov
  Snippet: # Business Associates FAQs Generally, no. CSPs that provide cloud services to a covered entity or business associate that involve creating, receiving, or maintaining (e.g., to process and/or store) electronic protected health information (ePHI) meet the definition of a business a
### [entity_portal] Query: site:accessdata.fda.gov "Artificial Intelligence-Enabled Medical Devices" list radiology lung nodule export download table
- URL: https://www.accessdata.fda.gov/cdrh_docs/pdf15/K151283.pdf
  Title: DEPARTMENT OF HEALTH & HUMAN SERVICES
  Snippet: # Indications for Use ## General Viewing: - Automated segmentation of lung and airways - Single click lung nodule segmentation tools to include solid nodules and ground glass opacity (GGO) nodules - Restore previously segmented nodules from prior studies for comparison - Evaluati
- URL: https://www.accessdata.fda.gov/cdrh_docs/pdf24/K240740.pdf
  Title: August 16, 2024
  Snippet: # qCT LN Quant ## 2 SUBJECT DEVICE 510(k) Summary ### INTENDED USE / INDICATIONS FOR USE: qCT LN Quant is a software device used in the tracking, assessment and quantitative characterization of detected pulmonary nodules. This automatically analyzes user-selected regions within l
- URL: https://www.accessdata.fda.gov/cdrh_docs/pdf25/K254075.pdf
  Title: May 27, 2026
  Snippet: # Lu Jiang Device Name Synapse Lung Nodule AI Indications for Use (Describe) The Synapse Lung Nodule AI is a computer-assisted detection software device intended to be used as concurrent reader to aid the radiologist in the detection of pulmonary nodules during the review of CT e
- URL: https://www.accessdata.fda.gov/cdrh_docs/pdf20/K202990.pdf
  Title: Dear Dr. Smith:
  Snippet: # <u>Indications for Use</u> Based on analysis of DICOM images and provided input from a radiologist, indicating the location of the pulmonary nodule, the device uses artificial intelligence algorithms to automatically perform the measurements, and allows the axial measurements t
