# 澳洲低成本 CS 博士→PR 逆向选校与经费反查架构 — 调研架构拆解

## 1. 上游台账与官方代码 SOP（先查账，再投信）

**ARC 经费台账（第一优先级）**：ARC Grants Data Portal 提供可编程 JSON API —— `https://dataportal.arc.gov.au/RGS/API/grants`（支持 `investigator=`、`from=`、`to=` 参数，返回 `scheme-information.scheme-code`、`funding-commencement-year`、`grantee`、`grant-priorities` 等字段）。这是全架构的 Hop 1 入口：用 `scheme-code` 过滤 `DP`（Discovery Project）、`LP`（Linkage）、`DE`（DECRA）、`FL`（Laureate）、`IC`（Industrial Transformation Training Centre，如已实证的 `IC210100021` University of Wollongong Future Grids、`IC250100025` Climate-Resilient Water ITTC）。ITTC/ITRH 是批量招生、行业共投，竞争者远少于通用奖学金。

**FoR 代码索引**：ARC 台账与大学 HDR 项目库按 ANZSRC Field of Research 索引。注意 recon 实证：ARC 数据门户当前使用两位码 `08 Information and Computing Sciences`（见 `dataportal.arc.gov.au/EI/API/impact-studies` 返回的 `field-of-research` 结构），而 Stage 1 假设的 `46` 系列为 ANZSRC 2020 四位码。**执行时必须同时用 `08` 与 `4602/4604/4608/4611/4606` 双轨检索**，避免因代码版本错配漏掉经费记录。

**RTP 名额分配**：`education.gov.au/research-block-grants/research-training-program` 与 `education.gov.au/download/10396/calculation-research-training-program-allocations/43271/document/pdf`（2024–2026 grant years）给出分配公式：competitive grant income 25% + engagement income 25% + weighted HDR student completions。**推论**：HDR 完成率高、竞争性经费多的中小校（UTAS、CDU、Flinders、UniSA、Wollongong、Newcastle、Deakin、La Trobe、Swinburne、Federation、JCU）RTP 命中率结构性高于 Go8 拥挤赛道。

**ANZSCO 2613 系列**：`261312 Developer Programmer` / `261313 Software Engineer` / `261111 ICT Business Analyst` / `261112 Systems Analyst` / `261399 Software and Applications Programmers nec`。ABS 已启动 ANZSCO Comprehensive Review（见 `consult.abs.gov.au/.../computersystemdesignandrelatedservices-preliminaryproposedchanges.pdf`，出现 `262117 Cyber Security Architect`、`262118 Cyber Security Operations Coordinator` 等新码）——**必须监控该 review 结果，新码可能改变 2613 的评估组别与 CSOL 状态**。

**SkillSelect 邀请轮次**：`immi.homeaffairs.gov.au/visas/working-in-australia/skillselect/rounds` 为官方轮次页；FOI 文件 `homeaffairs.gov.au/foi/files/2025/fa-251000198-document-released.PDF` 显示 189/491 邀请轮次已改为**年度优先级校准制**（annual review of priorities + calibrated composition），意味着历史分数门槛的参考价值下降，必须逐轮抓取。

## 2. 非对称杠杆与目标优先级

**杠杆 A — 经费反查 PI（Hop 1→Hop 2）**：先用 ARC API 拉 `scheme-code in (DP, LP, DE, FL, IC)` 且 `funding-commencement-year >= 2024` 的记录，按 `grantee` 过滤非 Go8 偏远地区院校，得到『账上现在有钱』的 PI 名单；再 Hop 2 到该 PI 的 `*.edu.au` 个人页/HDR 项目页核验是否在招 PhD、stipend 金额、是否对 international 开放。实证样本：`utas.edu.au/research/degrees/available-projects?id=12201`（Hobart，PhD，Domestic and International，Scholarship **$34,315 pa**，closing 1 Oct 2026）、`id=12103`（Hobart，PhD/Master by Research，$34,315 pa，closing 1 Mar 2027）。**$34,315 pa 是当前可验证的 stipend 基准线**，低于此数的项目直接降权。

**杠杆 B — 偏远地区反向选校**：目标校池 = UTAS（Hobart/Launceston）、CDU（NT）、Flinders / UniSA（SA 190/491 宽松）、University of Wollongong、Deakin、Newcastle、La Trobe、Swinburne、Federation、JCU。这些校区落在 Designated Regional Area 邮编清单内，毕业可叠加 190/491 州提名 + 偏远地区 5 分，绕过 189 的 90 分天坑。**选校即选州，事后不可改**。

**杠杆 C — 州级博士定向通道**：ACT 190 Doctorate stream、Victoria 190『high value qualifications』PhD ROI、WA 州提名博士通道、NSW 190 PhD priority。部分不要求工作 offer，条件远低于 189。

**杠杆 D — 低成本替代**：CSIRO/Data61 联合培养（院校覆盖学费 + 项目给 stipend）、SmartSat/CRC 行业博士、先做 RA/Research Fellow 12 个月再转 PhD 或 482/186 雇主提名（用境内身份替代学生签资金证明）。**CSC 必须排除**（回国服务期与 PR 目标直接冲突）。

## 3. 对抗性排除项与红线清单

1. **年龄硬上限**：获邀时须 <45 周岁；32 岁 30 分 → 33 岁起 25 分。入学年龄 + 4 年博士 + 评估/邀请周期必须倒推校验。
2. **课题-职业 closely related（最隐蔽致命）**：纯理论/数学/形式化方法方向的 CS 博士可能被 ACS 判定与 2613 非 closely related。**选课题时必须选应用/系统/工程落地型**（AI 系统、网络安全、分布式系统、HCI 应用），并在 Hop 2 记录课题关键词用于后续 ACS 预判。
3. **ACS Post Australian Study 路径**：通常需毕业后 12 个月相关工作经验或 Professional Year；读博期间研究/助教是否计入存在判定风险。
4. **485 一生一次**：须毕业后 6 个月内申请、课程 CRICOS 注册、满足 2 学年在澳学习（含网课比例限制）。若课程非 CRICOS 或校区在境外，直接失去过渡通道。
5. **Genuine Student (GS) 陈述**：以『读博—移民—工作』为主线易被判非真实学生意图；需证明存款门槛约 AUD 29,710+。低预算申请者最易在此被拒或补料超时。
6. **Critical Technologies List / 外国干预指南**：AI、量子、国防相关课题的国际学生可能被限制接触敏感项目与经费。申请前须核实。
7. **CSC 回国服务期**：与 PR 目标冲突，违约追偿保证金与担保人责任。
8. **偏远地区邮编清单与州提名清单逐年修订**：入学时属偏远、毕业时被移出即丧失 5 分与 491 资格；190 要求提名州内居住 2 年、491 要求 3 年并满足 191 应税收入门槛。

## 4. 多跳执行路线图

**Hop 1（每周一 04:00）**：`arc_grants_registry` 拉 ARC API 增量（DP/LP/DE/FL/IC，year>=2024），产出 PI + grantee + FoR 码 + 经费额。
**Hop 2（每周二 05:00）**：`arc_pi_hdr_enrichment` 以 `join_keys=["grantee","investigator"]` 关联 Hop 1，抓取 `*.edu.au` HDR 项目页/个人页，核验：是否在招 international、stipend 是否 >= $34,315 pa、校区邮编是否在偏远地区清单、课题是否应用型（closely related 预判）。
**Hop 3（每周三 06:00）**：`rtp_allocation_registry` 抓 RTP 分配表与各校 HDR scholarship round 截止日期，计算性价比排序。
**Hop 4（每周四 07:00）**：`skillselect_state_nomination_monitor` 抓 SkillSelect 轮次 + 各州 190/491 配额与博士通道 + 偏远地区邮编清单修订。
**Hop 5（每周五 08:00）**：`acs_anzsco_policy_monitor` 抓 ACS 评估规则、ANZSCO review 进展、CSOL 变更。
**Policy Diff Loop**：任何 Hop 4/5 出现 `policy_change` 或 `material_diff` 即触发高权重告警，回灌 Hop 2 的筛选条件（如邮编清单变更 → 重算校区优先级；ANZSCO 新码 → 重算 closely related 判定）。
