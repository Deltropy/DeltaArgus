# 澳洲 CS 全奖博士 → 技术移民低成本路径 — 调研架构拆解

### 核心杠杆点

1. **顶会一作是「绕过双非」的主钥匙。** 澳洲 PhD 录取不是美式 committee 制，而是**导师制 (supervisor-driven)**：导师点头 + 学院 HDR 委员会核分即可。顶会一作直接补偿本科院校劣势，因此最高优先级不是投奖学金，而是**锁定有经费的在研导师 (ARC Discovery / DECRA / Future Fellowship / 产业联合项目)**——导师项目经费出的 PhD 名额（project-funded scholarship）竞争度远低于全校公开 RTP 轮次。

2. **「最低成本」= RTP Fees Offset + Stipend，而非单一全奖。** 澳洲官方资助结构是**两笔分开的**：学费豁免 (RTP Fees Offset / tuition waiver) 与生活津贴 (RTP Stipend / 校级 stipend)。很多失败案例是只拿到 stipend 却自付每年 3-5 万澳元学费。架构上必须把两个字段分开建模，否则筛选会失真。

3. **移民侧的隐藏加分：Specialist Education Qualification。** 澳洲技术移民打分表中，在澳完成 STEM/ICT 研究型硕士或博士可加 10 分（需核实当前细则与 2 学年要求），叠加 485 毕业生工签（博士时长最长）+ 偏远地区就读加分/州担保，是指数级优势。所有 topic 的输出最终要能回填到一张「打分表」上。

### 隐藏风险（务必显式监控）

- **CSC 国家公派与移民目标存在结构性冲突。** CSC 资助要求回国服务期 / 违约赔偿，若以拿 PR 为终局，公派可能是负资产；只能作为「无 stipend 时的兜底」，且需先确认是否可用「保证金 + 豁免」或改为自费+导师 stipend 组合。作为独立 Topic 监控，正是为了把这条风险显式化。
- **485 工签年龄与时长条款近年频繁修订**（年龄上限、学历对应时长均有调整）。这是典型的 `policy_change` 触发器场景，必须做 diff 监控而非静态快照。
- **ICT 职业在 189 独立技术移民中邀请分数长期偏高**，纯 189 路径不可依赖；必须并行监控 190/491 州担保职业清单（NSW/VIC/QLD/SA 各自独立清单，更新节奏不同）。
- **英语门槛被低估**：多数澳洲高校 PhD 入学要求 IELTS 6.5-7.0（单项 6.0-6.5），但奖学金竞争性评审常隐含更高；且部分学校对「非英语国家本科」不接受全英文授课豁免。
- **聚合站与中介页面污染数据**：澳洲奖学金信息被大量留学中介二次改写，截止日期常过期。所有 Topic 的 regression_guard 强制要求 url 落在 `.edu.au` / `.gov.au` 权威域。

### 建议执行轨道

- **T-0（本周）**：先跑 `au_cs_phd_vacancies` + `au_phd_funding_scholarships` 建立目标院校/导师池（建议 15-20 位导师），再跑 `au_uni_admissions_requirements` 逐校核对双非学历换算与英语门槛。
- **T-1（1-2 月）**：对导师池发 EOI / 套磁，同时对齐 `au_csc_funding_channel` 的年度窗口做兜底方案评估。
- **长期**：`au_skilled_migration_policy` 持续 diff，任何 SOL/打分表/485 条款变动即时预警，动态修正择校（偏远地区 vs 大城市）。
