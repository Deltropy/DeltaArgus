# Project Architect — 4-Axis Divergence & Live Recon Dossier

## Domain Diagnosis

用户资产：大陆双非本科（学校声誉零加成、GPA/课程认证需自行背书）+ CS 顶会一作（这是澳洲 HDR 体系里最硬的通货，可直接撬动 supervisor-funded 名额与 RTP 竞争分）；核心约束：预算极低（必须全奖+免学费+生活费覆盖）、目标刚性（博士→PR，而非读书本身）；核心瓶颈：信息错配而非能力不足——公开渠道全是『八大门校 + 悉尼墨尔本 + 热门 AI 组』的拥挤赛道，而真正的低成本高转化入口（ARC 经费在研的导师、CRICOS 校区在偏远地区的院校、州政府博士提名通道、ARC 产业转化培训中心批量招生）从不以『招生广告』形式出现，只以经费台账、课程代码和提名配额的形式存在于官方登记簿。天真的搜索只会得到中介话术和 QS 排名列表，无法回答『哪个导师账上现在有钱、哪个州现在缺博士、哪个专业代码能过 ACS 职业评估』这三个决定成败的问题。

## Stage 1 Hypotheses

### 1. Upstream Primary Registries
- **ARC Grant / 经费台账（Australian Research Council Data Portal + Grants Search）**: 澳洲博士全奖 80% 来自导师在研 ARC Discovery Project / DECRA / Laureate / Industrial Transformation Research Hub（ARC 经费里可直接列支 PhD stipend 与 RTP 配套金）。经费记录先于招生、先于任何 HDR 广告出现；用经费反查『现在有钱、要招人』的 PI，比投一百封套磁信精准一个量级。 (domains: .gov.au, .edu.au)
- **教育与联邦拨款台账（Department of Education — RTP / Research Block Grants）**: Research Training Program (RTP) 是联邦直接给大学的整块拨款，规则要求各校公开名额与分配方式，但这套分配从未出现在任何『留学广告』里。查某校每年拿到多少 RTP 名额、其 HDR 奖学金公开的『给国际生多少席』，能直接算出性价比排序。 (domains: .gov.au, .edu.au)
- **内政部 Skills in Demand / SkillSelect 邀请轮次与州提名配额台账**: 决定移民成败的是配额和邀请轮次数据，不是分数计算器。SkillSelect 每轮邀请的职业代码与最低分数、各州每年公布的 190/491 配额与已用数（state nomination allocation），是判断『博士读完之后能不能落地』的唯一硬账本。 (domains: .gov.au)
- **CRICOS 课程注册登记库（课程代码/校区/学费/偏远地区标记）**: 是否为 CRICOS 注册课程、授课校区落在哪个邮编、是否为指定偏远地区，这些字段是 485 与 Australian Study Requirement 的法定前提，也是『偏远地区 +5 分』的判据。CRICOS 记录先于任何招生页给出可验证的校区与课程代码。 (domains: .gov.au)
- **大学 HDR 全奖轮次 + 州级博士加速通道登记页**: 真正给国际生免费读博的入口是各校 HDR scholarship round（每学期一次，截止时间早于入学半年以上）和州政府的『博士毕业生优先提名』指南。这些页面藏在 research.university.edu.au/hdr 与 state nomination 指南里，不在任何中介网站。 (domains: .edu.au, .gov.au)
- **职业评估机构台账（ACS 技能评估规则与 ANZSCO 代码匹配表）**: 整个移民链条的闸门在 ACS。ACS 对 2613 系列码标注的评估路径（Post Australian Study / 学历与工作经历比例）以及『研究主题与提名职业密切相关』判定，是先于签证申请、却最容易被忽略的上游规则。 (domains: .org.au, .gov.au)

### 2. Institutional Taxonomies
- **ANZSCO (2022) — 2613 系列 ICT 职业分类码与技能等级**: 移民路径只认代码不认『计算机』。261312 Developer Programmer / 261313 Software Engineer / 261111 ICT Business Analyst / 261112 Systems Analyst / 261399 Software and Applications Programmers nec 各自对应 ACS 评估组别、州提名清单、CSOL 状态与邀请分数门槛；投哪个码直接决定你能不能拿提名。
- **ARC Field of Research (FoR 2020) 46 系列代码 — 4602 AI / 4604 Cybersecurity / 4608 Human-Centred Computing / 4611 Machine Learning / 4606 Distributed Computing and Systems Software**: ARC 经费台账与大学 HDR 项目库都按 FoR 代码索引。用 FoR 码而非关键词检索，能精确命中真正有钱、有 PhD 名额的子领域，并自动避开纯理论／无经费的理论组。
- **ACSED / Field of Education (ASCED) 02 Information Technology 系列（0201 Computer Science, 0203 Information Systems, 0299）**: 课程和学位在教育部的 Field of Education 代码下被统计；『Specialist Education Qualification』加分（博士 STEM/ICT 方向 10 分）和 485『closely related』判定，都按 FoE 学科代码与 ANZSCO 码交叉比对。
- **签证子类代号体系（189 / 190 / 491 / 485 / 186 / 482 SID / 858 NILV / 191）**: 每条子类的年龄上限、居家年限、州提名约束、单身/配偶加分、税务年份要求都不同；用代号而不是『移民澳洲』检索，才能拿到官方资格审查表。
- **Designated Regional Area 邮编清单（Regional Postcode List）与州提名岗位清单**: 『偏远地区 +5 分』和 491 的适用性完全取决于授课校区邮编是否落在当期指定区域清单内；该清单会随政策修订变动，必须逐期核验。

### 3. Asymmetric Leverage & Proxy Signals
- Crowd: 所有中国读博申请者都往 Go8（ANU / UNSW / USYD / Melb / Monash）在悉尼、墨尔本的热门 AI 组投递，同一导师信箱每学期堆满数百封信，且这些城市一律不满足『偏远地区学习』加分。 -> **Edge**: 反向选校：把目标设在偏远地区的实力校 —— University of Tasmania、Charles Darwin University (NT)、Flinders/UniSA (SA 190/491 通道宽松)、University of Wollongong、Deakin、Newcastle、La Trobe、Swinburne、Federation、JCU。这些学校国际生 HDR 申源少、导师求你、RTP 命中率高，且授课校区落在指定偏远地区，毕业后可叠加 190/491 州提名与偏远地区 5 分，直接绕过 189 的 90 分天坑。
- Crowd: 逐校投『HDR scholarship round』式的通用竞争性奖学金，等截止日期，与全球申请人共同排队。 -> **Edge**: 导师经费捆绑型名额：先查 ARC 在研项目，锁定『账上有 Discovery Project / Laureate / ITTC 工业转化培训中心经费』的 PI，直接向该 PI 申请以项目课题立项的 PhD 位置（项目经费直接把 stipend + 学费 + OSHC 包死），并借该导师作为提名人为 858国家创新签证埋线。ARC ITTC / Hub 属于批量招生、行业共投，竞争者远少于通用奖学金。
- Crowd: 在 189 独立技术移民池里耗着，靠刷分和读 485 碰运气。 -> **Edge**: 州级博士定向通道：ACT 190 Doctorate stream、Victoria『high value qualifications』PhD 优先 ROI、Western Australia 州提名博士通道、NSW 190 PhD priority，条件远低于 189 分数门槛，部分不要求工作 offer。这条路必须从选校时就把校区所在的州一起定死，属于选择性基础设施，事后不能改。
- Crowd: 把预算押在『先自费读点什么的，再找机会』或中介推荐的『保录项目』。 -> **Edge**: 低成本替代通道：CSIRO / Data61 博士联合培养（学费由院校覆盖、项目给 stipend，竞争少）、SmartSat / CRC 行业博士、以及 China Scholarship Council (CSC) 与澳校联合资助（但须实证其回国服务义务与 PR 目标是否冲突，见风险字段）。另外可考虑『先做 Research Assistant/Research Fellow 12 个月再转 PhD 或雇主提名 482/186』，用人在境内的合理身份替代学生签证的高门槛资金证明。

### 4. Adversarial Disqualifiers
- `age_at_invitation_under_45_and_points_band`: 通用技术移民（189/190/491）的年龄硬上限：获邀时须未满 45 周岁。博士 3.5–4 年 + 可能的前置研究衔接，若入学时年龄偏大，会一步失去全部自立移民路径；另外年龄分档（32 岁 30 分 → 33 岁起 25 分）会决定需不需要州提名兜底。
- `phd_topic_occupation_closely_related_assessment`: 『博士课题必须与提名 ANZSCO 职业密切相关』：如果博研方向是纯理论／数学／非应用类 CS（如计算复杂性、形式化方法），ACS 和州政府可能判定与 2613 系列 ICT 职业非 closely related，导致技能评估被拒或被拒提。这是最隐蔽、最致命的一个陷阱。
- `acs_post_australian_study_experience_or_py`: ACS 技能评估的『Post Australian Study』路径通常要求毕业后 1 年相关工作经验，或以 Professional Year（PY）替代。读博期间的研究工作／助教是否被计为『相关工作经验』存在判定风险，很多人博士毕业才发现评估不过。
- `485_single_use_6month_window_cricos_eligible`: 485 毕业生临时签证：一人一生仅可用一次、须在完成课程后 6 个月内申请、课程须 CRICOS 注册且满足 2 个学年在澳学习（含网课比例限制）。若此前已用过 485，或攻博课程非 CRICOS 注册 / 校区在境外，将直接失去这条过渡通道。
- `genuine_student_statement_consistency_and_financial_capacity`: 学生签证 Genuine Student (GS) 陈述与真实意图冲突：申请人若以『读博—移民—工作』为主线表述，易被判定非真实学生意图；同时需证明存款门槛约 AUD 29,710+ 与新收入基准，低预算申请者最容易在这里被拒或补料超时。
- `critical_technology_research_restriction`: 关键技术与国防研究限制：澳大利亚已发布《Critical Technologies List》与《大学部门防外国干预指南》，涉及 AI、量子、国防相关课题的国际学生可能被限制接触敏感项目、项目经费与某些国防合作组。申请前若无核实，入学后可能被迫改题或失去资助。
- `csc_return_service_obligation_conflict`: CSC（国家公派）资助协议的回国服务／履约义务与『在澳转 PR』目标直接冲突；且 CSC 名额与澳校 stipend 配套规则每年变动，事后违约可能被追偿保证金与担保人责任。
- `designated_regional_postcode_currency_and_state_residency_bond`: 指定偏远地区邮编清单与州提名清单逐年修订；授课校区在入学时属偏远地区、毕业时被移出清单即丧失 5 分与 491 资格。同时 190 要求提名州内居住 2 年、491 要求 3 年居住并满足 191 的应税收入门槛，均有法律约束。

## Stage 2 Live L1 Recon Evidence

### [upstream_registry] Query: site:dataportal.arc.gov.au grants search Discovery Project 2024 Computer Science
- URL: https://www.deakin.edu.au/research/research-news-and-publications/articles/$5.5m-for-deakin-research-in-2024-arc-discovery-project-grant-round
  Title: $5.5m for Deakin Research in 2024 ARC Discovery Project grant round | Deakin
  Snippet: # $5.5m for Deakin Research in 2024 ARC Discovery Project grant round ## The successful Deakin-led Discovery Projects are: Digital Death and Immortality A legacy of today’s digitally driven world is the increasing number of ‘digital remains’ a person leaves behind after they die,
- URL: https://www.grants.gov.au/Fo/DownloadDocument/7a87a152-2f9f-4750-b4b0-4e89b57eab9f?docType=Fo&fileName=Discovery+Projects+Grant+Guidelines+2024+edition.pdf&location=s3Restricted
  Title: https://www.grants.gov.au/Fo/DownloadDocument/7a87a152-2f9f-4750-b4b0-4e89b57eab9f?docType=Fo&fileName=Discovery+Projects+Grant+Guidelines+2
  Snippet: &gt; stream x\\s6~&lt;(^zcemؒ+i.&gt;V(@9Wcاc4}둸\\Mc5p8Uo=Ђ\\DZQsbOufGbGZ)vHx \[#olV]f/JH~EQN-PTR R1GT?͛e&\[ѩ̷nq:R  sYEi &@HGf&up\ή ?O&gt;^ś\_âe\d\u&#]D2IlIϴ\_^??W\[0-kzhRQ 8~'T-SƓ 5aią:Gta5b9lP @aqZ.np3fٛr7re~]V6#{gj n P' | [...] c&(\_Vx &k
- URL: https://www.sydney.edu.au/engineering/news-and-events/news/2024.html
  Title: 2024 - Engineering
  Snippet: # 2024 ## Articles ### Why computer science is driving the future of work Future-proofing your career is no easy task but studying computer science can broaden your skills beyond the traditional career. 29 November 2024 ### Engineering researchers lead on $13 million in ARC Disco
- URL: https://www.grants.gov.au/Fo/Show?FoUuid=7a87a152-2f9f-4750-b4b0-4e89b57eab9f
  Title: Forecast Opportunity View - DProgDP2024: GrantConnect
  Snippet: # Forecast Opportunity View - DProgDP2024 Discovery Program Grant Guidelines (2024 edition): Discovery Projects Contact Details Director – Grant Opportunities Phone: (02) 6287 6600 Email Address: arc-ncgp@arc.gov.au You must be a logged in GrantConnect registered user to watch a 
### [upstream_registry] Query: site:education.gov.au Research Training Program allocation by higher education provider
- URL: https://www.education.gov.au/download/10396/calculation-research-training-program-allocations/43271/document/pdf
  Title: Calculation of Research Training Program allocations
  Snippet: # allocations ## for the 2024 to 2026 grant years Calculation of Research Training Program allocations | 3 ## Overview For the 2024 to 2026 grant years, funding for the Research Training Program (RTP) is allocated to eligible Higher Education Providers (HEPs) based on their relat
- URL: https://www.education.gov.au/research-block-grants/calculating-research-block-grants
  Title: Calculating research block grants - Department of Education, Australian Government
  Snippet: # Research Support Program A detailed guide to calculating the RSP is available. ## Research Training Program The Research Training Program (RTP) allocates funding to HEPs based on their share of competitive grant income (25%), engagement income (25%) and weighted HDR student com
- URL: https://www.education.gov.au/research-block-grants/research-training-program#mobile-hub-nav-sub--menu-link-content0284876d-ad92-4253-bcd2-c6a773f77486
  Title: Research Training Program - Department of Education, Australian Government
  Snippet: Department of Education Search Menu 1. Research Block Grants 2. Research Training Program Listen # Research Training Program ## On this page: ## Research Training Program (RTP) scholarship applications If you are a prospective higher degree by research (HDR) student interested in
- URL: https://www.education.gov.au/download/3599/2017-higher-education-research-data-collection-specifications/18452/document/pdf
  Title: 2017 Higher Education Research
  Snippet: # 1.3 Use of funding The department does not intend that HEPs use the HERDC as the basis for their internal systems for allocating their research and research training funding. HEPs should develop their own internal allocation mechanisms. Eligible higher education providers are t
### [upstream_registry] Query: site:immi.homeaffairs.gov.au SkillSelect invitation rounds 2024 2025 points score occupation
- URL: https://www.homeaffairs.gov.au/foi/files/2025/fa-251000198-document-released.PDF
  Title: Reform of SkillSelect for Skilled Independent visa (subclass 189) and Skilled Work Regional (Provisional) visa (subclass 491) invitation rou
  Snippet: a. The policy lead will undertake an annual review of priorities in relation to Migration Program planning levels, and will seek policy authority for the approach to invitation rounds each program year. b. The composition of invitation rounds for the year will be calibrated in re
- URL: https://www.homeaffairs.gov.au/foi/files/2023/fa-221101050-document-released.PDF
  Title: Documents relating to SkillSelect invitation rounds, with regard to offshore expressions of interest, which occupations are likely to be inv
  Snippet: # Minute ## OFFICIAL ### Issues - In some cases, candidates are unable to accept invitations due to English and/or skills assessments having expired by the time of invitation. There are also various instances of candidates lodging multiple EOIs in an effort to maximise their chan
- URL: https://www.homeaffairs.gov.au/foi/files/2025/fa-251100658-document-released.PDF
  Title: https://www.homeaffairs.gov.au/foi/files/2025/fa-251100658-document-released.PDF
  Snippet: The platform where Expressions of Interest (EOls) are submitted, SkillSelect, ranks applicants on their points test score. This ranking is used to guide who the Department issues an invitation to apply for a subclass 189 visa, and the Skilled Work Regional (Provisional) (Family S
- URL: https://immi.homeaffairs.gov.au/visas/working-in-australia/skillselect/rounds
  Title: Rounds
  Snippet: Invitation rounds will be run by the Department of Home Affairs periodically during the program year for: Not everyone who submits an Expression of Interest (EOI) through SkillSelect will receive an invitation to apply for a visa. The number of invitations and occupations in each
### [taxonomy] Query: site:abs.gov.au ANZSCO 2022 2613 computer network and systems engineers classification
- URL: https://www.abs.gov.au/ausstats/abs@.nsf/0/724C51F3A6BEB82BCA2571E2008354AC?opendocument=
  Title: 1220.0 - ANZSCO - Australian and New Zealand Standard Classification of Occupations, First Edition, 2006
  Snippet: Summary Downloads Explanatory Notes Related Information Past Releases | | | --- | | Main Features Contents Search ANZSCO Titles | Contents >> Major Group 2 Professionals >> SUB-MAJOR GROUP 26 ICT Professionals >> MINOR GROUP 263 ICT Network and Support Professionals >> UNIT GROUP
- URL: https://consult.abs.gov.au/standards-and-classifications/anzsco-comprehensive-review-round-1/results/computersystemdesignandrelatedservices-preliminaryproposedchanges.pdf
  Title: ANZSCO [Preliminary] Proposed Changes
  Snippet: # Occupations in the Computer system design and related services focus area include: 262117 Cyber Security Architect....................................................................................................31 262118 Cyber Security Operations Coordinator.................
- URL: https://www.abs.gov.au/ausstats/abs@.nsf/0/45412341F40A4422CA2575DF002DA6D2?opendocument=
  Title: 1220.0 - ANZSCO - Australian and New Zealand Standard Classification of Occupations, First Edition, Revision 1
  Snippet: COMPUTER NETWORK PROFESSIONALS research, analyse and recommend strategies for network architecture and development, implement, manage, maintain and configure network hardware and software, and monitor and optimise performance, and troubleshoot and provide user support. Indicative
- URL: https://www.abs.gov.au/statistics/classifications/anzsco-australian-and-new-zealand-standard-classification-occupations/2021/browse-classification/2/26/263/2631
  Title: Unit Group 2631 Computer Network Professionals | Australian Bureau of Statistics
  Snippet: # Sections Group Unit Group # 2631 Computer Network Professionals This is not the latest release View the latest release ANZSCO - Australian and New Zealand Standard Classification of Occupations #### APA Copy Detail Cite ### Citation Close Print - Print current pageOpens in new 
### [taxonomy] Query: site:arc.gov.au "Field of Research" 2020 46 Information and Computing Sciences code list
- URL: https://dataportal.arc.gov.au/ERA/GenderWorkforceReport/2018
  Title: Gender and the Research Workforce | Home
  Snippet: by Two-Digit Fields of Research Code SECTION 3: Gender and Staffing Profile by Two-Digit Fields of Research Code back 01 Mathematical Sciences 02 Physical Sciences 03 Chemical Sciences 04 Earth Sciences 05 Environmental Sciences 06 Biological Sciences 07 Agricultural and Veterina
- URL: https://dataportal.arc.gov.au/EI/API/impact-studies
  Title: https://dataportal.arc.gov.au/EI/API/impact-studies
  Snippet: and Computing Sciences"},"field-of-research":[{"is-primary":true,"code":"08","name":"Information and Computing Sciences"},{"is-primary":false,"code":"11","name":"Medical and Health Sciences"}],"keywords":["MMEx","e-Health","medical","aboriginal health","indigenous","rural health"
- URL: https://dataportal.arc.gov.au/era/nationalreport/2018/pages/abbreviations_glossary_appendices/appendix-2anzsrc-fields-of-research-for-codes-and-recs
  Title: Appendix 2—ANZSRC Fields of Research (FoR) Codes and RECs
  Snippet: # State of Australian University Research 2018-19 ## Appendix 2—ANZSRC Fields of Research (FoR) Codes and RECs * Print * Email * Email * Twitter View FoR ## Contents * HomeCEO’s ForewordGuide to the ReportReport Information * ﻿ INTRODUCTION [...] - 0701 Agriculture, Land and Farm
- URL: https://dataportal.arc.gov.au/EI/Web/Impact/Help
  Title: Impact Studies Search Help - Impact Data Portal
  Snippet: # Using Search The following are the supported expression filters with examples... | Expression Filter | Description | | --- | --- | | ``` institution-name ``` | Filters results by institution full name. ``` => institution-name="victoria university" ``` | | ``` institution-short-
### [asymmetric_proxy] Query: site:utas.edu.au research higher degree scholarship international computer science
- URL: https://www.utas.edu.au/research/degrees/available-projects?id=12201
  Title: Available projects for research degrees | University of Tasmania - Designing Human-Centred Digital Agents for Adaptive and Dialogic Feedback
  Snippet: # Degree type PhD ### Closing date 1 October 2026 ### Location Hobart ### Student type Domestic and International ### Scholarship $34,315 pa ## About the research project By combining human-centred interaction through a system with privacy-preserving and secure system architectur
- URL: https://www.utas.edu.au/research/degrees/available-projects?id=12103
  Title: Available projects for research degrees | University of Tasmania - AI Literacy Checkpoints for Safe and Trustworthy AI-Supported Learning
  Snippet: # Degree type PhD and Master by Research ### Closing date 1 March 2027 ### Location Hobart ### Student type Domestic and International ### Scholarship $34,315 pa ## About the research project Generative artificial intelligence (GenAI) tools such as ChatGPT, Gemini, and Llama-base
- URL: https://www.utas.edu.au/research/degrees/available-projects?id=12427
  Title: Available projects for research degrees | University of Tasmania - Subglacial Variability of Antarctic Glacier Systems Investigated Using Ra
  Snippet: # About the research project ## Eligibility - Applicants must hold, or have a confirmed pending award of, a University degree in one of the following areas: computer science, applied mathematics, statistics, geophysics, physics, engineering, or a qualification equivalent to those
- URL: https://www.utas.edu.au/research/degrees/available-projects?id=12287
  Title: Available projects for research degrees | University of Tasmania - Phenomenology, Technology and Human Flourishing in the Age of AI
  Snippet: Applications for this project are under assessment. Please contact the Primary Supervisor if you are interested in this project. ### Degree type PhD ### Closed Under Assessment ### Location Hobart ### Student type International ### Scholarship $34,315 pa ## About the research pro
### [asymmetric_proxy] Query: site:dataportal.arc.gov.au LP OR DP "PhD" stipend Industrial Transformation Training Centre computer science
- URL: https://dataportal.arc.gov.au/NCGP/Web/Grant/Grant/IC210100021
  Title: Grant - Grants Data Portal
  Snippet: # Grant IC210100021 — University of Wollongong ARC Training Centre in Energy Technologies for Future Grids. The proposed Future Grids Training Centre will advance Australia’s transition to a clean energy future. It will address the complex and challenging issues currently limitin
- URL: https://dataportal.arc.gov.au/NCGP/Web/Grant/Grant/IC250100025
  Title: Grant - Grants Data Portal
  Snippet: # Grant The Climate-Resilient Water Industry Transformation Training Centre aims to transition Australian systems towards adaptive, reliable, low-emissions water. To achieve this, new collaborations and transformations in governance are needed to mainstream efficiency and recycli
- URL: https://dataportal.arc.gov.au/RGS/API/grants
  Title: https://dataportal.arc.gov.au/RGS/API/grants
  Snippet: Sproule; Ms Helen Smith; Prof Saskia Goes; Prof Benjamin Mills; Dr Huaiyu Yuan; Dr David Kelsey; Dr Carmen Krapf; Ms Ho Sonia Yeung; Mr David Purdy; Dr Vladimir Lisitsin; Dr Timothy Rawling; Dr Timothy Jones; Mr Satyam Pratap Singh; Dr Hooshang Asadi Haroni","grant-priorities":\[
- URL: https://dataportal.arc.gov.au/RGS/API/grants?investigator=Falk%2C+Catherine&from=2000&to=2004
  Title: https://dataportal.arc.gov.au/RGS/API/grants?investigator=Falk%2C+Catherine&from=2000&to=2004
  Snippet: Parisa Yadranjee Aghdam","grant-priorities":[]},"links":{"self":" Projects","funding-commencement-year":2026,"scheme-information":{"scheme-code":"LP ","program":"Linkage","submission-year":2025,"round-number":1,"scheme-round":"LP25 Round 1"},"grantee":"The University of Melbourne
### [disqualifier] Query: site:immi.homeaffairs.gov.au points table age 25 to 32 30 points 33 to 39
- URL: https://immi.homeaffairs.gov.au/visas/getting-a-visa/visa-listing/business-innovation-and-investment-188/points-table
  Title: Points table for Business Innovation and Investment (Provisional) visa (subclass 188)
  Snippet: Home Affairs Portfolio # Points table for Business Innovation and Investment (Provisional) visa (subclass 188) Page Content ​Points criteria are assessed at the time of invitation. You will only be awarded one set of points under each factor. For example, if you have an English l
- URL: https://immi.homeaffairs.gov.au/settlement-services-subsite/files/settlement-database-data-dictionary.pdf
  Title: [PDF] Settlement Database Data Dictionary - Department of Home Affairs
  Snippet: in Australia. Age on Arrival is calculated from the data collected from settlers about their date of birth, which is recorded by the Department of Home Affairs on a mandatory basis, and their recorded Arrival Date in the SDB. Reports generated using the Age on Arrival feature wil
- URL: https://immi.homeaffairs.gov.au/visas/getting-a-visa/visa-listing/skilled-regional-provisional-489/points-table
  Title: Points table for the Skilled Regional (Provisional) visa (subclass 489)
  Snippet: Right click on translated text to report Menu Menu Home Affairs Portfolio Immigration and citizenship pop-up content starts Back Search Popular searches Your previous searches pop-up content ends ImmiAccount Visa Entitlement Verification Online (VEVO) My Tourist Refund Scheme (TR
- URL: https://immi.homeaffairs.gov.au/supporting/Pages/Work/491-points-table.aspx
  Title: Points table for Skilled Work Regional (Provisional) visa (subclass 491)
  Snippet: &lt;iframe src=" height="0" width="0" style="display:none;visibility:hidden"&gt;&lt;/iframe&gt; Skip to navigation Skip to main content Loading Select language English You have entered feedback mode. [...] Right click on translated text to report Menu Menu Home Affairs Portfolio 
### [disqualifier] Query: site:acs.org.au skills assessment guideline closely related qualification
- URL: https://acs.org.au/msa/assessment-pathway/general-skills.html
  Title: ACS - General Skills Assessment Pathway
  Snippet: Check if you qualify for a General Skills assessment before gathering your documents. | AQF\-comparable qualification | IT content | Relevance to nominated occupation and ANZSCO code | Relevant IT work experience required\\ | |---|---|---|---| | Bachelor’s degree or higher | IT M
- URL: https://www.acs.org.au/content/dam/acs/msa/documents/Skills-Assessment-Guidelines-for-Applicants-2024-v2.pdf
  Title: https://www.acs.org.au/content/dam/acs/msa/documents/Skills-Assessment-Guidelines-for-Applicants-2024-v2.pdf
  Snippet: Please use the skills assessment email to contact the skills assessment team assessment@acs.org.au. To learn more about how ACS intend to use and protect your personal information, please refer to the ACS Privacy. Pathway 3 - General Skills Assessment General skills assessment is
- URL: https://www.acs.org.au/migration-skills-assessment
  Title: ACS Migration Skills Assessment
  Snippet: The ACS Migration Skills Assessment will review your personal identification documents and then assess if your educational qualifications and/or work experience are at a professional ICT level and closely related to the nominated occupation (ANZSCO) for migration purposes. [...] 
- URL: https://acs.org.au/msa.html
  Title: ACS Migration Skills Assessment
  Snippet: An ACS Assessor will review which ICT units are considered closely related to your nominated occupation. Once your qualification(s) have been assessed as outlined above, the assessor will then determine the amount of relevant work experience required to meet the suitability crite
### [entity_portal] Query: site:*.edu.au research.hdr "Higher Degree by Research" scholarship application how to apply international computer science
- URL: https://www.unisc.edu.au/research/research-students/applying-for-an-hdr/how-to-apply-for-a-hdr-program
  Title: How to apply for a HDR program | UniSC | University of the Sunshine Coast, Queensland, Australia
  Snippet: # How to apply for a HDR program ## How to apply 4. Review the Intellectual property - Academic Policy and Intellectual Property: Student IP – Procedures to understand that the University owns IP created by Higher Degree by Research (HDR) students during their studies as a condit
- URL: https://outstanding-researchers.cdu.edu.au/how-to-apply
  Title: How to apply - Outstanding Researchers
  Snippet: # HDR Program & Scholarship Eligibility and how to apply HDR competitive scholarship opportunities are open to PhD applicants commencing in 2026 & 2027. ## How to apply ### Step 1 – Do I meet the HDR Program Eligibility Criteria To be eligible to start a Higher Degree by Research
- URL: https://www.flinders.edu.au/content/dam/documents/study/international/hdr-application-dates-international.pdf
  Title: Higher Degrees by Research Course application dates-International
  Snippet: # Higher Degrees by Research Course application dates-International Applicants for 2027 <u>Higher Degree by Research Annual Scholarship Round-International</u> must FIRST submit an online HDR course/admission application, NEXT an online scholarship application. Your Student ID wi
- URL: http://www.menzies.edu.au/page/Education_and_Training/Higher_Degrees_by_Research_HDR/How_to_apply
  Title: Study a Higher Degree by Research (HDR) | Charles Darwin University
  Snippet: # Study a Higher Degree by Research (HDR) ## How to apply - International Students A minimum IELTS (Academic) score of 6.5 with no band less than 6.0, or an equivalent English proficiency test result is required for entry into a Higher Degree by Research at CDU. However, please r
