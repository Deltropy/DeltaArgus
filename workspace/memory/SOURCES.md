# SOURCES.md — 信源画像与可信度账本

> **晋升规则（防静默漂移）**：单次异常仅记录于 `memory/runs/YYYY-MM-DD.md`；同一规律连续出现 >= 3 次或经沙盒验证后，才由 `Memory Curator` 晋升至此文件，并附带 `confidence` 与 `review_after`。

## 德国就业与移民领域（初始种子验证）

### `rest.arbeitsagentur.de` (德国联邦劳工局 BA Jobsuche)
- **等级**：`T1`（联邦官方一手源）
- **形态**：社区文档化 REST JSON API（`bundesAPI/jobsuche-api`），同时覆盖全职岗位与双元制 *Ausbildungsstellen*
- **必需请求头**：`X-API-Key: jobboerse-jobsuche`
- **详情规则**：`refnr` 需经 Base64 编码作为 `/pc/v4/jobdetails/{encoded}` 路径参数
- **置信度**：`verified` | **复核日期**：`2027-03-20`

### `www2.daad.de` (DAAD 国际项目库)
- **等级**：`T1`（德国学术交流中心官方源）
- **形态**：无公开官方 REST 文档，前端通过内部接口/动态模板加载；需 `Topic Engineer` 经 L3 抓包探路并执行 Detached Replay 验证是否可降维至 L0b
- **置信度**：`provisional` | **复核日期**：`2027-01-20`

### `ihk.de` / `ausbildung.nrw` (德国工商会双元制岗位)
- **等级**：`T1`（区域行业公会源）
- **形态**：各联邦州高度碎片化，无统一开放 API；优先由 BA Jobsuche API 覆盖全国基线，仅对特定州/细分岗位按需定向 L2/L3 采集
- **置信度**：`verified` | **复核日期**：`2027-03-20`

### `make-it-in-germany.com` / `bmi.bund.de` (德国联邦移民政策)
- **等级**：`T1`（联邦政策一手源）
- **形态**：`make-it-in-germany.com` 无公开 RSS（走页面块级去噪 Diff + Email Newsletter Inbound 唤醒）；`bmi.bund.de` 提供新闻 RSS
- **置信度**：`verified` | **复核日期**：`2027-03-20`
