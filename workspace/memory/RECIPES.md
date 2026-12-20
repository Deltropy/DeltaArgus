# RECIPES.md — 域名采集配方索引（Domain → L0a–L3）

| Domain | Active Tier | Downgrade Feasible | Required Headers / Notes | Cooldown Until | Last Verified |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `rest.arbeitsagentur.de` | `L0a` | `n/a` (already L0a) | `X-API-Key: jobboerse-jobsuche` | - | `2026-12-20` |
| `www2.daad.de` | `pending_probe` | `unknown` | 待 `TOPIC_CREATE` 首次 L3 抓包探路与 Detached Replay 验证 | - | - |
| `make-it-in-germany.com` | `L0a` | `n/a` | 页面去噪块级 Diff + Email Newsletter Inbound | - | `2026-12-20` |
| `www.arbeitnow.com` | `L0a` | `true` | LLM-generated L0a fetcher via deepseek-flash (attempt 3) | - | `2026-12-20` |
| `www.homeaffairs.gov.au` | `L2` | `n/a` | LLM-generated L2 fetcher via deepseek-flash (attempt 2) | - | `2026-12-20` |
| `www.flinders.edu.au` | `L2` | `n/a` | LLM-generated L2 fetcher via deepseek-flash (attempt 3) | - | `2026-12-20` |
| `dataportal.arc.gov.au` | `L0a` | `true` | LLM-generated L0a fetcher via deepseek-flash (attempt 1) | - | `2026-12-20` |
| `www.utas.edu.au` | `L2` | `n/a` | LLM-generated L2 fetcher via deepseek-flash (attempt 1) | - | `2026-12-20` |
| `www.ecfr.gov` | `L0b` | `true` | LLM-generated L0b fetcher via deepseek-flash (attempt 2) | - | `2026-12-20` |
| `clinicaltrials.gov` | `L0a` | `true` | LLM-generated L0a fetcher via deepseek-flash (attempt 1) | - | `2026-12-20` |
