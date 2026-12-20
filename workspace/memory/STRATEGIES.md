# STRATEGIES.md — 过程性调研方法论与护栏准则

> 本文件仅记录“怎么干活”的方法论与启发式经验，**严禁存放具体业务事实正文**（事实证据走 `data/streams/` 与外部 RAG）。

## 1. 采集探测阶梯准则
1. **先查 `RECIPES.md` 再动工具**：已有有效配方的域名直接走最优层级，避免重复探路。
2. **先 L0a 后 L0b 再 L2/L3**：优先检查 RSS、Native Markdown 协商、Next.js RSC Flight、HTML 内嵌 JSON；遇 TLS 拦截先切 `curl_cffi`（L0b）而非直接开浏览器。
3. **Fake-200 精准跳级**：命中 `captcha` 或 `login_redirect` 时直接跳过 L2（不浪费 Firecrawl 额度），交由 L3 本地 Profile 或 `SUSPEND` 等待人工授权。

## 2. L3 → L0 降维铁律
- 抓到 XHR JSON 并生成 L0 脚本后，必须在 `VERIFY` 中通过 **Detached Replay Check**（脱离浏览器上下文 + 清除瞬态 Cookie 重放）。
- 若接口强依赖前端动态加密签名或短周期 Turnstile Token，直接标记 `downgrade_feasible: false` 并写入 30 天冷静期，不反复派发优化工单。

## 3. 故障自愈准则
- 预算耗尽（`budget`）和瞬态网络抖动（`provider`）绝不触发 `TOPIC_HEAL`。
- `VERIFY` 阶段严禁 LLM 自评；必须通过确定性 AST 校验 + 沙盒 Dry-Run + Pydantic 契约锁与值域校验。
- 严禁为消除报错而将 `required_schema` 中的必填字段降级为 optional 或放宽非空率阈值。
