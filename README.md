<p align="center">
  <img src="docs/assets/argus-cover.png" alt="Argus — Adaptive Research Acquisition & Orchestration Engine" width="100%" />
</p>

<h1 align="center">Argus</h1>

<p align="center">
  <strong>Adaptive Research Acquisition &amp; Orchestration Engine</strong>
</p>

<p align="center">
  <strong>English</strong> · <a href="README.zh-CN.md">简体中文</a>
</p>

<p align="center">
  <img src="https://img.shields.io/badge/Python-3.12%2B-3776AB?style=flat-square&logo=python&logoColor=white" alt="Python 3.12+" />
  <img src="https://img.shields.io/badge/Pydantic-v2-E92063?style=flat-square&logo=pydantic&logoColor=white" alt="Pydantic v2" />
  <img src="https://img.shields.io/badge/SQLite-WAL%20Outbox-003B57?style=flat-square&logo=sqlite&logoColor=white" alt="SQLite WAL" />
  <img src="https://img.shields.io/badge/asyncio-Local--First-4B8BBE?style=flat-square" alt="asyncio" />
  <img src="https://img.shields.io/badge/uv-Package%20Manager-DE5FE9?style=flat-square" alt="uv" />
  <img src="https://img.shields.io/badge/TLS-curl__cffi%20JA4-0EA5E9?style=flat-square" alt="curl_cffi" />
  <img src="https://img.shields.io/badge/mypy-strict-2A6DB2?style=flat-square" alt="mypy strict" />
  <img src="https://img.shields.io/badge/ruff-checked-D7FF64?style=flat-square&logo=ruff&logoColor=111" alt="ruff" />
  <img src="https://img.shields.io/badge/Event%20Stream-V1%2FV2%20Dual--Read-F59E0B?style=flat-square" alt="V1/V2 Event Stream" />
</p>

---

## Overview

**Argus** is a general-purpose **adaptive research acquisition and orchestration engine** designed to deliver **verifiable, traceable, deterministic** observation streams while remaining cleanly decoupled from downstream knowledge graphs / RAG (World) and quantitative decision engines (Decision):

- **Argus owns**: goal decomposition and source reconnaissance, L0a–L3 adaptive acquisition and tier downgrading, isolated subprocess execution, raw artifact retention and field-level provenance, transactional outbox delivery, and source governance.
- **Downstream World / Decision own**: cross-source entity resolution, temporal reasoning, conflict arbitration, world-state reconstruction, and Value-of-Information (VoI) backfill requests.

> See [ROADMAP.md](ROADMAP.md) for the outbound contract evolution and acceptance checklist, and [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) / [docs/ECOSYSTEM_CONTRACTS.md](docs/ECOSYSTEM_CONTRACTS.md) for full architecture specs and ecosystem contracts.

---

## Architecture & Core Flows

### 1. Dual-Loop Engine & Ecosystem Closed Loop

```mermaid
flowchart TB
    subgraph Triggers["Hybrid Triggers & Event Bus"]
        CRON["Cron Scheduler (argus daemon)"]
        SIGNAL["External Signals Webhook / CLI\n(DeltaWorld Gaps / DeltaCassandra VoI)"]
    end

    subgraph FastLoop["Fast Loop: Deterministic Executor (Zero LLM Cost)"]
        SANDBOX["Isolated Subprocess Sandbox\n(AST Guard / Secret-Free Env / 30s Timeout)"]
        ROUTE["L0a-L3 Acquisition Router\n(SQLite 304 Cache + Per-Hop SSRF Guard)"]
        GROUND["Canonical Diff + Artifact Store\n(JSON Pointer Provenance / Verbatim Claims)"]
        HEALTH["90-Day Rhythm Monitor & 5-Class Triage"]
    end

    subgraph SlowLoop["Slow Loop: Meta-Agent Maintainers (Ticket-Driven)"]
        PA["ProjectArchitect\n(Diverge -> Recon -> Topology Converge)"]
        TE["TopicEngineer 7-State FSM\n(DIAGNOSE -> PROBE -> PATCH -> VERIFY -> COMMIT)"]
        GOV["Governance Guards\n(RECIPES / Gap Dedup & Budget / Paid Receipts)"]
    end

    subgraph Storage["Dual-Domain Persistence & Outbound Contract"]
        WS["workspace/ (Git-Backed)\ntopics / projects / registry / memory"]
        OUTBOX["SQLite WAL Outbox + ArtifactStore\n(Atomic Index & Scoped Raw Artifacts)"]
        STREAM["data/streams/*.jsonl\n(Append-Only V2 Snapshots + Run Receipts)"]
        DOWNSTREAM["Downstream World / Decision Systems"]
    end

    CRON --> SANDBOX
    SIGNAL --> GOV
    SIGNAL --> SANDBOX
    SANDBOX --> ROUTE --> GROUND --> OUTBOX --> STREAM --> DOWNSTREAM
    ROUTE --> HEALTH
    HEALTH -- "Dispatch TOPIC_HEAL" --> TE
    PA -- "Dispatch TOPIC_CREATE / EXTEND" --> TE
    GOV <--> TE
    TE -- "Sandbox VERIFY + Atomic Git Commit" --> WS
    WS --> SANDBOX
    DOWNSTREAM -. "Knowledge-Gap / VoI Backfill" .-> SIGNAL
```

### 2. L0a–L3 Adaptive Escalation & Periodic Downgrade Flow

```mermaid
flowchart LR
    START["DIAGNOSE\nRead RECIPES.md Domain Recipe"] --> L0A["L0a: httpx\nREST / RSS / Markdown / RSC"]
    L0A -- "ok" --> VERIFY["VERIFY\nSubprocess Detached Replay + Contract Lock"]
    L0A -- "WAF / 403 / 429" --> L0B["L0b: curl_cffi\nChrome/Safari JA4 TLS Impersonation"]
    L0B -- "ok" --> VERIFY
    L0A -- "SPA Shell" --> L2["L2: Firecrawl <-> Jina\nCapability Registry Dynamic Routing"]
    L0B -- "Blocked" --> L2
    L2 -- "ok" --> VERIFY
    L0A -- "CAPTCHA / Login Wall\n(Skip L2 to Save Credits)" --> L3["L3: Patchright CDP\nXHR Sniff / Human Checkpoint"]
    L2 -- "Heavy Anti-Bot" --> L3
    L3 -- "Captured XHR -> Downgrade" --> VERIFY
    VERIFY -- "Passed" --> COMMIT["COMMIT\nAtomic Commit & Update RECIPES.md"]
    VERIFY -- "Detached Replay Failed\n(Ephemeral Tokens/Signatures)" --> COOLDOWN["Record in RECIPES.md\n30-Day Downgrade Cooldown"]
    COMMIT -. "Periodic argus downgrade-scan" .-> L0A
```

---

## Key Capabilities

| Area | Highlights |
| :--- | :--- |
| **3-Stage Reconnaissance (`ProjectArchitect`)** | Decomposes broad research goals via 4-axis divergence (upstream registries, institutional codes, asymmetric leverage, adversarial disqualifiers), live L1 search + Open-API probing, and causal 2-hop topology convergence into Git-versioned `Project`, `Topic`, `STRATEGY.md`, and `RECON.md`. |
| **Adaptive L0a–L3 Routing** | Combines `httpx` (L0a), `curl_cffi` TLS impersonation (L0b), multi-engine `SearchRouter` (L1: Tavily, Exa Keyless, AIHOT JSON API, SocialData X), Firecrawl ↔ Jina Reader failover (L2), and `Patchright` XHR sniffing (L3), dynamically ranked by `CapabilityRegistry` EMA health, coverage, cost, and latency. |
| **Dual-Loop + Subprocess Sandbox** | Fast loop runs `fetcher.py` inside a secret-free isolated subprocess with a hard 30s timeout, memory guardrails, and persistent SQLite HTTP 304 caching. Slow loop runs `TopicEngineer`'s 7-state FSM with per-topic serial Actor locks, AST guardrails, anti-hardcoding gates, and atomic Git rollback. |
| **V2 Identity & Transactional Outbox (A1)** | Versioned `identity_fields` scoped to `(producer, topic, source)` with non-overwriting `provisional` identities when keys are absent; atomic SQLite `snapshot_index` + `stream_outbox` commits with retryable JSONL flushing; A→B→A 3-revision chains; shared-key 2-hop reads; cursor recovery, tail half-line handling, bad-line quarantine, gap redelivery, and `event_id` conflict alarms. |
| **Verifiable Artifacts & 4-State Semantics (A2)** | Content-addressed `ArtifactStore` enforces `access_scope` (`public` / `internal` / `restricted`), retention policies (`no_store_license` with explicit `unverifiable_reason`), and strips sensitive headers. Binds fields via JSON Pointers / text spans, separates `grounded_in="raw_artifact"` vs `"derived_payload"`, and distinguishes `present`, `explicit_false`, `not_provided`, `parse_failed`, `explicitly_cleared`, `404`, and `fetch_failed` without fabricating world deletions. |
| **Source Governance & Targeted Backfill (A3)** | `SourceRegistry` tracks publishers, reprint chains (deduplicated so syndicated chains count as one independent source), and explicit `unknown` tiers. `argus daemon` runs per-topic Cron schedules plus a local async webhook server, while `GapGovernanceGuard` enforces dedup, cooldown, attempt caps, and cumulative budgets for `requester.kind="delta_world"`. |

---

## Acquisition Tiers (L0a–L3)

| Tier | Execution Stack | Best Fit | Cost |
| :--- | :--- | :--- | :--- |
| **L0a** | `httpx` + `feedparser` + Native Markdown + Next.js RSC | Public REST APIs, RSS feeds, docs portals, static SSR | Free |
| **L0b** | `curl_cffi` (Chrome/Safari JA3/JA4 TLS) + `BeautifulSoup` | TLS-fingerprinted sites, reverse-engineered XHR JSON APIs | Free |
| **L1** | `SearchRouter` (Tavily / Exa Keyless / AIHOT / SocialData X) | Broad discovery, dead-URL replacement, cross-site leads | Free / Low |
| **L2** | Firecrawl ↔ Jina Reader (adaptive `CapabilityRegistry` order) | Client-rendered SPAs, complex pages to Markdown | Low–Med |
| **L3** | Local persistent Chrome CDP + `Patchright` XHR + human resume | Login walls, SSO cookies, CAPTCHA & cold-start XHR capture | High (on-demand) |

---

## Repository Structure

```text
Argus/
├── ROADMAP.md                        # A1/A2/A3 outbound contract roadmap & acceptance checklist
├── docs/
│   ├── ARCHITECTURE.md               # Core engineering spec & ADRs
│   ├── ECOSYSTEM_CONTRACTS.md        # Argus <-> World <-> Decision boundary contracts
│   ├── assets/argus-cover.png        # Project cover concept art
│   └── schemas/                      # V1/V2 JSON Schemas & sanitized event samples
├── engine/                           # [Core engine — read-only to agents]
│   └── argus/
│       ├── contracts.py              # Pydantic v2 contracts (V1/V2, ExternalSignal, ArtifactRef, etc.)
│       ├── cli.py                    # Unified CLI entrypoint
│       ├── ranking.py                # Time-decayed heat, authority ranking & reprint-chain dedup
│       ├── fast_loop/                # Runner, diff/claim/provenance, event bus, daemon, downgrade-scan, health
│       ├── slow_loop/                # ProjectArchitect, TopicEngineer, Actor mailbox, gap governance, memory curator
│       ├── providers/                # OpenAI-compat LLM, Tavily, Exa, Firecrawl, Jina, SocialData, AIHOT
│       ├── routing/                  # Guarded HTTP (httpx/curl_cffi), Fake-200, SSRF, RECIPES, capability & source registries
│       ├── sandbox/                  # AST guard, subprocess sandbox (worker/subprocess_runner), schema verifier, Git ops
│       ├── storage/                  # SQLite WAL, outbox, recovery stream reader, artifact store, HTTP 304 cache, receipts
│       └── eval/                     # ArgusBench dual-denominator & V2 delivery/provenance audit
├── workspace/                        # [Git-versioned self-maintained workspace]
│   ├── registry/                     # capabilities.yaml (EMA health) & sources.yaml (publisher/reprint/tier)
│   ├── memory/                       # OpenClaw procedural memory (RECIPES / SOURCES / STRATEGIES / runs)
│   ├── topics/                       # Producer specs & deterministic fetcher.py scripts
│   ├── projects/                     # Consumer goals, subscription edges, STRATEGY.md & RECON.md
│   └── tickets/                      # Archived slow-loop ticket receipts
├── data/                             # [.gitignore] SQLite WAL DB, scoped raw artifacts & JSONL streams
└── tests/                            # Unit, guardrail, and A1/A2/A3 integration test suites
```

---

## Quick Start (Out of the Box)

Requires **Python 3.12+** and [`uv`](https://docs.astral.sh/uv/).

```bash
# 1. Clone and install dependencies (including dev/test tools)
git clone https://github.com/Deltropy/DeltaArgus.git
cd DeltaArgus
uv sync --extra dev

# 2. First-run setup wizard (.env presets, SQLite init & workspace diagnostics)
uv run argus init          # or `uv run argus doctor` anytime to check health
uv run argus check-providers

# 3. Consumer side: Stage-0 High-VoI clarification, then decompose into Topics, GoalGraph & Tickets
uv run argus clarify "Your broad research goal"
uv run argus onboard-project "Your research goal and constraints" --interactive

# 4. Producer side: probe, generate fetcher.py, verify in sandbox & commit atomically
uv run argus create-topic <topic_id>
uv run argus extend-topic <topic_id> "Refinement or enrichment instruction"

# 5. Fast loop: isolated subprocess sandbox + HTTP 304 + V2 outbox & artifact provenance
uv run argus run-topic <topic_id>
uv run argus run-all --auto-heal          # honors failure backoff (--force overrides)
```

### Operations & Integration CLI

```bash
# Run persistent Cron scheduler + periodic SourceScout + local async HTTP webhook (default 127.0.0.1:8787)
# Exposes: GET /health, GET /v1/tickets, GET /v1/sources/scores, GET /v1/candidates,
#          GET /v1/topics/<topic_id>/history, GET /v1/projects/<project_id>/goal-graph,
#          POST /v1/clarify, POST /v1/signals
uv run python -m argus daemon --webhook-port 8787 --auto-heal --scout-interval-hours 24

# Dispatch an external signal (DeltaWorld knowledge gap / DeltaCassandra VoI / webhook)
uv run python -m argus dispatch-signal \
  --source delta_world --kind knowledge_gap \
  --topic-id <topic_id> --gap-id gap_001 --query "Fill missing metric"

# Scan active L2/L3 topics for L0a/L0b downgrade viability (respects RECIPES.md 30-day cooldown)
uv run python -m argus downgrade-scan --dry-run

# Analyze non-linear AND/OR GoalGraph routes, choke points, and mine social reverse-persona precedents
uv run python -m argus goal-graph <project_id> --backchain <stage_id> --simulate-block <topic_or_node_id>
uv run python -m argus mine-personas <project_id> --stage <stage_id> --apply-graph

# Audit dynamic source scorecards, retire dead sources, and proactively scout new/replacement sources
uv run python -m argus source-scores --retire-check
uv run python -m argus scout-sources --promote

# Inspect suspended human-in-the-loop tickets and resume after login/CAPTCHA resolution
uv run python -m argus list-tickets --status suspended
uv run python -m argus resume-ticket <ticket_id> --note "Local Chrome authenticated" --execute

# Flush pending SQLite outbox, replay/recover streams, inspect temporal history/diffs, and verify raw artifacts
uv run python -m argus flush-outbox
uv run python -m argus replay-stream <topic_id> --redeliver-gaps
uv run python -m argus history <topic_id> --as-of 2026-12-20
uv run python -m argus history <topic_id> --item-key <key> --from-rev 1 --to-rev 2
uv run python -m argus verify-artifact <topic_id> <event_id> <field_name> --scopes public,internal

# Offline benchmark & full quality gates
uv run python -m argus bench
uv run ruff check && uv run mypy engine && uv run pytest -q
```

---

## Documentation & Schemas

| Resource | Description |
| :--- | :--- |
| [ROADMAP.md](ROADMAP.md) | Argus adaptive, temporal, goal-graph, clarification & UX roadmap (A1–A13) |
| [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) | Engineering architecture specification, ADRs & security guardrails |
| [docs/ECOSYSTEM_CONTRACTS.md](docs/ECOSYSTEM_CONTRACTS.md) | Argus ↔ World ↔ Decision three-layer boundary contract memo |
| [docs/schemas/snapshot_event.v2.schema.json](docs/schemas/snapshot_event.v2.schema.json) | V2 `SnapshotEvent` JSON Schema (backward-compatible with [V1 Schema](docs/schemas/snapshot_event.v1.schema.json)) |
| [docs/schemas/run_receipt.v2.schema.json](docs/schemas/run_receipt.v2.schema.json) | Lightweight `RunReceiptEvent` JSON Schema |
| [docs/schemas/samples/](docs/schemas/samples/) | Sanitized V1 & V2 event payload samples |

---

## Acknowledgements

Several production acquisition and governance patterns in Argus are deeply inspired by the open-source project **[AIHOT](https://github.com/KKKKhazix/AIHOT)** (by [KKKKhazix](https://github.com/KKKKhazix)):

- **Fake-200 block classifier & anti-false-positive invariants**: accurately separates real long-form articles from Cloudflare, Radware, SPA shells, and login redirects;
- **Idempotent paid receipt ledger (`PaidReceiptLedger`)**: explicit `pending` / `received` / `failed` / `unknown` state machine preventing duplicate billing after crashes or timeouts;
- **90-day own-rhythm silence detection & backfill isolation**: prevents initial archive floods and fixed-window false alarms;
- **Multi-engine ecosystem integration**: Jina Reader L2 failover, SocialData X search with per-bucket 5xx storm breakers, and the [AIHOT JSON API](https://aihot.news).
