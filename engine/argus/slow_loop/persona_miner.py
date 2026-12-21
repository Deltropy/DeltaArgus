"""A11 Social Reverse-Persona Miner: epistemically isolated achiever precedent mining with author dedup & decay."""

from __future__ import annotations

import hashlib
import logging
import re
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any
from urllib.parse import urlsplit

from argus.contracts import AchieverPersonaSignal, GoalGraph, GoalNode, TemporalAnchor
from argus.fast_loop.diff import parse_temporal_anchor, temporal_anchor_to_datetime
from argus.providers.router import SearchBackend
from argus.providers.search import SearchHit
from argus.providers.socialdata import SocialDataXClient
from argus.ranking import SignalObservation, participant_key_for

logger = logging.getLogger(__name__)

# Layer 1: Forever-banned spam / broker / agency / low-signal content farms across ALL channels.
HARD_SPAM_DOMAINS: frozenset[str] = frozenset(
    {
        "aoji.cn",
        "collegedunia.com",
        "pinterest.com",
        "tiktok.com",
        "instagram.com",
        "facebook.com",
        "quora.com",
    }
)

# Layer 2: Social & community precedent platforms.
# Banned in official rule/registry axes (T1), explicitly enabled in Axis 5 (Achiever Reverse-Persona).
SOCIAL_PRECEDENT_DOMAINS: frozenset[str] = frozenset(
    {
        "x.com",
        "twitter.com",
        "reddit.com",
        "zhihu.com",
        "xiaohongshu.com",
        "linkedin.com",
        "github.com",
        "1point3acres.com",
        "substack.com",
        "news.ycombinator.com",
    }
)

OFFICIAL_EXCLUDE_DOMAINS: list[str] = sorted(HARD_SPAM_DOMAINS | SOCIAL_PRECEDENT_DOMAINS)


def is_domain_in_set(host: str, domain_set: frozenset[str] | set[str]) -> bool:
    """Match exact domain or any subdomain (e.g. zhuanlan.zhihu.com matches zhihu.com)."""
    clean = host.strip().lower().removeprefix("www.")
    if not clean:
        return False
    return any(clean == dom or clean.endswith(f".{dom}") for dom in domain_set)

_DATE_IN_TEXT_RE = re.compile(
    r"\b(20[12]\d-(?:0[1-9]|1[0-2])(?:-(?:0[1-9]|[12]\d|3[01]))?|20[12]\d年\d{1,2}月(?:\d{1,2}日)?)\b"
)
_THRESHOLD_RE = re.compile(
    r"([^.!?\n。；;]{0,60}(?:\b(?:score|points?|eoi|gpa|ielts|pte|months?|years?|days?|usd|aud|eur|salary|stipend|threshold|cutoff|minimum|wait(?:ing)?\s*time)\b|分|门槛|耗时|个月|年|学费|奖学金|薪资)[^.!?\n。；;]{0,60})",
    re.IGNORECASE,
)
_TRAP_RE = re.compile(
    r"([^.!?\n。；;]{0,60}(?:\b(?:trap|pitfall|reject(?:ed|ion)?|denied|warning|avoid|mistake|watch out|failed because|caught out)\b|踩坑|避坑|被拒|教训|注意|千万别|陷阱|卡住)[^.!?\n。；;]{0,60})",
    re.IGNORECASE,
)
_ALT_HINT_RE = re.compile(
    r"(?:instead of[^.!?\n]{3,60}|alternative(?:ly)?[,:\s]+([^.!?\n]{4,70})|workaround[,:\s]+([^.!?\n]{4,70})|bypass(?:ed|ing)?\s+([^.!?\n]{4,60})|(?:曲线|绕过|替代路径|换成了|改走)([^。；;\n]{4,50}))",
    re.IGNORECASE,
)
_PROMO_AGENCY_RE = re.compile(
    r"(?:内容疑似\s*AI\s*生成|金牌服务|留学(?:中心|机构|顾问|体验中心|咨询|保录)|免费(?:评估|咨询|规划|领取)|"
    r"保录取|包签证|加微信|添加微信|\bvx\s*[:：]|公众号【[^】]{2,30}】|"
    r"\b(?:book\s+a\s+free\s+consultation|migration\s+agenc(?:y|ies)|education\s+consultan(?:cy|t)|"
    r"congratulations\s+to\s+our\s+client|contact\s+our\s+(?:team|agents?)|dm\s+us\s+for\s+a\s+quote)\b)",
    re.IGNORECASE,
)


def is_promotional_or_ai_slop(title: str, snippet: str, url: str) -> bool:
    """Detect broker/agency marketing posts, LinkedIn company promo pages, and AI-generated SEO columns."""
    combined = f"{title}\n{snippet}"
    if _PROMO_AGENCY_RE.search(combined):
        return True
    parsed = urlsplit(url)
    host = (parsed.hostname or "").lower().removeprefix("www.")
    path = parsed.path.lower()
    return host == "linkedin.com" and path.startswith("/company/")


_REGION_TOKENS: dict[str, tuple[str, ...]] = {
    "AU": (
        "australia",
        "australian",
        "澳洲",
        "澳大利亚",
        "悉尼",
        "墨尔本",
        "布里斯班",
        "阿德莱德",
        "珀斯",
        "塔州",
        "tafe",
        "cricos",
        "teqsa",
        "anzsco",
        "485",
        "189",
        "190",
        "491",
        "subclass 500",
        "caaw",
    ),
    "NZ": (
        "new zealand",
        "新西兰",
        "nzqa",
        "奥克兰",
        "惠灵顿",
        "pswv",
        "green list",
        "nzqf",
    ),
    "US": (
        "united states",
        "usa",
        "h1b",
        "h-1b",
        "f1 visa",
        "opt",
        "fda",
        "美国",
        "美本",
        "美研",
        "北美",
    ),
    "UK": ("united kingdom", "britain", "英国", "ucas", "英本", "英硕", "g5"),
    "DE": ("germany", "german", "德国", "daad", "aps", "德本", "德硕"),
    "CA": ("canada", "canadian", "加拿大", "ee", "pgwp", "加本"),
}


def detect_regions(text: str) -> set[str]:
    low = text.lower()
    found: set[str] = set()
    for reg, toks in _REGION_TOKENS.items():
        for tok in toks:
            if tok.isascii() and len(tok) <= 3:
                if re.search(rf"\b{re.escape(tok)}\b", low):
                    found.add(reg)
                    break
            elif tok in low:
                found.add(reg)
                break
    return found


def is_offtopic_region(title: str, snippet: str, target_regions: set[str]) -> bool:
    """Drop posts anchored exclusively to a foreign region outside the GoalGraph's target regions."""
    if not target_regions:
        return False
    post_regions = detect_regions(f"{title}\n{snippet}")
    if not post_regions:
        return False
    return post_regions.isdisjoint(target_regions)


@dataclass(frozen=True)
class PersonaCohortReport:
    """Aggregated, author-deduplicated, time-decayed achiever precedent summary for a target stage."""

    project_id: str
    target_stage_id: str
    target_stage_label: str
    queries_run: int
    raw_hits_count: int
    independent_authors_count: int
    avg_freshness_weight: float
    filtered_promo_count: int = 0
    filtered_offtopic_count: int = 0
    evidence_class: str = "empirical_precedent"
    signals: list[AchieverPersonaSignal] = field(default_factory=list)
    top_thresholds: list[str] = field(default_factory=list)
    top_tacit_traps: list[str] = field(default_factory=list)
    candidate_alternatives: list[str] = field(default_factory=list)
    t1_verification_queries: list[str] = field(default_factory=list)


def compute_freshness_weight(
    published_time: TemporalAnchor | None,
    *,
    now: datetime,
    half_life_days: float = 365.0,
) -> float:
    """Time-decay weight so older years' achiever anecdotes never masquerade as current reality."""
    if published_time is None:
        return 0.5
    dt = temporal_anchor_to_datetime(published_time)
    if dt is None and published_time.normalized_iso:
        # Handle year or year-month precision conservatively using mid-period timestamp.
        iso = published_time.normalized_iso
        try:
            if len(iso) == 4 and iso.isdigit():
                dt = datetime(int(iso), 7, 1, tzinfo=UTC)
            elif len(iso) == 7 and iso[4] == "-":
                yr, mo = int(iso[:4]), int(iso[5:7])
                dt = datetime(yr, mo, 15, tzinfo=UTC)
        except ValueError:
            dt = None
    if dt is None:
        return 0.5
    now_utc = now.astimezone(UTC) if now.tzinfo else now.replace(tzinfo=UTC)
    age_days = max(0.0, (now_utc - dt).total_seconds() / 86400.0)
    weight = 0.5 ** (age_days / max(30.0, half_life_days))
    return round(max(0.05, min(1.0, weight)), 4)


def _infer_platform_and_author(url: str, fallback_title: str) -> tuple[str, str, str | None]:
    parsed = urlsplit(url)
    host = (parsed.hostname or "unknown").lower().removeprefix("www.")
    parts = [p for p in parsed.path.split("/") if p]

    if host in ("x.com", "twitter.com") and parts:
        handle = parts[0].lstrip("@").lower()
        if handle not in ("i", "search", "hashtag", "explore"):
            return "x", f"x:{handle}", handle
    if host == "reddit.com":
        if len(parts) >= 2 and parts[0].lower() in ("u", "user"):
            handle = parts[1].lower()
            return "reddit", f"reddit:{handle}", handle
        if len(parts) >= 4 and parts[0].lower() == "r" and parts[2].lower() == "comments":
            return "reddit", f"reddit:post_{parts[3]}", None
    if host == "github.com" and parts:
        handle = parts[0].lower()
        return "github", f"github:{handle}", handle
    if host == "linkedin.com" and len(parts) >= 2 and parts[0].lower() == "in":
        handle = parts[1].lower()
        return "linkedin", f"linkedin:{handle}", handle
    if host == "zhihu.com" or host.endswith(".zhihu.com"):
        if len(parts) >= 2 and parts[0].lower() == "people":
            handle = parts[1].lower()
            return "zhihu", f"zhihu:{handle}", handle
        if len(parts) >= 2 and parts[0].lower() == "p":
            return "zhihu", f"zhihu:post_{parts[1]}", None
        return "zhihu", f"zhihu:page_{hashlib.sha256(url.encode()).hexdigest()[:10]}", None
    if host == "xiaohongshu.com" or host.endswith(".xiaohongshu.com"):
        if len(parts) >= 2 and parts[0].lower() == "user":
            handle = parts[-1].lower()
            return "xiaohongshu", f"xhs:{handle}", handle
        return "xiaohongshu", f"xhs:note_{hashlib.sha256(url.encode()).hexdigest()[:10]}", None

    digest = hashlib.sha256(f"{host}:{url}:{fallback_title[:40]}".encode()).hexdigest()[:12]
    platform = host.split(".")[0] if "." in host else host
    return platform, f"{platform}:anon_{digest}", None


def _extract_insights(
    text: str,
    *,
    graph: GoalGraph | None = None,
) -> tuple[list[str], list[str], str | None, list[str], TemporalAnchor | None]:
    thresholds: list[str] = []
    for m in _THRESHOLD_RE.finditer(text):
        frag = re.sub(r"\s+", " ", m.group(1)).strip(" ,;:-")
        if len(frag) >= 8 and frag not in thresholds:
            thresholds.append(frag[:160])
        if len(thresholds) >= 3:
            break

    traps: list[str] = []
    for m in _TRAP_RE.finditer(text):
        frag = re.sub(r"\s+", " ", m.group(1)).strip(" ,;:-")
        if len(frag) >= 8 and frag not in traps:
            traps.append(frag[:160])
        if len(traps) >= 3:
            break

    alt_hint: str | None = None
    m_alt = _ALT_HINT_RE.search(text)
    if m_alt:
        picked = next((g for g in m_alt.groups() if g and g.strip()), m_alt.group(0))
        cleaned = re.sub(r"\s+", " ", picked).strip(" ,;:-")
        if len(cleaned) >= 5:
            alt_hint = cleaned[:90]

    observed_path: list[str] = []
    if graph is not None:
        low_text = text.lower()
        for node in graph.nodes:
            if node.node_id == graph.start_node_id:
                continue
            nid_low = node.node_id.lower()
            lbl_low = node.label.lower()
            nid_match = bool(re.search(rf"\b{re.escape(nid_low)}\b", low_text))
            lbl_match = len(lbl_low) >= 4 and lbl_low in low_text
            if nid_match or lbl_match:
                observed_path.append(node.node_id)

    pub_anchor: TemporalAnchor | None = None
    m_dt = _DATE_IN_TEXT_RE.search(text)
    if m_dt:
        pub_anchor = parse_temporal_anchor(m_dt.group(1), basis="social_excerpt")

    return thresholds, traps, alt_hint, observed_path, pub_anchor


def deduplicate_signals_by_author(
    signals: list[AchieverPersonaSignal],
    *,
    now: datetime,
) -> list[AchieverPersonaSignal]:
    """Enforce independent-participant deduplication via ranking.participant_key_for (1 author = 1 precedent).

    When the same author posts a multi-part thread, merges their thresholds, traps, observed_path,
    and alternative hints into a single author precedent while keeping the freshest timestamp.
    """
    best_by_participant: dict[str, AchieverPersonaSignal] = {}
    for sig in signals:
        obs = SignalObservation(
            source_id=sig.platform,
            observed_at=now,
            source_since=now,
            community_author=sig.author_id,
        )
        pkey = participant_key_for(obs)
        prev = best_by_participant.get(pkey)
        if prev is None:
            best_by_participant[pkey] = sig
            continue
        primary, secondary = (
            (sig, prev)
            if (sig.freshness_weight, len(sig.observed_thresholds) + len(sig.tacit_traps), len(sig.excerpt))
            > (prev.freshness_weight, len(prev.observed_thresholds) + len(prev.tacit_traps), len(prev.excerpt))
            else (prev, sig)
        )
        merged_thresholds = list(dict.fromkeys([*primary.observed_thresholds, *secondary.observed_thresholds]))[:5]
        merged_traps = list(dict.fromkeys([*primary.tacit_traps, *secondary.tacit_traps]))[:5]
        merged_path = list(dict.fromkeys([*primary.observed_path, *secondary.observed_path]))
        best_by_participant[pkey] = primary.model_copy(
            update={
                "observed_thresholds": merged_thresholds,
                "tacit_traps": merged_traps,
                "observed_path": merged_path,
                "discovered_alternative_hint": (
                    primary.discovered_alternative_hint or secondary.discovered_alternative_hint
                ),
                "method_node_id": primary.method_node_id or secondary.method_node_id,
            }
        )
    return sorted(
        best_by_participant.values(),
        key=lambda s: (-s.freshness_weight, s.platform, s.author_id),
    )


class PersonaPrecedentMiner:
    """Mines empirical reverse-persona precedents from social/community platforms for downstream GoalGraph stages."""

    def __init__(
        self,
        *,
        search_backend: SearchBackend | None = None,
        socialdata_x: SocialDataXClient | None = None,
        half_life_days: float = 365.0,
    ) -> None:
        self._search = search_backend
        self._socialdata = socialdata_x
        self._half_life_days = half_life_days

    async def mine_stage_precedents(
        self,
        graph: GoalGraph,
        *,
        target_stage_id: str | None = None,
        max_results_per_query: int = 5,
        now: datetime | None = None,
    ) -> PersonaCohortReport:
        """Discover real achiever profiles for `target_stage_id` (default: terminal node) with author dedup & decay."""
        ts = now or datetime.now(UTC)
        stage_id = target_stage_id or graph.terminal_node_id
        node_map = {n.node_id: n for n in graph.nodes}
        stage_node: GoalNode | None = node_map.get(stage_id)
        stage_label = stage_node.label if stage_node else stage_id

        queries: list[str] = []
        if stage_node and stage_node.persona_queries:
            queries.extend([q.strip() for q in stage_node.persona_queries if q.strip()])
        if not queries:
            queries.append(f'"{stage_label}" timeline OR experience OR "how I got" OR 经验 OR 复盘')

        raw_signals: list[AchieverPersonaSignal] = []
        queries_run = 0
        raw_hits_count = 0
        filtered_promo_count = 0
        filtered_offtopic_count = 0
        target_regions = detect_regions(f"{graph.goal_summary}\n{stage_label}")

        for q in queries[:3]:
            queries_run += 1
            hits: list[SearchHit] = []
            if self._search is not None:
                try:
                    hits.extend(
                        await self._search.search(
                            q,
                            max_results=max_results_per_query,
                            include_domains=sorted(SOCIAL_PRECEDENT_DOMAINS),
                            exclude_domains=sorted(HARD_SPAM_DOMAINS),
                        )
                    )
                except Exception as exc:  # noqa: BLE001
                    logger.debug("PersonaPrecedentMiner search failed (%s): %s", q, exc)

            if self._socialdata is not None:
                try:
                    posts, _ = await self._socialdata.search_tweets(q, search_type="Top")
                    for post in posts[:max_results_per_query]:
                        if is_promotional_or_ai_slop(post.author_name, post.text, post.url):
                            filtered_promo_count += 1
                            continue
                        if is_offtopic_region(post.author_name, post.text, target_regions):
                            filtered_offtopic_count += 1
                            continue
                        raw_hits_count += 1
                        pub_t = (
                            parse_temporal_anchor(post.created_at, basis="socialdata.tweet_created_at")
                            if post.created_at
                            else None
                        )
                        thresholds, traps, alt_hint, obs_path, excerpt_dt = _extract_insights(
                            post.text, graph=graph
                        )
                        final_pub = pub_t or excerpt_dt
                        fw = compute_freshness_weight(final_pub, now=ts, half_life_days=self._half_life_days)
                        if stage_id not in obs_path:
                            obs_path.append(stage_id)
                        raw_signals.append(
                            AchieverPersonaSignal(
                                signal_id=f"psig_x_{post.tweet_id or hashlib.sha256(post.url.encode()).hexdigest()[:10]}",
                                target_stage_id=stage_id,
                                method_node_id=obs_path[0] if len(obs_path) >= 2 else None,
                                observed_path=obs_path,
                                platform="x",
                                author_id=f"x:{post.author_handle.lower()}",
                                author_handle=post.author_handle,
                                evidence_url=post.url,
                                title=f"@{post.author_handle}",
                                excerpt=post.text[:400],
                                persona_attributes={
                                    "likes": post.likes,
                                    "retweets": post.retweets,
                                    "author_name": post.author_name,
                                },
                                observed_thresholds=thresholds,
                                tacit_traps=traps,
                                discovered_alternative_hint=alt_hint,
                                published_time=final_pub,
                                freshness_weight=fw,
                            )
                        )
                except Exception as exc:  # noqa: BLE001
                    logger.debug("PersonaPrecedentMiner SocialData X failed (%s): %s", q, exc)

            for hit in hits:
                host = (urlsplit(hit.url).hostname or "").lower().removeprefix("www.")
                if not host or is_domain_in_set(host, HARD_SPAM_DOMAINS):
                    continue
                if not is_domain_in_set(host, SOCIAL_PRECEDENT_DOMAINS):
                    continue
                if is_promotional_or_ai_slop(hit.title, hit.snippet, hit.url):
                    filtered_promo_count += 1
                    continue
                if is_offtopic_region(hit.title, hit.snippet, target_regions):
                    filtered_offtopic_count += 1
                    continue
                raw_hits_count += 1
                platform, author_id, handle = _infer_platform_and_author(hit.url, hit.title)
                combined_text = f"{hit.title}. {hit.snippet}"
                thresholds, traps, alt_hint, obs_path, pub_t = _extract_insights(
                    combined_text, graph=graph
                )
                fw = compute_freshness_weight(pub_t, now=ts, half_life_days=self._half_life_days)
                if stage_id not in obs_path:
                    obs_path.append(stage_id)
                sid = f"psig_{hashlib.sha256(f'{stage_id}:{hit.url}'.encode()).hexdigest()[:12]}"
                raw_signals.append(
                    AchieverPersonaSignal(
                        signal_id=sid,
                        target_stage_id=stage_id,
                        method_node_id=obs_path[0] if len(obs_path) >= 2 else None,
                        observed_path=obs_path,
                        platform=platform,
                        author_id=author_id,
                        author_handle=handle,
                        evidence_url=hit.url,
                        title=hit.title[:180],
                        excerpt=hit.snippet[:400],
                        observed_thresholds=thresholds,
                        tacit_traps=traps,
                        discovered_alternative_hint=alt_hint,
                        published_time=pub_t,
                        freshness_weight=fw,
                    )
                )

        deduped = deduplicate_signals_by_author(raw_signals, now=ts)
        avg_fw = round(sum(s.freshness_weight for s in deduped) / len(deduped), 4) if deduped else 0.0

        top_thresholds: list[str] = []
        top_traps: list[str] = []
        alternatives: list[str] = []
        t1_queries: list[str] = []
        for s in deduped:
            for t in s.observed_thresholds:
                if t not in top_thresholds:
                    top_thresholds.append(t)
            for tr in s.tacit_traps:
                if tr not in top_traps:
                    top_traps.append(tr)
            if s.discovered_alternative_hint and s.discovered_alternative_hint not in alternatives:
                alternatives.append(s.discovered_alternative_hint)
                t1_queries.append(
                    f'"{s.discovered_alternative_hint}" "{stage_label}" official rules OR eligibility'
                )

        if top_thresholds and not t1_queries:
            t1_queries.append(f'"{stage_label}" official threshold OR cutoff OR requirement')

        return PersonaCohortReport(
            project_id=graph.project_id,
            target_stage_id=stage_id,
            target_stage_label=stage_label,
            queries_run=queries_run,
            raw_hits_count=raw_hits_count,
            independent_authors_count=len(deduped),
            avg_freshness_weight=avg_fw,
            filtered_promo_count=filtered_promo_count,
            filtered_offtopic_count=filtered_offtopic_count,
            signals=deduped,
            top_thresholds=top_thresholds[:8],
            top_tacit_traps=top_traps[:8],
            candidate_alternatives=alternatives[:6],
            t1_verification_queries=list(dict.fromkeys(t1_queries))[:6],
        )


def cohort_report_to_dict(report: PersonaCohortReport) -> dict[str, Any]:
    return {
        "project_id": report.project_id,
        "target_stage_id": report.target_stage_id,
        "target_stage_label": report.target_stage_label,
        "evidence_class": report.evidence_class,
        "queries_run": report.queries_run,
        "raw_hits_count": report.raw_hits_count,
        "filtered_promo_count": report.filtered_promo_count,
        "filtered_offtopic_count": report.filtered_offtopic_count,
        "independent_authors_count": report.independent_authors_count,
        "avg_freshness_weight": report.avg_freshness_weight,
        "top_thresholds": report.top_thresholds,
        "top_tacit_traps": report.top_tacit_traps,
        "candidate_alternatives": report.candidate_alternatives,
        "t1_verification_queries": report.t1_verification_queries,
        "signals": [s.model_dump(mode="json") for s in report.signals],
    }
