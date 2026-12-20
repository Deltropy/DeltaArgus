"""SocialData X/Twitter search, tweet, and X-Article adapter with per-bucket 5xx storm guard.

Adapted from AIHOT's `packages/backend/src/providers/socialdata.ts`:
- Covers X/Twitter real-time search, threads, and long-form X Articles that Tavily/Exa/Firecrawl cannot fetch.
- Bills through PaidReceiptLedger ($0.20 / 1,000 returned objects) with time-bucketed receipt reuse.
- Isolates 5xx outage state independently for `search` vs `lookup` buckets so a search outage never
  blocks single-post/article lookups (and sheds extra retries during storms to prevent amplification).
"""

from __future__ import annotations

import asyncio
import re
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Literal
from urllib.parse import quote, urlencode

import httpx

from argus.providers.search import SearchHit
from argus.storage.receipts import (
    CallOutcome,
    PaidReceiptLedger,
    ProviderRejectedError,
    ReceiptRequest,
)

SOCIALDATA_STORM_THRESHOLD = 6
_ENTITY_MAP = {"&amp;": "&", "&lt;": "<", "&gt;": ">"}
_ENTITY_RE = re.compile(r"&(?:amp|lt|gt);")
_TRAILING_TCO_RE = re.compile(r"\s*https://t\.co/\w+\s*$")


@dataclass(frozen=True)
class XPost:
    tweet_id: str
    author_name: str
    author_handle: str
    text: str
    url: str
    created_at: str
    likes: int = 0
    retweets: int = 0
    replies: int = 0
    views: int | None = None
    expanded_urls: tuple[str, ...] = ()


@dataclass(frozen=True)
class XArticle:
    tweet_id: str
    title: str
    cover_url: str | None
    markdown: str


def decode_tweet_text(raw: dict[str, Any]) -> tuple[str, tuple[str, ...]]:
    """Decode XML entities, expand t.co links, and strip trailing media short-links."""
    text = str(raw.get("full_text") or raw.get("text") or "")
    text = _ENTITY_RE.sub(lambda m: _ENTITY_MAP[m.group(0)], text)
    entities_raw = raw.get("entities")
    entities: dict[str, Any] = entities_raw if isinstance(entities_raw, dict) else {}
    expanded: list[str] = []
    urls_raw = entities.get("urls")
    for u in urls_raw if isinstance(urls_raw, list) else []:
        if not isinstance(u, dict):
            continue
        short = str(u.get("url") or "")
        exp = str(u.get("expanded_url") or "")
        if short and exp:
            text = text.replace(short, exp)
            expanded.append(exp)
    ext_raw = raw.get("extended_entities")
    ext: dict[str, Any] = ext_raw if isinstance(ext_raw, dict) else {}
    media = ext.get("media") or entities.get("media") or []
    for _ in range(len(media) if isinstance(media, list) else 0):
        text = _TRAILING_TCO_RE.sub("", text)
    return text.strip(), tuple(expanded)


def parse_x_post(raw: dict[str, Any]) -> XPost:
    user_raw = raw.get("user")
    user: dict[str, Any] = user_raw if isinstance(user_raw, dict) else {}
    handle = str(user.get("screen_name") or "unknown")
    tid = str(raw.get("id_str") or raw.get("id") or "")
    text, expanded = decode_tweet_text(raw)
    views_raw = raw.get("views_count")
    return XPost(
        tweet_id=tid,
        author_name=str(user.get("name") or handle),
        author_handle=handle,
        text=text,
        url=f"https://x.com/{handle}/status/{tid}" if tid else f"https://x.com/{handle}",
        created_at=str(raw.get("tweet_created_at") or ""),
        likes=int(raw.get("favorite_count") or 0),
        retweets=int(raw.get("retweet_count") or 0),
        replies=int(raw.get("reply_count") or 0),
        views=int(views_raw) if isinstance(views_raw, (int, float)) else None,
        expanded_urls=expanded,
    )


def render_x_article_markdown(tweet_id: str, raw: dict[str, Any]) -> XArticle:
    """Convert SocialData X-Article DraftJS blocks into clean Markdown."""
    title = str(raw.get("title") or "").strip()
    cover = str(raw.get("cover_url") or "").strip() or None
    state_raw = raw.get("content_state")
    state: dict[str, Any] = state_raw if isinstance(state_raw, dict) else {}
    blocks_raw = state.get("blocks")
    blocks: list[Any] = blocks_raw if isinstance(blocks_raw, list) else []
    lines: list[str] = []
    if title:
        lines.append(f"# {title}")
    for blk in blocks:
        if not isinstance(blk, dict):
            continue
        btype = str(blk.get("type") or "unstyled")
        btext = str(blk.get("text") or "").strip()
        if not btext:
            continue
        if btype == "header-one":
            lines.append(f"# {btext}")
        elif btype == "header-two":
            lines.append(f"## {btext}")
        elif btype == "header-three":
            lines.append(f"### {btext}")
        elif btype == "blockquote":
            lines.append(f"> {btext}")
        elif btype in ("unordered-list-item", "ordered-list-item"):
            lines.append(f"- {btext}")
        else:
            lines.append(btext)
    return XArticle(tweet_id=tweet_id, title=title, cover_url=cover, markdown="\n\n".join(lines).strip())


StormBucket = Literal["search", "lookup"]


@dataclass
class _BucketStormState:
    consecutive_5xx: int = 0

    @property
    def in_storm(self) -> bool:
        return self.consecutive_5xx >= SOCIALDATA_STORM_THRESHOLD


class SocialDataXClient:
    """On-demand X/Twitter search, tweet, and long-form article provider via SocialData."""

    def __init__(
        self,
        *,
        api_key: str,
        base_url: str = "https://api.socialdata.tools",
        ledger: PaidReceiptLedger | None = None,
        timeout_sec: float = 45.0,
        retry_delays_sec: tuple[float, ...] = (15.0, 30.0),
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self._api_key = api_key
        self._base_url = base_url.rstrip("/")
        self._ledger = ledger
        self._timeout_sec = timeout_sec
        self._retry_delays_sec = retry_delays_sec
        self._transport = transport
        self._buckets: dict[StormBucket, _BucketStormState] = {
            "search": _BucketStormState(),
            "lookup": _BucketStormState(),
        }

    def bucket_in_storm(self, bucket: StormBucket) -> bool:
        return self._buckets[bucket].in_storm

    def _bucket_for(self, path: str) -> StormBucket:
        return "search" if path.startswith("/twitter/search") else "lookup"

    async def _get_json(
        self,
        path: str,
        *,
        purpose: str,
        subject: str,
        identity: dict[str, Any],
        allow_404_null: bool = False,
        cost_fn: Any = None,
    ) -> tuple[Any, bool]:
        bucket = self._bucket_for(path)
        state = self._buckets[bucket]

        async def _once() -> tuple[Any, bool]:
            async def _raw_call() -> CallOutcome:
                async with httpx.AsyncClient(timeout=self._timeout_sec, transport=self._transport) as client:
                    resp = await client.get(
                        f"{self._base_url}{path}",
                        headers={"Authorization": f"Bearer {self._api_key}", "Accept": "application/json"},
                    )
                if resp.status_code == 404 and allow_404_null:
                    return CallOutcome(response={"_missing": True}, cost_usd=0.0)
                if resp.status_code < 200 or resp.status_code >= 300:
                    spending = resp.status_code == 402 or (
                        resp.status_code == 429 and "balance" in resp.text.lower()
                    )
                    raise ProviderRejectedError(
                        f"socialdata HTTP {resp.status_code}: {resp.text[:300]}",
                        status_code=resp.status_code,
                        retryable=resp.status_code >= 500 or (resp.status_code == 429 and not spending),
                        spending_refused=spending,
                    )
                parsed = resp.json()
                cost = float(cost_fn(parsed)) if callable(cost_fn) else 0.0002
                return CallOutcome(response=parsed, cost_usd=round(cost, 6))

            if self._ledger is None:
                out = await _raw_call()
                return out.response, False
            res = await self._ledger.execute(
                ReceiptRequest(
                    service="socialdata",
                    purpose=purpose,
                    subject=subject,
                    identity=identity,
                ),
                _raw_call,
            )
            return res.response, res.reused

        attempt = 0
        while True:
            try:
                data, reused = await _once()
                if not reused:
                    state.consecutive_5xx = 0
                return data, reused
            except ProviderRejectedError as exc:
                status = exc.status_code or 0
                if 400 <= status < 500:
                    # Live 4xx reached SocialData cleanly (e.g. private account 403) -> reset storm streak.
                    state.consecutive_5xx = 0
                    raise
                if status < 500:
                    raise
                state.consecutive_5xx += 1
                max_retries = min(1, len(self._retry_delays_sec)) if state.in_storm else len(self._retry_delays_sec)
                if attempt >= max_retries:
                    raise
                delay = self._retry_delays_sec[attempt]
                attempt += 1
                if delay > 0:
                    await asyncio.sleep(delay)

    async def search_tweets(
        self,
        query: str,
        *,
        search_type: Literal["Latest", "Top"] = "Latest",
        window: str | None = None,
        cursor: str | None = None,
    ) -> tuple[list[XPost], str | None]:
        bucket_window = window or datetime.now(UTC).strftime("%Y-%m-%dT%H")
        params: dict[str, str] = {"query": query, "type": search_type}
        if cursor:
            params["cursor"] = cursor
        path = f"/twitter/search?{urlencode(params)}"
        data, _ = await self._get_json(
            path,
            purpose="social_x_search",
            subject=f"x:{query[:60]}",
            identity={"query": query, "type": search_type, "cursor": cursor or "", "window": bucket_window},
            cost_fn=lambda j: len(j.get("tweets") or []) * 0.0002,
        )
        raw_tweets_val = data.get("tweets") if isinstance(data, dict) else []
        raw_tweets: list[Any] = raw_tweets_val if isinstance(raw_tweets_val, list) else []
        posts = [parse_x_post(t) for t in raw_tweets if isinstance(t, dict)]
        next_cursor = str(data["next_cursor"]) if isinstance(data, dict) and data.get("next_cursor") else None
        return posts, next_cursor

    async def get_tweet(self, tweet_id: str) -> XPost | None:
        data, _ = await self._get_json(
            f"/twitter/tweets/{quote(tweet_id, safe='')}",
            purpose="social_x_tweet",
            subject=f"tweet:{tweet_id}",
            identity={"tweet": tweet_id},
            allow_404_null=True,
            cost_fn=lambda _: 0.0002,
        )
        if not isinstance(data, dict) or data.get("_missing"):
            return None
        return parse_x_post(data)

    async def get_article(self, tweet_id: str) -> XArticle | None:
        data, _ = await self._get_json(
            f"/twitter/article/{quote(tweet_id, safe='')}",
            purpose="social_x_article",
            subject=f"article:{tweet_id}",
            identity={"article": tweet_id},
            allow_404_null=True,
            cost_fn=lambda _: 0.0002,
        )
        if not isinstance(data, dict) or data.get("_missing") or data.get("status") == "error":
            return None
        art = data.get("article")
        if not isinstance(art, dict):
            return None
        return render_x_article_markdown(tweet_id, art)

    async def search_as_hits(
        self,
        query: str,
        *,
        max_results: int = 5,
        search_type: Literal["Latest", "Top"] = "Latest",
    ) -> list[SearchHit]:
        """Adapt live X/Twitter posts into standard SearchHit objects for unified SearchRouter."""
        posts, _ = await self.search_tweets(query, search_type=search_type)
        hits: list[SearchHit] = []
        for p in posts[:max_results]:
            score = min(1.0, 0.5 + (p.likes + 2 * p.retweets) / 500.0)
            hits.append(
                SearchHit(
                    title=f"@{p.author_handle} ({p.author_name}): {p.text[:90]}",
                    url=p.url,
                    snippet=p.text[:400],
                    score=round(score, 4),
                )
            )
        return hits
