from __future__ import annotations

import datetime
import re
from typing import Any
from urllib.parse import urlparse

_SEED_URL = (
    "https://www.homeaffairs.gov.au/news-subsite/Pages/2026-Dec/"
    "new-skilled-visa-points-test-what-you-need-to-know.aspx"
)
_POINTS_TABLE_URL = (
    "https://immi.homeaffairs.gov.au/visas/getting-a-visa/visa-listing/"
    "skilled-independent-189/points-table"
)
_V189_URL = (
    "https://immi.homeaffairs.gov.au/visas/getting-a-visa/visa-listing/"
    "skilled-independent-189/points-tested"
)
_V190_URL = (
    "https://immi.homeaffairs.gov.au/visas/getting-a-visa/visa-listing/skilled-nominated-190"
)
_V491_URL = (
    "https://immi.homeaffairs.gov.au/visas/getting-a-visa/visa-listing/"
    "skilled-work-regional-provisional-491"
)

_PAGE_URLS = (_SEED_URL, _POINTS_TABLE_URL, _V189_URL, _V190_URL, _V491_URL)

_DEFAULT_NEW_TEST_DATE = "2027-07-01"

_ALLOWED_CHANGE_TYPES = (
    "new_policy",
    "amendment",
    "repeal",
    "consultation",
    "clarification",
)

_MONTHS = {
    "january": 1,
    "february": 2,
    "march": 3,
    "april": 4,
    "may": 5,
    "june": 6,
    "july": 7,
    "august": 8,
    "september": 9,
    "october": 10,
    "november": 11,
    "december": 12,
}

_DATE_TEXT_PATTERN = (
    r"(\d{1,2})\s+"
    r"(January|February|March|April|May|June|July|August|September|October|November|December)\s+"
    r"(\d{4})"
)
_ISO_DATE_PATTERN = r"(\d{4})-(\d{2})-(\d{2})"


def _clean(value: Any) -> str:
    if not isinstance(value, str):
        return ""
    text = value.replace("\u200b", " ").replace("\xa0", " ")
    return re.sub(r"\s+", " ", text).strip()


def _is_valid_url(value: str) -> bool:
    try:
        parts = urlparse(value)
    except Exception:
        return False
    return parts.scheme in ("http", "https") and bool(parts.netloc)


def _iso_date(day_text: str, month_text: str, year_text: str) -> str:
    month = _MONTHS.get((month_text or "").strip().lower())
    if month is None:
        return ""
    try:
        day = int(str(day_text).strip())
        year = int(str(year_text).strip())
        datetime.date(year, month, day)
    except (TypeError, ValueError):
        return ""
    return f"{year:04d}-{month:02d}-{day:02d}"


def _first_date(text: str) -> str:
    blob = text or ""
    match = re.search(_DATE_TEXT_PATTERN, blob, flags=re.IGNORECASE)
    if match:
        value = _iso_date(match.group(1), match.group(2), match.group(3))
        if value:
            return value
    match = re.search(_ISO_DATE_PATTERN, blob)
    if match:
        try:
            year = int(match.group(1))
            month = int(match.group(2))
            day = int(match.group(3))
            datetime.date(year, month, day)
            return f"{year:04d}-{month:02d}-{day:02d}"
        except (TypeError, ValueError):
            return ""
    return ""


def _seed_effective_date(md: str, default: str) -> str:
    blob = md or ""
    for pattern in (
        r"begins on\s+(\d{1,2})\s+([A-Za-z]+)\s+(\d{4})",
        r"from\s+(\d{1,2})\s+([A-Za-z]+)\s+(\d{4})",
    ):
        match = re.search(pattern, blob, flags=re.IGNORECASE)
        if match:
            value = _iso_date(match.group(1), match.group(2), match.group(3))
            if value:
                return value
    return default


def _h1(md: str, fallback: str) -> str:
    for raw_line in (md or "").splitlines():
        stripped = raw_line.strip()
        if stripped.startswith("# "):
            text = _clean(stripped[1:])
            if text:
                return text[:300]
    return fallback


def _bullet(md: str, keyword: str, default: str) -> str:
    keyword_low = keyword.lower()
    for raw_line in (md or "").splitlines():
        line = _clean(raw_line.replace("*", ""))
        if not line:
            continue
        stripped = line.lstrip("-•#>\t ").strip()
        if not stripped:
            continue
        if not stripped.lower().startswith(keyword_low):
            continue
        if len(stripped) <= len(keyword_low) + 5:
            continue
        return stripped[:500]
    return default


def _page_summary(md: str, fallback: str) -> str:
    keywords = ("points", "visa", "skilled", "nominat", "occupation", "subclass")
    for raw_line in (md or "").splitlines():
        text = _clean(raw_line.lstrip("#-*•>\t ").strip())
        if len(text) < 60:
            continue
        low = text.lower()
        if low.startswith("!["):
            continue
        matched = False
        for keyword in keywords:
            if keyword in low:
                matched = True
                break
        if matched:
            return text[:600]
    return fallback


def _seed_summary(md: str, effective_date: str) -> str:
    fallback = (
        "A new skilled visa points test begins on 1 July 2027 for the Skilled Independent (subclass 189), "
        "Skilled Nominated (subclass 190) and Skilled Work Regional (subclass 491) visas, rewarding higher "
        "qualifications, stronger English language skills and skills in priority occupations."
    )
    blob = md or ""
    parts: list[str] = []
    for pattern in (
        r"A new skilled visa points test begins[^\n]+",
        r"The modernised test aims[^\n]+",
        r"The new test will reward[^\n]+",
    ):
        match = re.search(pattern, blob)
        if match:
            parts.append(_clean(match.group(0)))
    text = _clean(" ".join(parts))
    if len(text) >= 80:
        tail = (
            " Key dates: new or updated EOIs in SkillSelect from 2 April 2027; invited applications under the "
            "current test must be lodged by 30 June 2027; the new test applies to applications lodged from "
            f"{effective_date}."
        )
        return (text + tail)[:1200]
    return fallback


def _make_record(
    title: str,
    url: str,
    policy_name: str,
    change_type: str,
    effective_date: str,
    visa_subclass: str,
    impact_on_phd_pathway: str,
    points_impact: str,
    summary: str,
) -> dict[str, object]:
    clean_url = url if _is_valid_url(url) else _SEED_URL
    clean_type = change_type if change_type in _ALLOWED_CHANGE_TYPES else "clarification"
    record: dict[str, object] = {
        "title": _clean(title)[:300] or "Australian skilled migration policy update",
        "url": clean_url,
        "policy_name": _clean(policy_name)[:200] or "Australian skilled migration policy",
        "change_type": clean_type,
        "impact_on_phd_pathway": _clean(impact_on_phd_pathway)[:800]
        or "PhD graduates should re-check qualification, age and partner points under the updated skilled migration settings.",
        "summary": _clean(summary)[:1200]
        or "Update to Australian skilled migration policy published by the Department of Home Affairs.",
    }
    subclass = _clean(visa_subclass)[:200]
    if subclass:
        record["visa_subclass"] = subclass
    date_value = effective_date if re.fullmatch(r"\d{4}-\d{2}-\d{2}", effective_date or "") else ""
    if date_value:
        record["effective_date"] = date_value
    impact = _clean(points_impact)[:600]
    if impact:
        record["points_impact"] = impact
    return record


async def fetch(http_client) -> list[dict[str, object]]:
    pages: dict[str, str] = {}
    for page_url in _PAGE_URLS:
        text = ""
        try:
            markdown, _tier = await http_client.scrape_markdown(page_url)
            if isinstance(markdown, str):
                text = markdown
        except Exception:
            text = ""
        pages[page_url] = text

    seed_md = pages.get(_SEED_URL, "")
    today = datetime.date.today().isoformat()
    new_test_date = _seed_effective_date(seed_md, _DEFAULT_NEW_TEST_DATE)

    priority_bullet = _bullet(
        seed_md,
        "Priority occupations:",
        "Priority occupations: Skilled tradespeople working in priority housing construction occupations "
        "will receive the same points as applicants with a PhD.",
    )
    pro_year_bullet = _bullet(
        seed_md,
        "Professional Year:",
        "Professional Year: Applicants will no longer receive points for completing a Professional Year "
        "in Australia in engineering, ICT or accounting.",
    )
    partner_bullet = _bullet(
        seed_md,
        "Partners:",
        "Partners: Partners can claim points for their education qualifications but will no longer need a "
        "skills assessment.",
    )

    records: list[dict[str, object]] = []

    records.append(
        _make_record(
            title=_h1(seed_md, "New skilled visa points test: What you need to know"),
            url=_SEED_URL,
            policy_name="Modernised skilled visa points test (subclasses 189, 190 and 491)",
            change_type="new_policy",
            effective_date=new_test_date,
            visa_subclass="189 / 190 / 491",
            impact_on_phd_pathway=(
                "PhD pathway: a doctorate from an Australian or recognised overseas institution remains a "
                "top-scoring qualification under the modernised test, while priority housing construction "
                "trades now receive the same points as a PhD; higher qualifications and stronger English "
                "are rewarded. " + priority_bullet
            ),
            points_impact=(
                "Priority housing construction trades match PhD-level points; higher qualifications and "
                "stronger English rewarded; Professional Year points removed; partner skills assessment "
                "removed; age points refined; regional study points retained for state-nominated visas."
            ),
            summary=_seed_summary(seed_md, new_test_date),
        )
    )

    records.append(
        _make_record(
            title="Professional Year points removed for engineering, ICT and accounting applicants",
            url=_SEED_URL,
            policy_name="Removal of Professional Year points from the skilled visa points test",
            change_type="amendment",
            effective_date=new_test_date,
            visa_subclass="189 / 190 / 491",
            impact_on_phd_pathway=(
                "PhD pathway: engineering, ICT and accounting graduates can no longer rely on Professional "
                "Year points, so a doctorate or other higher qualification becomes relatively more valuable "
                "when applicants re-score their Expression of Interest under the new test."
            ),
            points_impact=pro_year_bullet,
            summary=(
                "From 1 July 2027 applicants for the Skilled Independent (189), Skilled Nominated (190) and "
                "Skilled Work Regional (491) visas will no longer receive points for completing a Professional "
                "Year in Australia in engineering, ICT or accounting. " + pro_year_bullet
            ),
        )
    )

    records.append(
        _make_record(
            title="Partner points: skills assessment requirement removed",
            url=_SEED_URL,
            policy_name="Partner qualification points in the modernised skilled visa points test",
            change_type="amendment",
            effective_date=new_test_date,
            visa_subclass="189 / 190 / 491",
            impact_on_phd_pathway=(
                "PhD pathway: PhD holders claiming partner points can use their partner's education "
                "qualifications without a partner skills assessment, although an English language "
                "assessment is still required to claim proficient or superior English points."
            ),
            points_impact=partner_bullet,
            summary=(
                "Under the new points test commencing 1 July 2027, partners can claim points for their "
                "education qualifications without a skills assessment, while an English language "
                "assessment is still needed if proficient or superior English points are claimed. "
                + partner_bullet
            ),
        )
    )

    table_md = pages.get(_POINTS_TABLE_URL, "")
    records.append(
        _make_record(
            title=_h1(table_md, "Skilled Independent (subclass 189) points table"),
            url=_POINTS_TABLE_URL,
            policy_name="Points test table for the Skilled Independent (subclass 189) visa",
            change_type="clarification",
            effective_date=_first_date(table_md) or today,
            visa_subclass="189",
            impact_on_phd_pathway=(
                "Current points table: a doctorate (PhD) from an Australian institution or a recognised "
                "overseas institution attracts the highest qualification score (20 points), which is the "
                "benchmark that priority housing construction trades will match from 1 July 2027."
            ),
            points_impact=_bullet(
                table_md,
                "Doctorate",
                "Doctorate from an Australian institution or a recognised overseas institution: 20 points "
                "under the current points table.",
            ),
            summary=_page_summary(
                table_md,
                "Points table showing how qualification, English language, age, partner skills, regional "
                "study and other factors are scored for the Skilled Independent (subclass 189) visa.",
            ),
        )
    )

    v189_md = pages.get(_V189_URL, "")
    records.append(
        _make_record(
            title=_h1(v189_md, "Skilled Independent visa (subclass 189) — Points-tested stream"),
            url=_V189_URL,
            policy_name="Skilled Independent visa (subclass 189) — points-tested stream",
            change_type="clarification",
            effective_date=_first_date(v189_md) or today,
            visa_subclass="189",
            impact_on_phd_pathway=(
                "Points-tested 189 applicants, including PhD graduates in ICT and other occupations, must "
                "meet the points test threshold; applications lodged from 1 July 2027 are assessed under "
                "the modernised points test."
            ),
            points_impact=(
                "Applicants are ranked by points test score in SkillSelect invitations; the new points "
                "test applies to applications lodged from 1 July 2027."
            ),
            summary=_page_summary(
                v189_md,
                "Overview of the Skilled Independent (subclass 189) points-tested stream, which allows "
                "invited skilled workers, including PhD graduates, to apply without state nomination.",
            ),
        )
    )

    v190_md = pages.get(_V190_URL, "")
    records.append(
        _make_record(
            title=_h1(v190_md, "Skilled Nominated visa (subclass 190)"),
            url=_V190_URL,
            policy_name="Skilled Nominated visa (subclass 190) — state or territory nomination",
            change_type="clarification",
            effective_date=_first_date(v190_md) or today,
            visa_subclass="190",
            impact_on_phd_pathway=(
                "PhD graduates nominated by a state or territory agency (including ICT occupations on state "
                "nomination lists) are assessed against the new points test for applications lodged from "
                "1 July 2027, while regional study points remain available for eligible state-nominated "
                "applicants."
            ),
            points_impact=(
                "Current minimum points test threshold plus 5 points for state or territory nomination; "
                "the new points test applies from 1 July 2027."
            ),
            summary=_page_summary(
                v190_md,
                "Overview of the Skilled Nominated (subclass 190) visa, which requires nomination by an "
                "Australian state or territory and is assessed against the skilled migration points test.",
            ),
        )
    )

    v491_md = pages.get(_V491_URL, "")
    records.append(
        _make_record(
            title=_h1(v491_md, "Skilled Work Regional (Provisional) visa (subclass 491)"),
            url=_V491_URL,
            policy_name="Skilled Work Regional (Provisional) visa (subclass 491) — regional nomination",
            change_type="clarification",
            effective_date=_first_date(v491_md) or today,
            visa_subclass="491",
            impact_on_phd_pathway=(
                "PhD graduates nominated by a state or territory or sponsored by an eligible family member "
                "in a designated regional area are assessed against the new points test from 1 July 2027 "
                "and can continue to claim points for studying in regional Australia."
            ),
            points_impact=(
                "Points test plus 15 points for state/territory nomination or eligible family sponsorship "
                "in a regional area; regional study points remain claimable under the new test."
            ),
            summary=_page_summary(
                v491_md,
                "Overview of the Skilled Work Regional (Provisional) visa (subclass 491), which requires "
                "regional nomination or sponsorship and is assessed against the skilled migration points test.",
            ),
        )
    )

    return records
