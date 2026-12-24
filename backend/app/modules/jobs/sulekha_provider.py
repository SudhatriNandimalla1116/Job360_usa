"""Config-gated Sulekha Local Jobs Publisher XML API Adapter (no scraping, approval-required).

Official publisher program: https://localjobs.sulekha.com/publishers
Because Sulekha does not publish its XML endpoint URL, parameter names, or final XML schema
publicly, this adapter stays DISABLED until SULEKHA_API_KEY and SULEKHA_XML_API_URL are
configured in backend/.env following publisher approval.
"""
from __future__ import annotations

import asyncio
import hashlib
import os
import re
import xml.etree.ElementTree as ET
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import urlparse

import httpx

from app.core.config import settings
from app.core.logging import logger
from app.modules.jobs.aggregators import (
    _normalize_apply_url,
    _normalize_usa_location,
    _normalize_whitespace,
    _parse_jooble_salary,
    _parse_retry_after_seconds,
    _redact_secret,
    is_usa_job,
    parse_posted_at,
    strip_html,
)

SULEKHA_BASE_URL = "https://localjobs.sulekha.com"
SULEKHA_PUBLISHERS_URL = "https://localjobs.sulekha.com/publishers"

# 8 technical + 10 non-technical requested USA categories
SULEKHA_USA_CATEGORY_QUERIES: Tuple[Tuple[str, str], ...] = (
    # Technical (8)
    ("Technical", "Java Developer"),
    ("Technical", "Python Developer"),
    ("Technical", "Software Engineer"),
    ("Technical", "Web Developer"),
    ("Technical", ".NET Developer"),
    ("Technical", "Data Analyst"),
    ("Technical", "DevOps Engineer"),
    ("Technical", "QA Engineer"),
    # Non-Technical (10)
    ("Non-Technical", "Sales"),
    ("Non-Technical", "Marketing"),
    ("Non-Technical", "Accounting"),
    ("Non-Technical", "Finance"),
    ("Non-Technical", "Healthcare"),
    ("Non-Technical", "Hospitality"),
    ("Non-Technical", "Administration"),
    ("Non-Technical", "Customer Support"),
    ("Non-Technical", "Education"),
    ("Non-Technical", "Logistics"),
)


def get_sulekha_config() -> Dict[str, str]:
    """Read approved Sulekha publisher XML API configuration from settings/environment."""
    return {
        "api_key": (getattr(settings, "SULEKHA_API_KEY", "") or os.getenv("SULEKHA_API_KEY", "")).strip(),
        "api_url": (getattr(settings, "SULEKHA_XML_API_URL", "") or os.getenv("SULEKHA_XML_API_URL", "")).strip(),
        "publisher_id": (getattr(settings, "SULEKHA_PUBLISHER_ID", "") or os.getenv("SULEKHA_PUBLISHER_ID", "")).strip(),
        "api_key_param": (
            getattr(settings, "SULEKHA_API_KEY_PARAM", "") or os.getenv("SULEKHA_API_KEY_PARAM", "apikey")
        ).strip() or "apikey",
        "api_key_header": (
            getattr(settings, "SULEKHA_API_KEY_HEADER", "") or os.getenv("SULEKHA_API_KEY_HEADER", "")
        ).strip(),
    }


def is_sulekha_configured() -> bool:
    """Return True only when approved API key AND official XML endpoint URL are configured."""
    cfg = get_sulekha_config()
    if not cfg["api_key"] or not cfg["api_url"]:
        return False
    parsed = urlparse(cfg["api_url"])
    return parsed.scheme == "https" and bool(parsed.netloc)


def _strip_ns(tag: str) -> str:
    return tag.split("}", 1)[-1].lower() if "}" in tag else tag.lower()


def _child_map(elem: ET.Element) -> Dict[str, str]:
    data: Dict[str, str] = {}
    for child in list(elem):
        key = _strip_ns(child.tag)
        val = (child.text or "").strip()
        if key == "link" and not val:
            val = (child.attrib.get("href") or "").strip()
        if val and key not in data:
            data[key] = val
    return data


def _first_field(fields: Dict[str, str], *names: str) -> str:
    for n in names:
        val = fields.get(n.lower())
        if val:
            return val
    return ""


def _infer_employment_type(raw: str, title: str) -> str:
    blob = f"{raw} {title}".lower()
    if any(t in blob for t in ("intern", "internship", "co-op")):
        return "Internship"
    if any(t in blob for t in ("part-time", "part time")):
        return "Part-time"
    if any(t in blob for t in ("contract", "contractor", "temp", "freelance", "c2c")):
        return "Contract"
    return "Full-time"


def parse_sulekha_xml(
    xml_text: str,
    *,
    category: str = "",
    stats: Optional[Dict[str, Any]] = None,
) -> List[Dict[str, Any]]:
    """Parse Sulekha publisher XML job feed into normalized Job360 USA job dicts.

    Uses defensive tag matching compatible with standard publisher XML schemas
    (<job>, <item>, <entry>, <result>). Never fabricates missing dates or URLs.
    """
    if stats is not None:
        stats.setdefault("raw_fetched", 0)
        stats.setdefault("skipped_non_usa", 0)
        stats.setdefault("skipped_invalid", 0)
        stats.setdefault("skipped_duplicates", 0)

    if not xml_text or not xml_text.strip():
        return []

    try:
        root = ET.fromstring(xml_text)
    except ET.ParseError as exc:
        if stats is not None:
            stats["api_failures"] = stats.get("api_failures", 0) + 1
        logger.warning(f"Sulekha XML parse error: {exc}")
        return []

    candidates = [e for e in root.iter() if _strip_ns(e.tag) in ("job", "item", "entry", "result")]
    # Ignore container nodes that contain nested job nodes
    leaf_jobs: List[ET.Element] = []
    for elem in candidates:
        has_nested = any(_strip_ns(c.tag) in ("job", "item", "entry", "result") for c in list(elem))
        if not has_nested:
            leaf_jobs.append(elem)

    items: List[Dict[str, Any]] = []
    seen_ids: set[str] = set()
    seen_urls: set[str] = set()

    for elem in leaf_jobs:
        if stats is not None:
            stats["raw_fetched"] += 1
        fields = _child_map(elem)

        title = _normalize_whitespace(strip_html(_first_field(fields, "title", "jobtitle", "position")))
        raw_url = _first_field(fields, "apply_url", "applyurl", "url", "link", "joburl")
        source_url = _normalize_apply_url(raw_url)
        if not title or not source_url:
            if stats is not None:
                stats["skipped_invalid"] += 1
            continue

        company = _normalize_whitespace(
            strip_html(_first_field(fields, "company", "companyname", "employer", "organization"))
        ) or "Company"

        city = _first_field(fields, "city")
        state = _first_field(fields, "state", "region")
        country = _first_field(fields, "country", "countrycode")
        raw_loc = _first_field(fields, "location", "formattedlocation", "joblocation")
        if not raw_loc:
            loc_parts = [p for p in (city, state, country) if p]
            raw_loc = ", ".join(loc_parts)
        raw_loc = _normalize_whitespace(strip_html(raw_loc))

        desc = _normalize_whitespace(
            strip_html(_first_field(fields, "description", "snippet", "summary", "body"))
        ) or f"{title} at {company} ({raw_loc or 'USA'})."

        remote_raw = _first_field(fields, "remote", "isremote", "workmode", "workplacetype").lower()
        is_remote = (
            remote_raw in ("true", "1", "yes", "remote")
            or "remote" in f"{title} {raw_loc}".lower()
        )
        work_mode = "Hybrid" if "hybrid" in f"{remote_raw} {title} {raw_loc}".lower() else (
            "Remote" if is_remote else "On-site"
        )

        # Strict USA validation (do not admit India/foreign rows into USA pipeline)
        if not is_usa_job(raw_loc, country, title, is_remote=is_remote, description=desc):
            if stats is not None:
                stats["skipped_non_usa"] += 1
            continue

        loc_norm = _normalize_usa_location(raw_loc or ("Remote, USA" if is_remote else "United States"))

        raw_id = _first_field(fields, "id", "jobid", "jobkey", "guid", "referencenumber", "reqid")
        if not raw_id:
            raw_id = hashlib.md5(source_url.lower().encode("utf-8")).hexdigest()[:16]
        provider_job_id = f"sulekha:{re.sub(r'[^a-zA-Z0-9._:-]+', '-', raw_id).strip('-')}"[:180]
        url_key = source_url.lower().split("?", 1)[0].rstrip("/")

        if provider_job_id in seen_ids or url_key in seen_urls:
            if stats is not None:
                stats["skipped_duplicates"] += 1
            continue
        seen_ids.add(provider_job_id)
        seen_urls.add(url_key)

        sal_text = _first_field(fields, "salary", "compensation", "pay", "salaryrange")
        s_min, s_max = _parse_jooble_salary(sal_text) if sal_text else (None, None)

        posted_raw = _first_field(fields, "posted_at", "postedat", "date", "dateposted", "pubdate", "updated")
        posted_at = parse_posted_at(posted_raw) if posted_raw else None
        deadline_raw = _first_field(fields, "expirationdate", "expires_at", "valid_through", "application_deadline", "deadline")
        emp_raw = _first_field(fields, "jobtype", "employmenttype", "employment_type", "type")

        item: Dict[str, Any] = {
            "company": company[:255],
            "domain": "sulekha.com",
            "source_name": "Sulekha Jobs",
            "source_type": "FEED",
            "source_base_url": SULEKHA_BASE_URL,
            "provider_job_id": provider_job_id,
            "title": title[:255],
            "location": loc_norm[:255],
            "is_remote": is_remote,
            "work_mode": work_mode,
            "employment_type": _infer_employment_type(emp_raw, title),
            "salary_min": s_min,
            "salary_max": s_max,
            "source_url": source_url[:1000],
            "description": desc[:3500],
            "posted_at": posted_at,
            "application_deadline": deadline_raw or None,
        }
        if category:
            item["category"] = category
        items.append(item)

    return items


async def fetch_sulekha_usa(
    client: httpx.AsyncClient,
    keyword: str,
    api_key: str,
    api_url: str,
    *,
    publisher_id: str = "",
    api_key_param: str = "apikey",
    api_key_header: str = "",
    location: str = "United States",
    page: int = 1,
    page_size: int = 50,
    max_retries: int = 2,
    request_timeout: float = 25.0,
    category: str = "",
    stats: Optional[Dict[str, Any]] = None,
) -> List[Dict[str, Any]]:
    """Fetch USA listings from an approved Sulekha Job Search XML API endpoint (no scraping)."""
    if stats is not None:
        for k in (
            "requests_made",
            "raw_fetched",
            "valid_usa",
            "skipped_non_usa",
            "skipped_invalid",
            "skipped_duplicates",
            "api_failures",
            "rate_limit_errors",
        ):
            stats.setdefault(k, 0)

    clean_key = (api_key or "").strip()
    clean_url = (api_url or "").strip()
    if not clean_key or not clean_url:
        logger.info(
            "Sulekha Jobs skipped: publisher API credentials/endpoint not configured "
            f"(apply at {SULEKHA_PUBLISHERS_URL})"
        )
        return []

    parsed = urlparse(clean_url)
    if parsed.scheme != "https" or not parsed.netloc:
        if stats is not None:
            stats["api_failures"] += 1
        logger.warning("Sulekha Jobs skipped: SULEKHA_XML_API_URL must be a valid https:// URL")
        return []

    params: Dict[str, Any] = {
        "q": _normalize_whitespace(keyword),
        "l": _normalize_whitespace(location) or "United States",
        "country": "US",
        "page": max(1, int(page or 1)),
        "limit": max(1, min(100, int(page_size or 50))),
    }
    headers: Dict[str, str] = {"Accept": "application/xml, text/xml, */*"}
    if api_key_header:
        headers[api_key_header] = clean_key
    else:
        params[api_key_param or "apikey"] = clean_key
    if publisher_id:
        params["publisher"] = publisher_id.strip()

    timeout_cfg = httpx.Timeout(request_timeout, connect=10.0)
    resp: Optional[httpx.Response] = None
    for attempt in range(max(0, max_retries) + 1):
        if stats is not None:
            stats["requests_made"] += 1
        try:
            resp = await client.get(clean_url, params=params, headers=headers, timeout=timeout_cfg)
            if resp.status_code == 200:
                break
            if resp.status_code == 429:
                if stats is not None:
                    stats["rate_limit_errors"] += 1
                ra = _parse_retry_after_seconds(resp.headers.get("retry-after"))
                if attempt < max_retries and (ra is None or ra <= 15.0):
                    await asyncio.sleep(ra if ra is not None else min(10.0, 1.5 * (2 ** attempt)))
                    continue
                return []
            if resp.status_code in (500, 502, 503, 504) and attempt < max_retries:
                await asyncio.sleep(min(10.0, 1.5 * (2 ** attempt)))
                continue
            if stats is not None:
                stats["api_failures"] += 1
            safe_preview = _redact_secret(resp.text[:200], clean_key)
            logger.warning(f"Sulekha Jobs HTTP {resp.status_code} for '{keyword}': {safe_preview}")
            return []
        except Exception as exc:
            if attempt < max_retries:
                await asyncio.sleep(min(10.0, 1.5 * (2 ** attempt)))
                continue
            if stats is not None:
                stats["api_failures"] += 1
            logger.warning(f"Sulekha Jobs error for '{keyword}': {_redact_secret(repr(exc), clean_key)}")
            return []

    if resp is None or resp.status_code != 200:
        return []

    parsed_items = parse_sulekha_xml(resp.text, category=category, stats=stats)
    if stats is not None:
        stats["valid_usa"] += len(parsed_items)
    return parsed_items


async def collect_sulekha_usa_jobs(
    client: httpx.AsyncClient,
    *,
    queries: Optional[List[Tuple[str, str]]] = None,
    location: str = "United States",
    request_delay: float = 0.5,
    stats: Optional[Dict[str, Any]] = None,
) -> List[Dict[str, Any]]:
    """Fetch USA listings across all 18 Sulekha technical & non-technical categories."""
    cfg = get_sulekha_config()
    if stats is not None:
        for k in (
            "requests_made",
            "raw_fetched",
            "valid_usa",
            "skipped_non_usa",
            "skipped_invalid",
            "skipped_duplicates",
            "api_failures",
            "rate_limit_errors",
        ):
            stats.setdefault(k, 0)
        stats.setdefault("configured", is_sulekha_configured())

    if not is_sulekha_configured():
        logger.info(
            "Sulekha Jobs batch skipped: awaiting approved publisher API key and XML endpoint "
            f"(register at {SULEKHA_PUBLISHERS_URL})"
        )
        return []

    collected: List[Dict[str, Any]] = []
    seen_ids: set[str] = set()
    seen_urls: set[str] = set()
    for category, keyword in (queries or SULEKHA_USA_CATEGORY_QUERIES):
        q_stats: Dict[str, Any] = {}
        batch = await fetch_sulekha_usa(
            client,
            keyword=keyword,
            api_key=cfg["api_key"],
            api_url=cfg["api_url"],
            publisher_id=cfg["publisher_id"],
            api_key_param=cfg["api_key_param"],
            api_key_header=cfg["api_key_header"],
            location=location,
            category=category,
            stats=q_stats,
        )
        cross_dups = 0
        for item in batch:
            pid = item["provider_job_id"]
            uk = item["source_url"].lower().split("?", 1)[0].rstrip("/")
            if pid in seen_ids or uk in seen_urls:
                cross_dups += 1
                continue
            seen_ids.add(pid)
            seen_urls.add(uk)
            collected.append(item)
        if stats is not None:
            for k in (
                "requests_made",
                "raw_fetched",
                "skipped_non_usa",
                "skipped_invalid",
                "skipped_duplicates",
                "api_failures",
                "rate_limit_errors",
            ):
                stats[k] += q_stats.get(k, 0)
            stats["skipped_duplicates"] += cross_dups
        if request_delay > 0:
            await asyncio.sleep(request_delay)

    if stats is not None:
        stats["valid_usa"] = len(collected)
    return collected
