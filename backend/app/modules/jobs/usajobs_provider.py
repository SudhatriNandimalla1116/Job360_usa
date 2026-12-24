"""Dedicated USAJOBS Federal Vacancies API Provider (https://data.usajobs.gov/api/Search)."""
from __future__ import annotations

import asyncio
import os
import random
import re
from typing import Any, Dict, List, Optional, Tuple

import httpx

from app.core.config import settings
from app.core.logging import logger
from app.modules.jobs.aggregators import (
    _normalize_apply_url,
    _normalize_usa_location,
    _normalize_whitespace,
    _parse_retry_after_seconds,
    _redact_secret,
    is_usa_job,
    parse_posted_at,
    strip_html,
)

USAJOBS_ENDPOINT = "https://data.usajobs.gov/api/Search"
USAJOBS_HOST = "data.usajobs.gov"
USAJOBS_MAX_RESULTS_PER_PAGE = 500
USAJOBS_MAX_CONFIG_PAGES = 20


def _compute_backoff_seconds(
    attempt: int,
    base_backoff: float = 1.5,
    max_backoff: float = 20.0,
    retry_after: Optional[float] = None,
    jitter: bool = True,
) -> float:
    """Compute bounded exponential backoff with optional jitter, honoring Retry-After."""
    cap = max(0.0, float(max_backoff))
    if cap == 0.0:
        return 0.0
    exp = min(cap, max(0.0, float(base_backoff)) * (2 ** max(0, attempt)))
    delay = max(retry_after, exp) if retry_after is not None else exp
    if jitter and delay > 0.0:
        delay += random.uniform(0.0, min(0.5, delay * 0.25))
    return min(cap, delay)


def _record_query_failure(
    stats: Optional[Dict[str, Any]],
    *,
    category: str,
    keyword: str,
    page: int,
    attempts: int,
    reason: str,
) -> None:
    if stats is None:
        return
    stats.setdefault("failed_queries", []).append(
        {
            "category": category,
            "keyword": keyword,
            "page": page,
            "attempts": attempts,
            "reason": reason[:200],
        }
    )
    summary_parts = [
        f"{f['keyword']}(p{f['page']}):{f['reason']}"
        for f in stats["failed_queries"][:5]
    ]
    extra = len(stats["failed_queries"]) - len(summary_parts)
    if extra > 0:
        summary_parts.append(f"+{extra} more")
    stats["error_summary"] = "; ".join(summary_parts)[:480]

# Balanced technical and non-technical federal vacancy queries
USAJOBS_CATEGORY_QUERIES: Tuple[Tuple[str, str], ...] = (
    ("IT & Software", "Software Engineer"),
    ("IT & Software", "Information Technology"),
    ("Cybersecurity", "Cybersecurity"),
    ("Data & AI", "Data Science"),
    ("Engineering", "Engineer"),
    ("Healthcare", "Registered Nurse"),
    ("Healthcare", "Physician"),
    ("Finance & Accounting", "Accountant"),
    ("Finance & Accounting", "Financial Analyst"),
    ("Human Resources", "Human Resources"),
    ("Contracting & Acquisition", "Contract Specialist"),
    ("Logistics & Supply Chain", "Logistics"),
    ("Legal", "Attorney"),
    ("Administration & Operations", "Administrative"),
    ("Education", "Education"),
)


def get_usajobs_credentials() -> Tuple[str, str]:
    """Read USAJOBS API key and registered User-Agent email from settings/environment."""
    api_key = (getattr(settings, "USAJOBS_API_KEY", "") or os.getenv("USAJOBS_API_KEY", "")).strip()
    email = (
        getattr(settings, "USAJOBS_USER_AGENT_EMAIL", "") or os.getenv("USAJOBS_USER_AGENT_EMAIL", "")
    ).strip()
    return api_key, email


def is_usajobs_configured() -> bool:
    api_key, email = get_usajobs_credentials()
    return bool(api_key and email)


def build_usajobs_headers(api_key: str, user_agent_email: str) -> Dict[str, str]:
    """Build the exact authentication headers required by data.usajobs.gov."""
    return {
        "Host": USAJOBS_HOST,
        "User-Agent": user_agent_email.strip(),
        "Authorization-Key": api_key.strip(),
        "Accept": "application/json",
    }


def _parse_usajobs_salary(remuneration_list: Any) -> Tuple[Optional[float], Optional[float]]:
    """Normalize USAJOBS PositionRemuneration into annual USD (min, max) safely."""
    if not isinstance(remuneration_list, list) or not remuneration_list:
        return None, None
    first = remuneration_list[0]
    if not isinstance(first, dict):
        return None, None
    rate_code = str(first.get("RateIntervalCode") or "").strip().lower()
    multiplier_map = {
        "per year": 1.0,
        "pa": 1.0,
        "annual": 1.0,
        "per hour": 2080.0,
        "ph": 2080.0,
        "hourly": 2080.0,
        "per month": 12.0,
        "pm": 12.0,
        "per day": 260.0,
        "pd": 260.0,
        "bi-weekly": 26.0,
        "per bi-weekly": 26.0,
        "bw": 26.0,
    }
    if rate_code not in multiplier_map:
        # Skip "Without Compensation", "Fee Basis", "Student Stipend", etc.
        return None, None
    mult = multiplier_map[rate_code]

    def _to_num(val: Any) -> Optional[float]:
        if val is None or val == "":
            return None
        try:
            n = float(str(val).replace(",", "").replace("$", "").strip())
            return round(n * mult, 2) if n > 0 else None
        except ValueError:
            return None

    smin = _to_num(first.get("MinimumRange"))
    smax = _to_num(first.get("MaximumRange"))
    if smin is not None and smax is not None and smin > smax:
        smin, smax = smax, smin
    # Guard against nonsensical annual outliers
    if smin is not None and (smin < 10000 or smin > 1000000):
        smin = None
    if smax is not None and (smax < 10000 or smax > 1000000):
        smax = None
    return smin, smax


def _map_employment_type(descriptor: Dict[str, Any]) -> str:
    schedules = descriptor.get("PositionSchedule") or []
    offerings = descriptor.get("PositionOfferingType") or []
    sched_text = " ".join(str(s.get("Name") or "") for s in schedules if isinstance(s, dict)).lower()
    offer_text = " ".join(str(o.get("Name") or "") for o in offerings if isinstance(o, dict)).lower()
    title_low = str(descriptor.get("PositionTitle") or "").lower()
    blob = f"{sched_text} {offer_text} {title_low}"
    if any(tok in blob for tok in ("intern", "internship", "pathways")):
        return "Internship"
    if "part-time" in sched_text or "part time" in sched_text:
        return "Part-time"
    if any(tok in offer_text for tok in ("temporary", "term", "detail")):
        return "Contract"
    return "Full-time"


def _extract_location_and_remote(descriptor: Dict[str, Any]) -> Tuple[Optional[str], bool, str]:
    """Extract normalized USA location, is_remote, and work_mode; return (None, ...) for non-US posts."""
    user_area = descriptor.get("UserArea") or {}
    details = user_area.get("Details") or {}
    is_remote_ind = bool(details.get("RemoteIndicator"))
    telework_ok = bool(details.get("TeleworkEligible"))

    loc_display = _normalize_whitespace(str(descriptor.get("PositionLocationDisplay") or ""))
    loc_list = descriptor.get("PositionLocation") or []
    us_locs: List[str] = []
    non_us_only = False
    has_country_info = False

    if isinstance(loc_list, list) and loc_list:
        for loc in loc_list:
            if not isinstance(loc, dict):
                continue
            country = str(loc.get("CountryCode") or "").strip().lower()
            loc_name = _normalize_whitespace(str(loc.get("LocationName") or ""))
            if country:
                has_country_info = True
                if country in ("united states", "us", "usa", "u.s.", "puerto rico", "guam"):
                    if loc_name:
                        us_locs.append(loc_name)
                continue
            if loc_name and is_usa_job(loc_name, title=str(descriptor.get("PositionTitle") or "")):
                us_locs.append(loc_name)
        if has_country_info and not us_locs and not is_remote_ind:
            non_us_only = True

    if non_us_only:
        return None, False, "On-site"

    disp_low = loc_display.lower()
    is_remote = is_remote_ind or ("remote" in disp_low) or ("anywhere in the u.s." in disp_low)
    work_mode = "Remote" if is_remote else ("Hybrid" if telework_ok else "On-site")

    if "anywhere in the u.s." in disp_low:
        return "Remote, USA", True, "Remote"
    if loc_display and "multiple locations" not in disp_low and "location negotiable" not in disp_low:
        if us_locs or is_remote or is_usa_job(loc_display, title=str(descriptor.get("PositionTitle") or "")):
            return _normalize_usa_location(loc_display), is_remote, work_mode
    if us_locs:
        first_loc = us_locs[0]
        if len(us_locs) > 1 and "multiple" not in first_loc.lower():
            return _normalize_usa_location(first_loc), is_remote, work_mode
        return _normalize_usa_location(first_loc), is_remote, work_mode
    if is_remote:
        return "Remote, USA", True, "Remote"
    if "location negotiable" in disp_low or "multiple locations" in disp_low:
        return "Multiple Locations, USA", is_remote, work_mode
    return None, False, work_mode


def _build_description(descriptor: Dict[str, Any], agency: str, loc: str) -> str:
    user_area = descriptor.get("UserArea") or {}
    details = user_area.get("Details") or {}
    parts: List[str] = []

    job_summary = _normalize_whitespace(strip_html(str(details.get("JobSummary") or "")))
    if job_summary:
        parts.append(job_summary)

    major_duties = details.get("MajorDuties")
    if isinstance(major_duties, list) and major_duties:
        duties_txt = _normalize_whitespace(strip_html(" ".join(str(d) for d in major_duties[:10])))
        if duties_txt:
            parts.append(f"Major Duties: {duties_txt}")
    elif isinstance(major_duties, str) and major_duties.strip():
        parts.append(f"Major Duties: {_normalize_whitespace(strip_html(major_duties))}")

    qual = _normalize_whitespace(strip_html(str(descriptor.get("QualificationSummary") or "")))
    if qual:
        parts.append(f"Qualifications: {qual}")

    reqs = _normalize_whitespace(strip_html(str(details.get("Requirements") or "")))
    if reqs and len(" ".join(parts)) < 2600:
        parts.append(f"Requirements: {reqs}")

    edu = _normalize_whitespace(strip_html(str(details.get("Education") or "")))
    if edu and len(" ".join(parts)) < 3100:
        parts.append(f"Education: {edu}")

    if not parts:
        title = _normalize_whitespace(str(descriptor.get("PositionTitle") or "Federal Position"))
        parts.append(f"{title} at {agency} ({loc}). Official U.S. Federal Government vacancy via USAJOBS.")
    return " ".join(parts)[:3500]


def normalize_usajobs_item(raw_item: Dict[str, Any], category: str = "") -> Optional[Dict[str, Any]]:
    """Normalize a single SearchResultItems entry into the Job360 USA job dictionary schema."""
    if not isinstance(raw_item, dict):
        return None
    descriptor = raw_item.get("MatchedObjectDescriptor")
    if not isinstance(descriptor, dict):
        return None

    matched_id = str(raw_item.get("MatchedObjectId") or "").strip()
    pos_id = str(descriptor.get("PositionID") or "").strip()
    stable_id = matched_id or pos_id
    if not stable_id:
        return None

    title = _normalize_whitespace(strip_html(str(descriptor.get("PositionTitle") or "")))
    if not title:
        return None

    apply_uris = descriptor.get("ApplyURI") or []
    raw_apply = apply_uris[0] if isinstance(apply_uris, list) and apply_uris else ""
    source_url = _normalize_apply_url(raw_apply, str(descriptor.get("PositionURI") or ""))
    if not source_url:
        return None

    loc_norm, is_remote, work_mode = _extract_location_and_remote(descriptor)
    if not loc_norm:
        return None

    agency = _normalize_whitespace(
        strip_html(
            str(
                descriptor.get("OrganizationName")
                or descriptor.get("DepartmentName")
                or "U.S. Federal Government"
            )
        )
    )
    if not agency:
        agency = "U.S. Federal Government"

    dept = _normalize_whitespace(strip_html(str(descriptor.get("DepartmentName") or "")))
    salary_min, salary_max = _parse_usajobs_salary(descriptor.get("PositionRemuneration"))
    description = _build_description(descriptor, agency, loc_norm)
    if dept and dept.lower() != agency.lower() and dept.lower() not in description.lower():
        description = f"Agency: {agency} ({dept}). {description}"[:3500]

    posted_raw = descriptor.get("PublicationStartDate") or descriptor.get("PositionStartDate")
    posted_at = parse_posted_at(posted_raw) if posted_raw else None
    deadline_raw = descriptor.get("ApplicationCloseDate") or descriptor.get("PositionEndDate")

    item: Dict[str, Any] = {
        "company": agency[:255],
        "domain": "usajobs.gov",
        "source_name": "USAJOBS",
        "source_type": "API",
        "source_base_url": f"https://{USAJOBS_HOST}",
        "provider_job_id": f"usajobs:{stable_id}"[:180],
        "title": title[:255],
        "location": loc_norm[:255],
        "is_remote": is_remote,
        "work_mode": work_mode,
        "employment_type": _map_employment_type(descriptor),
        "salary_min": salary_min,
        "salary_max": salary_max,
        "source_url": source_url[:1000],
        "description": description,
        "posted_at": posted_at,
        "application_deadline": deadline_raw,
    }
    if category:
        item["category"] = category
    return item


def _init_stats(stats: Optional[Dict[str, Any]]) -> None:
    if stats is None:
        return
    for key in (
        "requests_made",
        "raw_fetched",
        "valid_usa",
        "skipped_non_usa",
        "skipped_invalid",
        "skipped_duplicates",
        "api_failures",
        "rate_limit_errors",
        "retries_used",
        "total_available",
    ):
        stats.setdefault(key, 0)
    stats.setdefault("quota_exhausted", False)
    stats.setdefault("retry_after_seconds", None)
    stats.setdefault("query_results", [])
    stats.setdefault("failed_queries", [])
    stats.setdefault("error_summary", None)


async def fetch_usajobs_usa(
    client: httpx.AsyncClient,
    keyword: str,
    api_key: str,
    user_agent_email: str,
    *,
    results_per_page: int = USAJOBS_MAX_RESULTS_PER_PAGE,
    max_pages: int = 2,
    date_posted: Optional[int] = None,
    max_retries: int = 3,
    request_delay: float = 0.4,
    base_backoff_seconds: float = 1.5,
    max_backoff_seconds: float = 20.0,
    request_timeout: float = 30.0,
    jitter: bool = True,
    category: str = "",
    stats: Optional[Dict[str, Any]] = None,
) -> List[Dict[str, Any]]:
    """Fetch and normalize federal USA jobs from https://data.usajobs.gov/api/Search with bounded backoff & telemetry."""
    clean_key = (api_key or "").strip()
    clean_email = (user_agent_email or "").strip()
    if not clean_key or not clean_email:
        logger.warning("USAJOBS skipped: missing API key or User-Agent email")
        return []

    _init_stats(stats)
    safe_rpp = max(1, min(USAJOBS_MAX_RESULTS_PER_PAGE, int(results_per_page or USAJOBS_MAX_RESULTS_PER_PAGE)))
    safe_max_pages = max(1, min(USAJOBS_MAX_CONFIG_PAGES, int(max_pages or 1)))
    safe_max_retries = max(0, min(6, int(max_retries)))
    headers = build_usajobs_headers(clean_key, clean_email)
    timeout_cfg = httpx.Timeout(request_timeout, connect=10.0)

    items: List[Dict[str, Any]] = []
    seen_ids: set[str] = set()
    seen_urls: set[str] = set()
    raw_seen = 0
    total_all = 0
    q_raw = 0
    q_req = 0
    q_retries = 0
    q_error: Optional[str] = None

    for page in range(1, safe_max_pages + 1):
        params: Dict[str, Any] = {
            "Keyword": _normalize_whitespace(keyword),
            "ResultsPerPage": safe_rpp,
            "Page": page,
            "Fields": "Full",
        }
        if date_posted is not None and 1 <= int(date_posted) <= 60:
            params["DatePosted"] = int(date_posted)

        resp: Optional[httpx.Response] = None
        page_attempts = 0
        for attempt in range(safe_max_retries + 1):
            q_req += 1
            page_attempts += 1
            if stats is not None:
                stats["requests_made"] += 1
            try:
                resp = await client.get(
                    USAJOBS_ENDPOINT,
                    params=params,
                    headers=headers,
                    timeout=timeout_cfg,
                )
                if resp.status_code == 200:
                    break
                if resp.status_code == 429:
                    if stats is not None:
                        stats["rate_limit_errors"] += 1
                    retry_after = _parse_retry_after_seconds(resp.headers.get("retry-after"))
                    if retry_after is not None and retry_after > max_backoff_seconds:
                        q_error = f"http_429_retry_after_{int(retry_after)}s"
                        if stats is not None:
                            stats["quota_exhausted"] = True
                            stats["retry_after_seconds"] = int(retry_after)
                        _record_query_failure(
                            stats, category=category, keyword=keyword, page=page, attempts=page_attempts, reason=q_error
                        )
                        logger.warning(f"USAJOBS rate-limited ({keyword}, p{page}): Retry-After={int(retry_after)}s")
                        resp = None
                        break
                    if attempt < safe_max_retries:
                        q_retries += 1
                        if stats is not None:
                            stats["retries_used"] += 1
                        delay = _compute_backoff_seconds(
                            attempt, base_backoff_seconds, max_backoff_seconds, retry_after=retry_after, jitter=jitter
                        )
                        await asyncio.sleep(delay)
                        continue
                    q_error = "http_429_retries_exhausted"
                    _record_query_failure(
                        stats, category=category, keyword=keyword, page=page, attempts=page_attempts, reason=q_error
                    )
                    logger.warning(f"USAJOBS HTTP 429 retries exhausted for '{keyword}' p{page}")
                    resp = None
                    break
                if resp.status_code in (401, 403):
                    q_error = f"http_{resp.status_code}_auth"
                    if stats is not None:
                        stats["api_failures"] += 1
                    _record_query_failure(
                        stats, category=category, keyword=keyword, page=page, attempts=page_attempts, reason=q_error
                    )
                    preview = _redact_secret(_redact_secret(resp.text[:200], clean_key), clean_email)
                    logger.warning(f"USAJOBS auth failed (HTTP {resp.status_code}) for '{keyword}': {preview}")
                    resp = None
                    break
                if resp.status_code in (500, 502, 503, 504) and attempt < safe_max_retries:
                    q_retries += 1
                    if stats is not None:
                        stats["retries_used"] += 1
                    delay = _compute_backoff_seconds(
                        attempt, base_backoff_seconds, max_backoff_seconds, jitter=jitter
                    )
                    await asyncio.sleep(delay)
                    continue
                q_error = f"http_{resp.status_code}"
                if stats is not None:
                    stats["api_failures"] += 1
                _record_query_failure(
                    stats, category=category, keyword=keyword, page=page, attempts=page_attempts, reason=q_error
                )
                logger.warning(f"USAJOBS HTTP {resp.status_code} for '{keyword}' p{page}")
                resp = None
                break
            except (httpx.ReadTimeout, httpx.ConnectTimeout, httpx.ConnectError, httpx.RemoteProtocolError) as exc:
                if attempt < safe_max_retries:
                    q_retries += 1
                    if stats is not None:
                        stats["retries_used"] += 1
                    delay = _compute_backoff_seconds(
                        attempt, base_backoff_seconds, max_backoff_seconds, jitter=jitter
                    )
                    await asyncio.sleep(delay)
                    continue
                q_error = f"{type(exc).__name__}"
                if stats is not None:
                    stats["api_failures"] += 1
                _record_query_failure(
                    stats, category=category, keyword=keyword, page=page, attempts=page_attempts, reason=q_error
                )
                err_safe = _redact_secret(_redact_secret(repr(exc), clean_key), clean_email)
                logger.warning(f"USAJOBS request error for '{keyword}' p{page}: {err_safe}")
                resp = None
                break
            except Exception as exc:
                q_error = f"{type(exc).__name__}"
                if stats is not None:
                    stats["api_failures"] += 1
                _record_query_failure(
                    stats, category=category, keyword=keyword, page=page, attempts=page_attempts, reason=q_error
                )
                err_safe = _redact_secret(_redact_secret(repr(exc), clean_key), clean_email)
                logger.warning(f"USAJOBS unexpected error for '{keyword}' p{page}: {err_safe}")
                resp = None
                break

        if resp is None or resp.status_code != 200:
            break

        try:
            payload = resp.json()
        except Exception as exc:
            q_error = "invalid_json"
            if stats is not None:
                stats["api_failures"] += 1
            _record_query_failure(
                stats, category=category, keyword=keyword, page=page, attempts=page_attempts, reason=q_error
            )
            logger.warning(f"USAJOBS invalid JSON for '{keyword}' p{page}: {exc}")
            break

        sr = payload.get("SearchResult") or {}
        if not isinstance(sr, dict):
            break
        try:
            total_all = int(sr.get("SearchResultCountAll") or 0)
        except (TypeError, ValueError):
            total_all = 0
        if stats is not None and total_all > stats["total_available"]:
            stats["total_available"] = total_all

        entries = sr.get("SearchResultItems") or []
        if not isinstance(entries, list) or not entries:
            break

        raw_seen += len(entries)
        q_raw += len(entries)
        if stats is not None:
            stats["raw_fetched"] += len(entries)

        for entry in entries:
            norm = normalize_usajobs_item(entry, category=category)
            if norm is None:
                if stats is not None:
                    # Distinguish non-US location skip vs invalid structure
                    desc = entry.get("MatchedObjectDescriptor") if isinstance(entry, dict) else None
                    if isinstance(desc, dict) and desc.get("PositionTitle") and desc.get("PositionLocation"):
                        stats["skipped_non_usa"] += 1
                    else:
                        stats["skipped_invalid"] += 1
                continue
            pid = norm["provider_job_id"]
            uk = norm["source_url"].lower().split("?", 1)[0].rstrip("/")
            if pid in seen_ids or (uk and uk in seen_urls):
                if stats is not None:
                    stats["skipped_duplicates"] += 1
                continue
            seen_ids.add(pid)
            if uk:
                seen_urls.add(uk)
            items.append(norm)

        if total_all > 0 and raw_seen >= total_all:
            break
        if len(entries) < safe_rpp:
            break
        if page < safe_max_pages and request_delay > 0:
            await asyncio.sleep(request_delay)

    if stats is not None:
        q_status = "OK" if not q_error else ("PARTIAL" if items else "FAILED")
        stats["valid_usa"] += len(items)
        stats["query_results"].append(
            {
                "category": category,
                "keyword": keyword,
                "status": q_status,
                "requests_made": q_req,
                "retries_used": q_retries,
                "raw_fetched": q_raw,
                "total_available": total_all,
                "valid_usa": len(items),
                "error": q_error,
            }
        )
    logger.info(
        f"USAJOBS ({keyword}) | req={q_req} retries={q_retries} raw={q_raw} "
        f"total_available={total_all} valid_usa={len(items)} err={q_error}"
    )
    return items


async def collect_usajobs_usa_jobs(
    client: httpx.AsyncClient,
    api_key: str,
    user_agent_email: str,
    *,
    queries: Optional[List[Tuple[str, str]]] = None,
    results_per_page: Optional[int] = None,
    max_pages_per_query: Optional[int] = None,
    request_delay: Optional[float] = None,
    max_retries: Optional[int] = None,
    base_backoff_seconds: Optional[float] = None,
    max_backoff_seconds: Optional[float] = None,
    stats: Optional[Dict[str, Any]] = None,
) -> List[Dict[str, Any]]:
    """Fetch federal vacancies across technical & non-technical categories with configurable limits & cross-query dedup."""
    _init_stats(stats)
    cfg_rpp = results_per_page if results_per_page is not None else int(getattr(settings, "USA_USAJOBS_RESULTS_PER_PAGE", 500))
    cfg_pages = max_pages_per_query if max_pages_per_query is not None else int(getattr(settings, "USA_USAJOBS_MAX_PAGES_PER_QUERY", 2))
    cfg_delay = request_delay if request_delay is not None else float(getattr(settings, "USA_USAJOBS_REQUEST_DELAY_SECONDS", 0.4))
    cfg_retries = max_retries if max_retries is not None else int(getattr(settings, "USA_USAJOBS_MAX_RETRIES", 3))
    cfg_base_bo = base_backoff_seconds if base_backoff_seconds is not None else float(getattr(settings, "USA_USAJOBS_BASE_BACKOFF_SECONDS", 1.5))
    cfg_max_bo = max_backoff_seconds if max_backoff_seconds is not None else float(getattr(settings, "USA_USAJOBS_MAX_BACKOFF_SECONDS", 20.0))

    plan = list(queries or USAJOBS_CATEGORY_QUERIES)
    collected: List[Dict[str, Any]] = []
    seen_ids: set[str] = set()
    seen_urls: set[str] = set()

    for category, keyword in plan:
        if stats is not None and stats.get("quota_exhausted"):
            break
        q_stats: Dict[str, Any] = {}
        batch = await fetch_usajobs_usa(
            client,
            keyword=keyword,
            api_key=api_key,
            user_agent_email=user_agent_email,
            results_per_page=cfg_rpp,
            max_pages=cfg_pages,
            max_retries=cfg_retries,
            request_delay=cfg_delay,
            base_backoff_seconds=cfg_base_bo,
            max_backoff_seconds=cfg_max_bo,
            category=category,
            stats=q_stats,
        )
        cross_dups = 0
        for item in batch:
            pid = item["provider_job_id"]
            uk = item["source_url"].lower().split("?", 1)[0].rstrip("/")
            if pid in seen_ids or (uk and uk in seen_urls):
                cross_dups += 1
                continue
            seen_ids.add(pid)
            if uk:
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
                "retries_used",
            ):
                stats[k] += q_stats.get(k, 0)
            stats["skipped_duplicates"] += cross_dups
            if q_stats.get("total_available", 0) > stats["total_available"]:
                stats["total_available"] = q_stats["total_available"]
            if q_stats.get("quota_exhausted"):
                stats["quota_exhausted"] = True
                stats["retry_after_seconds"] = q_stats.get("retry_after_seconds")
            stats["query_results"].extend(q_stats.get("query_results", []))
            if q_stats.get("failed_queries"):
                stats["failed_queries"].extend(q_stats["failed_queries"])
                summary_parts = [
                    f"{f['keyword']}(p{f['page']}):{f['reason']}"
                    for f in stats["failed_queries"][:5]
                ]
                extra = len(stats["failed_queries"]) - len(summary_parts)
                if extra > 0:
                    summary_parts.append(f"+{extra} more")
                stats["error_summary"] = "; ".join(summary_parts)[:480]
        if cfg_delay > 0:
            await asyncio.sleep(cfg_delay)

    if stats is not None:
        stats["valid_usa"] = len(collected)
    return collected
