"""Dedicated SmartRecruiters Public Posting API Provider (keyless, disabled by default until validated).

Official API:
  List:   GET https://api.smartrecruiters.com/v1/companies/{companyIdentifier}/postings?country=us&limit=100&offset=0
  Detail: GET https://api.smartrecruiters.com/v1/companies/{companyIdentifier}/postings/{postingId}
"""
from __future__ import annotations

import asyncio
import random
from typing import Any, Dict, List, Optional, Set, Tuple

import httpx

from app.core.config import settings
from app.core.logging import logger
from app.modules.jobs.aggregators import (
    _normalize_apply_url,
    _normalize_usa_location,
    _normalize_whitespace,
    _parse_retry_after_seconds,
    is_usa_job,
    parse_posted_at,
    strip_html,
)

SMARTRECRUITERS_API_BASE = "https://api.smartrecruiters.com/v1/companies"
SMARTRECRUITERS_MAX_LIMIT = 100

# Live-verified USA employer identifiers (22 verified HTTP 200 with totalFound > 0 on 2026-12-23)
# Ordered across Hospitality, Healthcare, Utilities, Manufacturing, Logistics, Engineering, Finance, Tech & Construction
SMARTRECRUITERS_USA_BOARDS: Tuple[Tuple[str, str], ...] = (
    ("Equinox", "Hospitality & Wellness"),
    ("Eurofins", "Healthcare & Life Sciences"),
    ("Veolia", "Utilities & Environmental"),
    ("Wabtec", "Rail & Manufacturing"),
    ("Expeditors", "Logistics & Supply Chain"),
    ("boschgroup", "Manufacturing & Automotive"),
    ("SGS", "Testing & Engineering"),
    ("AveryDennison", "Manufacturing & Packaging"),
    ("Sixt", "Hospitality & Mobility"),
    ("Continental", "Manufacturing & Automotive"),
    ("WesternDigital", "Hardware & Semiconductors"),
    ("Freshworks", "Software & SaaS"),
    ("Experian", "Finance & Data"),
    ("NielsenIQ", "Analytics & Media"),
    ("Endava", "Software Engineering"),
    ("Canva", "Software & Design"),
    ("SaintGobain", "Construction Materials"),
    ("Accor", "Hospitality & Hotels"),
    ("TurnerConstruction", "Construction"),
    ("IronMountain", "Information Management"),
    ("Southwest", "Aviation & Travel"),
    ("RobertBosch", "Manufacturing & Automotive"),
)


def is_smartrecruiters_enabled() -> bool:
    """Keep SmartRecruiters disabled in scheduler until validation completes and flag is enabled."""
    return bool(getattr(settings, "USA_SMARTRECRUITERS_ENABLED", False))


def _backoff_delay(
    attempt: int,
    base_backoff: float = 1.0,
    max_backoff: float = 15.0,
    retry_after: Optional[float] = None,
    jitter: bool = True,
) -> float:
    cap = max(0.0, float(max_backoff))
    if cap == 0.0:
        return 0.0
    exp = min(cap, max(0.0, float(base_backoff)) * (2 ** max(0, attempt)))
    delay = max(retry_after, exp) if retry_after is not None else exp
    if jitter and delay > 0.0:
        delay += random.uniform(0.0, min(0.4, delay * 0.25))
    return min(cap, delay)


def _map_employment_type(raw_obj: Any, title: str) -> str:
    label = ""
    if isinstance(raw_obj, dict):
        label = str(raw_obj.get("label") or raw_obj.get("id") or "")
    elif raw_obj:
        label = str(raw_obj)
    blob = f"{label} {title}".lower()
    if any(t in blob for t in ("intern", "internship", "co-op")):
        return "Internship"
    if "part-time" in blob or "part time" in blob:
        return "Part-time"
    if any(t in blob for t in ("contract", "temporary", "temp", "freelance")):
        return "Contract"
    return "Full-time"


def _parse_compensation(comp: Any) -> Tuple[Optional[float], Optional[float]]:
    if not isinstance(comp, dict):
        return None, None
    currency = str(comp.get("currency") or "USD").strip().upper()
    if currency and currency != "USD":
        return None, None
    period = str(comp.get("period") or comp.get("interval") or "year").strip().lower()
    if "hour" in period:
        mult = 2080.0
    elif "month" in period:
        mult = 12.0
    elif "week" in period:
        mult = 52.0
    elif "day" in period:
        mult = 260.0
    else:
        mult = 1.0

    def _num(v: Any) -> Optional[float]:
        if v is None or v == "":
            return None
        try:
            n = float(str(v).replace(",", "").replace("$", "").strip())
            return round(n * mult, 2) if n > 0 else None
        except ValueError:
            return None

    smin = _num(comp.get("min"))
    smax = _num(comp.get("max"))
    if smin is not None and smax is not None and smin > smax:
        smin, smax = smax, smin
    if smin is not None and (smin < 10000 or smin > 1500000):
        smin = None
    if smax is not None and (smax < 10000 or smax > 1500000):
        smax = None
    return smin, smax


def _extract_description_from_detail(detail: Optional[Dict[str, Any]], fallback_title: str, company: str, loc: str) -> str:
    if isinstance(detail, dict):
        sections = (detail.get("jobAd") or {}).get("sections") or {}
        if isinstance(sections, dict):
            parts: List[str] = []
            for key in ("jobDescription", "qualifications", "additionalInformation", "companyDescription"):
                sec = sections.get(key)
                if isinstance(sec, dict) and sec.get("text"):
                    clean = _normalize_whitespace(strip_html(str(sec["text"])))
                    if clean:
                        title_hdr = str(sec.get("title") or "").strip()
                        parts.append(f"{title_hdr}: {clean}" if title_hdr and key != "jobDescription" else clean)
            if parts:
                return " ".join(parts)[:3500]
    return f"{fallback_title} at {company} ({loc}). Official employer posting on SmartRecruiters."


def normalize_smartrecruiters_posting(
    listing: Dict[str, Any],
    company_identifier: str,
    detail: Optional[Dict[str, Any]] = None,
    industry: str = "",
) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
    """Normalize a SmartRecruiters listing (+ optional detail) into Job360 schema.

    Returns (normalized_item, None) on success or (None, skip_reason) on rejection.
    """
    if not isinstance(listing, dict):
        return None, "invalid"

    # Active and public visibility checks
    if isinstance(detail, dict) and detail.get("active") is False:
        return None, "inactive"
    visibility = str((detail or listing).get("visibility") or "PUBLIC").strip().upper()
    if visibility and visibility not in ("PUBLIC", "GLOBAL"):
        return None, "inactive"

    posting_id = str((detail or listing).get("id") or listing.get("id") or "").strip()
    title = _normalize_whitespace(strip_html(str((detail or listing).get("name") or listing.get("name") or "")))
    if not posting_id or not title:
        return None, "invalid"

    loc_obj = (detail or {}).get("location") or listing.get("location") or {}
    if not isinstance(loc_obj, dict):
        loc_obj = {}
    country_code = str(loc_obj.get("country") or "").strip().lower()
    city = _normalize_whitespace(str(loc_obj.get("city") or ""))
    region = _normalize_whitespace(str(loc_obj.get("region") or ""))
    full_loc = _normalize_whitespace(str(loc_obj.get("fullLocation") or ""))
    is_remote = bool(loc_obj.get("remote")) or ("remote" in f"{title} {full_loc}".lower())
    is_hybrid = bool(loc_obj.get("hybrid")) or ("hybrid" in f"{title} {full_loc}".lower())
    work_mode = "Hybrid" if is_hybrid else ("Remote" if is_remote else "On-site")

    if not full_loc:
        parts = [p for p in (city, region, "United States" if country_code == "us" else country_code.upper()) if p]
        full_loc = ", ".join(parts)

    # Strict USA location check
    if country_code and country_code not in ("us", "usa", "united states"):
        return None, "non_usa"
    if not country_code and not is_usa_job(full_loc, "", title, is_remote=is_remote):
        return None, "non_usa"
    if not is_usa_job(full_loc, "US" if country_code == "us" else country_code, title, is_remote=is_remote):
        return None, "non_usa"

    comp_obj = (detail or {}).get("company") or listing.get("company") or {}
    company_name = _normalize_whitespace(
        strip_html(str(comp_obj.get("name") if isinstance(comp_obj, dict) else "") or company_identifier)
    ) or company_identifier

    raw_apply = (detail or {}).get("applyUrl") or (detail or {}).get("postingUrl") or ""
    raw_posting = (detail or {}).get("postingUrl") or f"https://jobs.smartrecruiters.com/{company_identifier}/{posting_id}"
    source_url = _normalize_apply_url(raw_posting, raw_apply)
    if not source_url:
        return None, "invalid"

    loc_norm = _normalize_usa_location(full_loc or ("Remote, USA" if is_remote else "United States"))
    desc = _extract_description_from_detail(detail, title, company_name, loc_norm)
    s_min, s_max = _parse_compensation((detail or {}).get("compensation") or listing.get("compensation"))
    released_raw = (detail or {}).get("releasedDate") or listing.get("releasedDate")
    posted_at = parse_posted_at(released_raw) if released_raw else None

    item: Dict[str, Any] = {
        "company": company_name[:255],
        "domain": f"{company_identifier.lower()}.com",
        "source_name": "SmartRecruiters",
        "source_type": "API",
        "source_base_url": "https://api.smartrecruiters.com",
        "provider_job_id": f"sr:{posting_id}"[:180],
        "title": title[:255],
        "location": loc_norm[:255],
        "is_remote": is_remote,
        "work_mode": work_mode,
        "employment_type": _map_employment_type((detail or listing).get("typeOfEmployment"), title),
        "salary_min": s_min,
        "salary_max": s_max,
        "source_url": source_url[:1000],
        "description": desc,
        "posted_at": posted_at,
    }
    if industry:
        item["category"] = industry
    return item, None


async def _get_json_with_retry(
    client: httpx.AsyncClient,
    url: str,
    *,
    params: Optional[Dict[str, Any]] = None,
    max_retries: int = 3,
    base_backoff: float = 1.0,
    max_backoff: float = 15.0,
    timeout_s: float = 20.0,
    jitter: bool = True,
    counters: Optional[Dict[str, int]] = None,
) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
    timeout_cfg = httpx.Timeout(timeout_s, connect=8.0)
    last_err: Optional[str] = None
    for attempt in range(max(0, max_retries) + 1):
        if counters is not None:
            counters["requests"] = counters.get("requests", 0) + 1
        try:
            resp = await client.get(url, params=params, timeout=timeout_cfg)
            if resp.status_code == 200:
                try:
                    data = resp.json()
                    return (data if isinstance(data, dict) else None), None
                except Exception:
                    if counters is not None:
                        counters["api_failures"] = counters.get("api_failures", 0) + 1
                    return None, "invalid_json"
            if resp.status_code == 429:
                if counters is not None:
                    counters["rate_limit_errors"] = counters.get("rate_limit_errors", 0) + 1
                ra = _parse_retry_after_seconds(resp.headers.get("retry-after"))
                if ra is not None and ra > max_backoff:
                    return None, f"http_429_retry_after_{int(ra)}s"
                if attempt < max_retries:
                    await asyncio.sleep(_backoff_delay(attempt, base_backoff, max_backoff, retry_after=ra, jitter=jitter))
                    continue
                return None, "http_429_retries_exhausted"
            if resp.status_code in (500, 502, 503, 504) and attempt < max_retries:
                await asyncio.sleep(_backoff_delay(attempt, base_backoff, max_backoff, jitter=jitter))
                continue
            if counters is not None and resp.status_code >= 500:
                counters["api_failures"] = counters.get("api_failures", 0) + 1
            return None, f"http_{resp.status_code}"
        except (httpx.ReadTimeout, httpx.ConnectTimeout, httpx.ConnectError, httpx.RemoteProtocolError) as exc:
            last_err = type(exc).__name__
            if attempt < max_retries:
                await asyncio.sleep(_backoff_delay(attempt, base_backoff, max_backoff, jitter=jitter))
                continue
            if counters is not None:
                counters["api_failures"] = counters.get("api_failures", 0) + 1
            return None, last_err
        except Exception as exc:
            if counters is not None:
                counters["api_failures"] = counters.get("api_failures", 0) + 1
            return None, type(exc).__name__
    return None, last_err or "request_failed"


async def fetch_smartrecruiters_employer(
    client: httpx.AsyncClient,
    company_identifier: str,
    *,
    industry: str = "",
    limit: int = SMARTRECRUITERS_MAX_LIMIT,
    max_pages: int = 20,
    fetch_details: bool = True,
    detail_concurrency: int = 4,
    skip_detail_ids: Optional[Set[str]] = None,
    request_delay: float = 0.15,
    max_retries: int = 3,
    base_backoff_seconds: float = 1.0,
    max_backoff_seconds: float = 15.0,
    jitter: bool = True,
) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
    """Fetch all USA postings for one SmartRecruiters employer with full offset pagination & optional detail fetch."""
    safe_limit = max(1, min(SMARTRECRUITERS_MAX_LIMIT, int(limit or SMARTRECRUITERS_MAX_LIMIT)))
    safe_max_pages = max(1, int(max_pages or 1))
    counters: Dict[str, int] = {"requests": 0, "api_failures": 0, "rate_limit_errors": 0}
    raw_listings: List[Dict[str, Any]] = []
    seen_ids: Set[str] = set()
    total_found = 0
    offset = 0
    page_error: Optional[str] = None
    completed_cleanly = False
    employer_name = company_identifier

    base_url = f"{SMARTRECRUITERS_API_BASE}/{company_identifier}/postings"
    for _ in range(safe_max_pages):
        payload, err = await _get_json_with_retry(
            client,
            base_url,
            params={"country": "us", "limit": safe_limit, "offset": offset},
            max_retries=max_retries,
            base_backoff=base_backoff_seconds,
            max_backoff=max_backoff_seconds,
            jitter=jitter,
            counters=counters,
        )
        if err or payload is None:
            page_error = err or "empty_response"
            break
        try:
            total_found = max(total_found, int(payload.get("totalFound") or 0))
        except (TypeError, ValueError):
            pass
        content = payload.get("content") or []
        if not isinstance(content, list) or not content:
            if total_found == 0 or offset >= total_found:
                completed_cleanly = True
            break
        for row in content:
            if not isinstance(row, dict):
                continue
            rid = str(row.get("id") or "").strip()
            if rid and rid in seen_ids:
                continue
            if rid:
                seen_ids.add(rid)
            comp = row.get("company")
            if isinstance(comp, dict) and comp.get("name"):
                employer_name = str(comp["name"])
            raw_listings.append(row)
        offset += len(content)
        if total_found > 0 and offset >= total_found:
            completed_cleanly = True
            break
        if len(content) < safe_limit and (total_found == 0 or offset >= total_found):
            completed_cleanly = True
            break
        if request_delay > 0:
            await asyncio.sleep(request_delay)

    detail_fetched = 0
    detail_failed = 0
    skip_set = skip_detail_ids or set()
    details_by_id: Dict[str, Optional[Dict[str, Any]]] = {}

    if fetch_details and raw_listings:
        sem = asyncio.Semaphore(max(1, int(detail_concurrency)))

        async def _fetch_one_detail(pid: str) -> None:
            nonlocal detail_fetched, detail_failed
            async with sem:
                d_data, d_err = await _get_json_with_retry(
                    client,
                    f"{base_url}/{pid}",
                    max_retries=min(2, max_retries),
                    base_backoff=base_backoff_seconds,
                    max_backoff=max_backoff_seconds,
                    jitter=jitter,
                    counters=counters,
                )
                if d_err or d_data is None:
                    detail_failed += 1
                    details_by_id[pid] = None
                else:
                    detail_fetched += 1
                    details_by_id[pid] = d_data

        pids_to_fetch = [
            str(r.get("id") or "").strip()
            for r in raw_listings
            if str(r.get("id") or "").strip() and f"sr:{str(r.get('id')).strip()}" not in skip_set
        ]
        if pids_to_fetch:
            await asyncio.gather(*(_fetch_one_detail(pid) for pid in pids_to_fetch))

    items: List[Dict[str, Any]] = []
    skipped_non_usa = 0
    skipped_inactive = 0
    skipped_invalid = 0
    skipped_duplicates = 0
    seen_urls: Set[str] = set()

    for row in raw_listings:
        pid = str(row.get("id") or "").strip()
        norm, reason = normalize_smartrecruiters_posting(
            row,
            company_identifier=company_identifier,
            detail=details_by_id.get(pid),
            industry=industry,
        )
        if norm is None:
            if reason == "non_usa":
                skipped_non_usa += 1
            elif reason == "inactive":
                skipped_inactive += 1
            else:
                skipped_invalid += 1
            continue
        uk = norm["source_url"].lower().split("?", 1)[0].rstrip("/")
        if uk in seen_urls:
            skipped_duplicates += 1
            continue
        seen_urls.add(uk)
        items.append(norm)

    status = "COMPLETE" if (completed_cleanly and not page_error) else ("PARTIAL" if raw_listings else "ERROR")
    emp_stats: Dict[str, Any] = {
        "identifier": company_identifier,
        "name": employer_name,
        "industry": industry,
        "status": status,
        "requests_made": counters["requests"],
        "total_found": total_found,
        "raw_fetched": len(raw_listings),
        "valid_usa": len(items),
        "skipped_non_usa": skipped_non_usa,
        "skipped_inactive": skipped_inactive,
        "skipped_invalid": skipped_invalid,
        "skipped_duplicates": skipped_duplicates,
        "detail_fetched": detail_fetched,
        "detail_failed": detail_failed,
        "api_failures": counters["api_failures"],
        "rate_limit_errors": counters["rate_limit_errors"],
        "error": page_error,
        "complete_prefix": f"jobs.smartrecruiters.com/{company_identifier.lower()}/" if status == "COMPLETE" else None,
    }
    logger.info(
        f"SmartRecruiters ({company_identifier}) | status={status} total_found={total_found} "
        f"raw={len(raw_listings)} valid={len(items)} details={detail_fetched}/{detail_fetched + detail_failed} "
        f"inactive={skipped_inactive} non_usa={skipped_non_usa} rl={counters['rate_limit_errors']} err={page_error}"
    )
    return items, emp_stats


async def collect_smartrecruiters_usa_jobs(
    client: httpx.AsyncClient,
    *,
    boards: Optional[Tuple[Tuple[str, str], ...]] = None,
    limit: int = SMARTRECRUITERS_MAX_LIMIT,
    max_pages_per_board: int = 20,
    fetch_details: bool = True,
    detail_concurrency: int = 4,
    skip_detail_ids: Optional[Set[str]] = None,
    request_delay: float = 0.15,
    inter_board_delay: float = 0.3,
    stats: Optional[Dict[str, Any]] = None,
) -> List[Dict[str, Any]]:
    """Collect USA postings across all verified SmartRecruiters employer identifiers with cross-board dedup."""
    if stats is not None:
        for k in (
            "requests_made",
            "boards_checked",
            "boards_complete",
            "boards_partial",
            "boards_failed",
            "raw_fetched",
            "valid_usa",
            "skipped_non_usa",
            "skipped_inactive",
            "skipped_invalid",
            "skipped_duplicates",
            "detail_fetched",
            "detail_failed",
            "api_failures",
            "rate_limit_errors",
        ):
            stats.setdefault(k, 0)
        stats.setdefault("complete_boards", [])
        stats.setdefault("employer_results", [])

    board_list = tuple(boards or SMARTRECRUITERS_USA_BOARDS)
    collected: List[Dict[str, Any]] = []
    seen_ids: Set[str] = set()
    seen_urls: Set[str] = set()

    for idx, (slug, industry) in enumerate(board_list):
        batch, emp_stats = await fetch_smartrecruiters_employer(
            client,
            slug,
            industry=industry,
            limit=limit,
            max_pages=max_pages_per_board,
            fetch_details=fetch_details,
            detail_concurrency=detail_concurrency,
            skip_detail_ids=skip_detail_ids,
            request_delay=request_delay,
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
            stats["boards_checked"] += 1
            if emp_stats["status"] == "COMPLETE":
                stats["boards_complete"] += 1
                if emp_stats.get("complete_prefix"):
                    stats["complete_boards"].append(emp_stats["complete_prefix"])
            elif emp_stats["status"] == "PARTIAL":
                stats["boards_partial"] += 1
            else:
                stats["boards_failed"] += 1
            for k in (
                "requests_made",
                "raw_fetched",
                "skipped_non_usa",
                "skipped_inactive",
                "skipped_invalid",
                "skipped_duplicates",
                "detail_fetched",
                "detail_failed",
                "api_failures",
                "rate_limit_errors",
            ):
                stats[k] += emp_stats.get(k, 0)
            stats["skipped_duplicates"] += cross_dups
            stats["employer_results"].append(emp_stats)

        if inter_board_delay > 0 and idx + 1 < len(board_list):
            await asyncio.sleep(inter_board_delay)

    if stats is not None:
        stats["valid_usa"] = len(collected)
    return collected
