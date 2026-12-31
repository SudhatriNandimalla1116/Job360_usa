"""Continuous USA Job Aggregation Scheduler, Upsert Engine & Freshness Telemetry."""
from __future__ import annotations

import asyncio
import json
import os
import re
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import urlparse

import httpx
from sqlalchemy import and_, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings
from app.core.database import AsyncSessionLocal
from app.core.logging import logger
from app.modules.jobs.aggregators import (
    ASHBY_USA_BOARDS,
    GREENHOUSE_USA_BOARDS,
    JOOBLE_USA_CATEGORY_QUERIES,
    LEVER_USA_BOARDS,
    WORKDAY_USA_BOARDS,
    _redact_secret,
    fetch_adzuna_usa,
    fetch_ashby_usa,
    fetch_greenhouse_usa,
    fetch_jooble_usa,
    fetch_jsearch_usa,
    fetch_lever_usa,
    fetch_workday_usa,
    is_india_job,
    is_usa_job,
)
from app.modules.jobs.availability import (
    evaluate_deadline_and_text,
    extract_deadline_from_text,
    parse_deadline_utc,
    revalidate_usa_deadlines,
)
from app.modules.jobs.compaction import compact_job_description
from app.modules.jobs.models import Company, Job, JobSource, JobSourceRef, UsaProviderSyncState
from app.modules.jobs.quality import (
    canonicalize_application_url,
    classify_recency,
    classify_remote_eligibility,
    extract_employer_domain,
    extract_external_req_id,
    fuzzy_title_similarity,
    is_promotional_or_evergreen_listing,
    is_valid_application_url,
    normalize_company_name,
    normalize_job_title,
    url_authority_rank,
)
from app.modules.jobs.service import (
    _get_or_create_company,
    _get_or_create_source,
    _normalize_dedup_url,
    make_canonical_dedup_key,
    make_dedup_hash,
)

BACKEND_DIR = Path(__file__).resolve().parents[3]
JOOBLE_STATE_FILE = BACKEND_DIR / ".jooble_usa_sync_state.json"

PROVIDER_CONFIGS: Tuple[Dict[str, Any], ...] = (
    {
        "key": "greenhouse",
        "display_name": "Greenhouse ATS",
        "base_url": "https://boards-api.greenhouse.io",
        "interval_attr": "USA_GREENHOUSE_INTERVAL_MINUTES",
        "default_interval": 360,
        "max_requests": len(GREENHOUSE_USA_BOARDS),
        "authoritative": True,
    },
    {
        "key": "lever",
        "display_name": "Lever ATS",
        "base_url": "https://api.lever.co",
        "interval_attr": "USA_LEVER_INTERVAL_MINUTES",
        "default_interval": 360,
        "max_requests": len(LEVER_USA_BOARDS) * 2,
        "authoritative": True,
    },
    {
        "key": "ashby",
        "display_name": "Ashby ATS",
        "base_url": "https://api.ashbyhq.com",
        "interval_attr": "USA_ASHBY_INTERVAL_MINUTES",
        "default_interval": 360,
        "max_requests": len(ASHBY_USA_BOARDS),
        "authoritative": True,
    },
    {
        "key": "workday",
        "display_name": "Workday ATS",
        "base_url": "https://myworkdayjobs.com",
        "interval_attr": "USA_WORKDAY_INTERVAL_MINUTES",
        "default_interval": 480,
        "max_requests": len(WORKDAY_USA_BOARDS) * 3,
        "authoritative": False,
    },
    {
        "key": "adzuna",
        "display_name": "Adzuna USA",
        "base_url": "https://api.adzuna.com",
        "interval_attr": "USA_ADZUNA_INTERVAL_MINUTES",
        "default_interval": 180,
        "max_requests": 12,
        "authoritative": False,
    },
    {
        "key": "jsearch",
        "display_name": "JSearch USA",
        "base_url": "https://jsearch.p.rapidapi.com",
        "interval_attr": "USA_JSEARCH_INTERVAL_MINUTES",
        "default_interval": 720,
        "max_requests": 4,
        "authoritative": False,
    },
    {
        "key": "jooble",
        "display_name": "Jooble USA",
        "base_url": "https://jooble.org",
        "interval_attr": "USA_JOOBLE_INTERVAL_MINUTES",
        "default_interval": 1440,
        "max_requests": 21,
        "authoritative": False,
    },
    {
        "key": "usajobs",
        "display_name": "USAJOBS",
        "base_url": "https://data.usajobs.gov",
        "interval_attr": "USA_USAJOBS_INTERVAL_MINUTES",
        "default_interval": 360,
        "max_requests": 30,
        "authoritative": False,
    },
    {
        "key": "sulekha",
        "display_name": "Sulekha Jobs",
        "base_url": "https://localjobs.sulekha.com",
        "interval_attr": "USA_SULEKHA_INTERVAL_MINUTES",
        "default_interval": 720,
        "max_requests": 18,
        "authoritative": False,
    },
    {
        "key": "smartrecruiters",
        "display_name": "SmartRecruiters",
        "base_url": "https://api.smartrecruiters.com",
        "interval_attr": "USA_SMARTRECRUITERS_INTERVAL_MINUTES",
        "default_interval": 480,
        "max_requests": 60,
        "authoritative": True,
    },
)

PROVIDER_MAP: Dict[str, Dict[str, Any]] = {cfg["key"]: cfg for cfg in PROVIDER_CONFIGS}

_ADZUNA_ROTATION_QUERIES: Tuple[str, ...] = (
    "Software Engineer",
    "Full Stack Developer",
    "Machine Learning Engineer",
    "Data Scientist",
    "Cloud Engineer",
    "DevOps Engineer",
    "Cybersecurity Engineer",
    "QA Automation Engineer",
    "Product Manager",
    "Business Analyst",
    "Financial Analyst",
    "Healthcare Analyst",
)

_JSEARCH_ROTATION_QUERIES: Tuple[str, ...] = (
    "Software Engineer",
    "Full Stack Developer",
    "Python Developer",
    "Data Scientist",
    "Cloud DevOps Engineer",
    "Cybersecurity Analyst",
    "Product Manager",
    "Business Analyst",
)


def _utcnow_naive() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def infer_work_mode(title: str, location: str, description: str, is_remote: bool) -> str:
    blob = f"{title or ''} {location or ''} {(description or '')[:500]}".lower()
    if "hybrid" in blob:
        return "Hybrid"
    if is_remote or "remote" in f"{title or ''} {location or ''}".lower():
        return "Remote"
    return "On-site"


def infer_employment_type(raw_type: Optional[str], title: str, description: str) -> str:
    raw = (raw_type or "").strip().lower()
    blob = f"{raw} {(title or '').lower()} {(description or '')[:300].lower()}"
    if any(tok in blob for tok in ("intern", "internship", "co-op")):
        return "Internship"
    if any(tok in raw for tok in ("contract", "freelance", "temp", "c2c")):
        return "Contract"
    if "part-time" in raw or "part time" in raw:
        return "Part-time"
    if "full-time" in raw or "full time" in raw or "fulltime" in raw or "permanent" in raw:
        return "Full-time"
    if re.search(r"\b(contract|contractor|c2c)\b", (title or "").lower()):
        return "Contract"
    if re.search(r"\bpart[\s-]*time\b", (title or "").lower()):
        return "Part-time"
    return "Full-time"


def derive_provider_job_id(item: Dict[str, Any], provider_key: str) -> Optional[str]:
    """Derive a stable provider/requisition ID from item fields or URL without guessing."""
    explicit = str(item.get("provider_job_id") or "").strip()
    if explicit:
        return explicit[:180]
    url = str(item.get("source_url") or "").strip()
    if not url:
        return None
    parsed = urlparse(url)
    path = parsed.path.rstrip("/")
    query = parsed.query
    if provider_key == "greenhouse":
        m = re.search(r"(?:gh_jid=)(\d+)", query) or re.search(r"/jobs/(\d+)", path)
        if m:
            return f"gh:{m.group(1)}"
    elif provider_key == "lever":
        m = re.search(r"/([0-9a-f]{8}-[0-9a-f-]{27})", path, re.IGNORECASE)
        if m:
            return f"lv:{m.group(1).lower()}"
    elif provider_key == "ashby":
        seg = path.rsplit("/", 1)[-1]
        if seg and len(seg) >= 12:
            return f"ab:{seg}"
    elif provider_key == "workday":
        if "/job/" in path:
            return f"wd:{path.rsplit('/job/', 1)[-1]}"[:180]
    elif provider_key == "adzuna":
        m = re.search(r"/land/ad/(\d+)", path)
        if m:
            return f"az:{m.group(1)}"
    elif provider_key == "jooble":
        m = re.search(r"/jdp/(-?\d+)", path)
        if m:
            return f"jb:{m.group(1)}"
    elif provider_key == "usajobs":
        m = re.search(r"/job/(\d+)", path, re.IGNORECASE)
        if m:
            return f"usajobs:{m.group(1)}"
    elif provider_key == "smartrecruiters":
        m = re.search(r"/(\d{8,})(?:-|$|/)", path)
        if m:
            return f"sr:{m.group(1)}"
    return None


def _is_provider_configured(provider_key: str) -> bool:
    if provider_key in ("greenhouse", "lever", "ashby", "workday"):
        return True
    if provider_key == "adzuna":
        aid = (settings.ADZUNA_APP_ID or os.getenv("ADZUNA_APP_ID", "")).strip()
        akey = (settings.ADZUNA_APP_KEY or os.getenv("ADZUNA_APP_KEY", "")).strip()
        return bool(aid and akey)
    if provider_key == "jsearch":
        return bool((settings.JSEARCH_RAPIDAPI_KEY or os.getenv("JSEARCH_RAPIDAPI_KEY", "")).strip())
    if provider_key == "jooble":
        return bool((settings.JOOBLE_API_KEY or os.getenv("JOOBLE_API_KEY", "")).strip())
    if provider_key == "usajobs":
        from app.modules.jobs.usajobs_provider import is_usajobs_configured
        return is_usajobs_configured()
    if provider_key == "sulekha":
        from app.modules.jobs.sulekha_provider import is_sulekha_configured
        return is_sulekha_configured()
    if provider_key == "smartrecruiters":
        from app.modules.jobs.smartrecruiters_provider import is_smartrecruiters_enabled
        return is_smartrecruiters_enabled()
    return False


def _read_jooble_cooldown() -> Optional[datetime]:
    if not JOOBLE_STATE_FILE.exists():
        return None
    try:
        data = json.loads(JOOBLE_STATE_FILE.read_text(encoding="utf-8"))
        raw = data.get("next_allowed_at_utc")
        if not raw:
            return None
        dt = datetime.fromisoformat(str(raw).replace("Z", "+00:00"))
        if dt.tzinfo is not None:
            dt = dt.astimezone(timezone.utc).replace(tzinfo=None)
        return dt
    except Exception:
        return None


def _write_jooble_cooldown(until_dt: datetime) -> None:
    try:
        data: Dict[str, Any] = {}
        if JOOBLE_STATE_FILE.exists():
            data = json.loads(JOOBLE_STATE_FILE.read_text(encoding="utf-8"))
        data["next_allowed_at_utc"] = until_dt.replace(tzinfo=timezone.utc).isoformat()
        JOOBLE_STATE_FILE.write_text(json.dumps(data, indent=2), encoding="utf-8")
    except Exception as exc:
        logger.warning(f"Failed to persist Jooble cooldown: {exc}")


async def ensure_provider_states(db: AsyncSession) -> None:
    """Create missing provider sync state rows and refresh configured flags without wiping history."""
    conn = await db.connection()
    await conn.run_sync(lambda sync_conn: UsaProviderSyncState.__table__.create(sync_conn, checkfirst=True))
    now = _utcnow_naive()
    jooble_cd = _read_jooble_cooldown()
    changed = False
    for cfg in PROVIDER_CONFIGS:
        key = cfg["key"]
        interval = int(getattr(settings, cfg["interval_attr"], cfg["default_interval"]))
        configured = _is_provider_configured(key)
        row = (
            await db.execute(select(UsaProviderSyncState).where(UsaProviderSyncState.provider == key))
        ).scalar_one_or_none()
        if row is None:
            is_adzuna_paused = key == "adzuna" and bool(getattr(settings, "USA_ADZUNA_PAUSED", False))
            status = "QUOTA_NEAR_LIMIT" if is_adzuna_paused else ("IDLE" if configured else "DISABLED")
            cd_until = jooble_cd if (key == "jooble" and jooble_cd and jooble_cd > now) else None
            if cd_until and not is_adzuna_paused:
                status = "COOLDOWN"
            used = int(getattr(settings, "USA_ADZUNA_MONTHLY_USED", 22))
            lim = int(getattr(settings, "USA_ADZUNA_MONTHLY_LIMIT", 25))
            rem_quota = f"{max(0, lim - used)}/{lim} monthly calls (paused)" if is_adzuna_paused else None
            paused_err = (
                f"Paused: {used}/{lim} monthly calls used (QUOTA_NEAR_LIMIT). Resume after quota renewal or plan upgrade."
                if is_adzuna_paused
                else None
            )
            row = UsaProviderSyncState(
                provider=key,
                display_name=cfg["display_name"],
                enabled=configured and not is_adzuna_paused,
                configured=configured,
                interval_minutes=interval,
                max_requests_per_run=cfg["max_requests"],
                status=status,
                cooldown_until=cd_until,
                remaining_quota=rem_quota,
                last_error=paused_err,
                next_scheduled_at=None if is_adzuna_paused else (cd_until or (now + timedelta(minutes=interval) if configured else None)),
            )
            db.add(row)
            changed = True
        else:
            if row.configured != configured:
                row.configured = configured
                changed = True
            if row.interval_minutes != interval:
                row.interval_minutes = interval
                changed = True
            if key == "adzuna" and bool(getattr(settings, "USA_ADZUNA_PAUSED", False)):
                used = int(getattr(settings, "USA_ADZUNA_MONTHLY_USED", 22))
                lim = int(getattr(settings, "USA_ADZUNA_MONTHLY_LIMIT", 25))
                rem_quota = f"{max(0, lim - used)}/{lim} monthly calls (paused)"
                paused_err = (
                    f"Paused: {used}/{lim} monthly calls used (QUOTA_NEAR_LIMIT). Resume after quota renewal or plan upgrade."
                )
                if row.enabled is not False:
                    row.enabled = False
                    changed = True
                if row.status != "QUOTA_NEAR_LIMIT":
                    row.status = "QUOTA_NEAR_LIMIT"
                    changed = True
                if row.remaining_quota != rem_quota:
                    row.remaining_quota = rem_quota
                    changed = True
                if row.last_error != paused_err:
                    row.last_error = paused_err
                    changed = True
                if row.next_scheduled_at is not None:
                    row.next_scheduled_at = None
                    changed = True
            elif key == "jooble" and jooble_cd and jooble_cd > now:
                if row.cooldown_until != jooble_cd:
                    row.cooldown_until = jooble_cd
                    changed = True
                if row.status != "RUNNING" and row.status != "COOLDOWN":
                    row.status = "COOLDOWN"
                    changed = True
                if row.next_scheduled_at is None or row.next_scheduled_at < jooble_cd:
                    row.next_scheduled_at = jooble_cd
                    changed = True
            elif not configured and row.status != "RUNNING" and row.status != "DISABLED":
                row.status = "DISABLED"
                changed = True
    if changed:
        await db.commit()


_US_STATE_CODE_RE = re.compile(
    r"\b(AL|AK|AZ|AR|CA|CO|CT|DE|DC|FL|GA|HI|ID|IL|IN|IA|KS|KY|LA|ME|MD|MA|MI|MN|MS|MO|MT|NE|NV|NH|NJ|NM|NY|NC|ND|OH|OK|OR|PA|RI|SC|SD|TN|TX|UT|VT|VA|WA|WV|WI|WY)\b"
)


def _extract_us_state_code(location: str) -> Optional[str]:
    if not location:
        return None
    m = _US_STATE_CODE_RE.search(location.upper())
    return m.group(1) if m else None


def _soft_city_key(company: str, title: str, location: str) -> Optional[str]:
    """Cross-provider city-normalized dedup key catching 'Austin, TX' vs 'Austin, Travis County' variants."""
    comp = re.sub(r"[^a-z0-9]+", " ", (company or "").lower()).strip()
    tit = re.sub(r"[^a-z0-9]+", " ", (title or "").lower()).strip()
    if not comp or not tit or not location:
        return None
    # Use full first comma-separated segment so multi-word cities ('San Francisco', 'New York') never collide
    first_seg = (location or "").split(",", 1)[0].lower()
    first_seg = re.sub(r"\b(greater|metro|area|city|county|usa|united states|u\.?s\.?a?\.?)\b", " ", first_seg)
    city = re.sub(r"[^a-z0-9]+", " ", first_seg).strip()
    if not city or len(city) < 3 or city in ("remote", "anywhere", "hybrid", "virtual", "multiple", "various"):
        return None
    return f"{comp}|{tit}|{city}"


_STICKY_CLOSURE_PREFIXES: Tuple[str, ...] = (
    "employer_text:",
    "page_confirmed_closed",
    "employer_page:",
    "confirmed_closed",
    "http_404",
    "http_410",
)


def is_sticky_closure(closure_reason: Optional[str]) -> bool:
    """Return True for employer-confirmed or explicit closed-page reasons that a feed listing must not override."""
    if not closure_reason:
        return False
    low = closure_reason.strip().lower()
    return any(low.startswith(prefix) for prefix in _STICKY_CLOSURE_PREFIXES)


async def upsert_usa_jobs(
    db: AsyncSession,
    items: List[Dict[str, Any]],
    provider_key: str,
    *,
    seen_full_board_hosts: Optional[List[str]] = None,
    batch_size: int = 500,
) -> Dict[str, Any]:
    """Insert new USA jobs in safe batches, update changed rows without resetting posted_at, and confirm closures."""
    cfg = PROVIDER_MAP.get(provider_key, {"display_name": provider_key, "base_url": None})
    provider_label = cfg["display_name"]
    default_base_url = cfg.get("base_url")
    now = _utcnow_naive()
    safe_batch = max(1, int(batch_size or 500))

    existing_jobs = (await db.execute(select(Job))).scalars().all()
    existing_companies = (await db.execute(select(Company))).scalars().all()
    existing_sources = (await db.execute(select(JobSource))).scalars().all()

    companies_by_name: Dict[str, Company] = {
        (c.name or "").strip().lower(): c for c in existing_companies if (c.name or "").strip()
    }
    sources_by_name: Dict[str, JobSource] = {
        (s.source_name or "").strip().lower(): s for s in existing_sources if (s.source_name or "").strip()
    }
    pending_companies: List[Company] = []
    pending_sources: List[JobSource] = []
    pending_jobs: List[Job] = []
    pending_source_refs: List[JobSourceRef] = []
    # Preload existing source-ref keys for this provider so re-syncs never insert duplicate rows
    existing_ref_rows = (
        await db.execute(
            select(
                JobSourceRef.job_id,
                JobSourceRef.provider_name,
                JobSourceRef.provider_job_id,
                JobSourceRef.source_url,
            ).where(func.lower(JobSourceRef.provider_name) == provider_label.lower())
        )
    ).all()
    seen_source_ref_keys: set[str] = {
        f"{r_jid}|{(r_pname or '').lower()}|{r_pjid or ''}|{canonicalize_application_url(r_surl or '')}"
        for r_jid, r_pname, r_pjid, r_surl in existing_ref_rows
    }

    def _get_company_cached(name: str, domain: str) -> Company:
        clean = (name or "Company").strip()[:255] or "Company"
        key = clean.lower()
        found = companies_by_name.get(key)
        if found is not None:
            return found
        comp_obj = Company(company_id=uuid.uuid4(), name=clean, domain=(domain or "")[:255] or None)
        companies_by_name[key] = comp_obj
        pending_companies.append(comp_obj)
        return comp_obj

    def _get_source_cached(name: str, s_type: str, base_url: Optional[str]) -> JobSource:
        clean = (name or provider_label).strip()[:100] or provider_label[:100]
        key = clean.lower()
        found = sources_by_name.get(key)
        if found is not None:
            return found
        allowed_type = s_type if s_type in ("API", "PARTNER", "FEED", "PROXY_SCRAPER") else "API"
        src_obj = JobSource(
            source_id=uuid.uuid4(),
            source_name=clean,
            source_type=allowed_type,
            base_url=(base_url or "")[:500] or None,
            is_active=True,
        )
        sources_by_name[key] = src_obj
        pending_sources.append(src_obj)
        return src_obj

    async def _flush_pending() -> None:
        if pending_companies:
            db.add_all(pending_companies)
            pending_companies.clear()
        if pending_sources:
            db.add_all(pending_sources)
            pending_sources.clear()
        if pending_jobs:
            db.add_all(pending_jobs)
            pending_jobs.clear()
        if pending_source_refs:
            db.add_all(pending_source_refs)
            pending_source_refs.clear()
        await db.flush()

    by_provider_id: Dict[str, Job] = {}
    by_url: Dict[str, Job] = {}
    by_req_id: Dict[str, Job] = {}
    by_domain_tl: Dict[str, Job] = {}
    by_emp_mode_tl: Dict[str, Job] = {}
    by_hash: Dict[str, Job] = {}
    by_canon: Dict[str, Job] = {}
    by_soft_city: Dict[str, Job] = {}
    by_emp_state: Dict[str, List[Job]] = {}

    for job in existing_jobs:
        if job.provider_name and job.provider_job_id:
            by_provider_id[f"{job.provider_name.lower()}|{job.provider_job_id}"] = job
        cu = job.canonical_url or canonicalize_application_url(job.source_url or "")
        if cu:
            by_url[cu] = job
        ext_req = getattr(job, "external_requisition_id", None)
        if ext_req:
            nc = normalize_company_name(job.company_name or "")
            by_req_id[f"{nc}|{ext_req.lower()}"] = job
        edom = extract_employer_domain(job.source_url or "")
        nt = normalize_job_title(job.title or "")
        nl = re.sub(r"[^a-z0-9]+", " ", (job.location or "").lower()).strip()
        if edom and nt and nl:
            by_domain_tl[f"{edom}|{nt}|{nl}"] = job
        nc_j = normalize_company_name(job.company_name or "")
        wt_j = (getattr(job, "workplace_type", None) or (job.work_mode or "")).upper()
        if nc_j and nt and nl:
            by_emp_mode_tl[f"{nc_j}|{nt}|{wt_j}|{nl}"] = job
            st_j = _extract_us_state_code(job.location or "") or ""
            by_emp_state.setdefault(f"{nc_j}|{st_j}", []).append(job)
        if job.deduplication_hash:
            by_hash[job.deduplication_hash] = job
        ck = make_canonical_dedup_key(job.company_name or "", job.title or "", job.location or "")
        if ck:
            by_canon[ck] = job
        sk = _soft_city_key(job.company_name or "", job.title or "", job.location or "")
        if sk:
            by_soft_city[sk] = job

    inserted = 0
    updated = 0
    reopened = 0
    closures_preserved = 0
    reopened_details: List[Dict[str, Any]] = []
    duplicates_skipped = 0
    country_skipped = 0
    promo_skipped = 0
    invalid_url_skipped = 0
    source_refs_added = 0
    seen_active_job_ids: set[str] = set()

    def _record_source_ref(target_job: Job, s_url: str, p_jid: Optional[str], ext_rid: Optional[str], reason: str, conf: float) -> None:
        nonlocal source_refs_added
        ref_key = f"{target_job.job_id}|{provider_label.lower()}|{p_jid or ''}|{canonicalize_application_url(s_url)}"
        if ref_key in seen_source_ref_keys:
            return
        seen_source_ref_keys.add(ref_key)
        pending_source_refs.append(
            JobSourceRef(
                ref_id=uuid.uuid4(),
                job_id=target_job.job_id,
                provider_name=provider_label,
                provider_job_id=p_jid,
                external_requisition_id=ext_rid,
                source_url=s_url[:1000],
                match_reason=reason[:120],
                match_confidence=round(conf, 3),
                first_seen_at=now,
                last_seen_at=now,
            )
        )
        source_refs_added += 1

    for item in items:
        title = (item.get("title") or "").strip()[:255]
        loc = (item.get("location") or "").strip()[:255]
        desc = (item.get("description") or "").strip()
        comp_name = (item.get("company") or "Company").strip()[:255]
        source_url = (item.get("source_url") or "").strip()[:1000]
        if not title or not source_url or not is_valid_application_url(source_url):
            invalid_url_skipped += 1
            continue

        is_promo, _promo_reason = is_promotional_or_evergreen_listing(title, desc)
        if is_promo:
            promo_skipped += 1
            continue

        rem_info = classify_remote_eligibility(
            title=title,
            location=loc,
            description=desc,
            is_remote_flag=bool(item.get("is_remote")),
            structured_workplace=str(item.get("work_mode") or item.get("workplace_type") or ""),
        )
        is_rem = bool(rem_info["is_remote"])
        if not is_usa_job(loc, "", title, is_remote=is_rem, description=desc):
            country_skipped += 1
            continue

        prov_job_id = derive_provider_job_id(item, provider_key)
        ext_req_id = extract_external_req_id(item, source_url)
        d_hash = make_dedup_hash(comp_name, title, loc)
        canon_key = make_canonical_dedup_key(comp_name, title, loc)
        norm_url = canonicalize_application_url(source_url)
        emp_domain = extract_employer_domain(source_url, item.get("domain", ""))
        norm_comp = normalize_company_name(comp_name)
        norm_title = normalize_job_title(title)
        norm_loc = re.sub(r"[^a-z0-9]+", " ", loc.lower()).strip()
        work_mode = rem_info["work_mode"]
        workplace_type = rem_info["workplace_type"]
        emp_type = item.get("employment_type") or infer_employment_type(item.get("job_type"), title, desc)
        s_min = item.get("salary_min")
        s_max = item.get("salary_max")

        def _is_distinct_req(cand: Job) -> bool:
            same_prov = bool(cand.provider_name and cand.provider_name.lower() == provider_label.lower())
            if same_prov and prov_job_id and cand.provider_job_id and prov_job_id != cand.provider_job_id:
                return True
            cand_ext = getattr(cand, "external_requisition_id", None)
            if ext_req_id and cand_ext and ext_req_id.lower() != cand_ext.lower():
                return True
            return False

        # Exact 6-tier matching hierarchy with confidence & auditable reason
        matched_job: Optional[Job] = None
        match_reason = ""
        match_confidence = 0.0

        # Tier 1: Exact canonical application URL
        if norm_url and norm_url in by_url:
            matched_job = by_url[norm_url]
            match_reason = "tier1:exact_canonical_url"
            match_confidence = 1.00

        # Tier 2: Exact ATS / provider job ID
        if matched_job is None and prov_job_id:
            cand = by_provider_id.get(f"{provider_label.lower()}|{prov_job_id}")
            if cand is not None:
                matched_job = cand
                match_reason = "tier2:provider_job_id"
                match_confidence = 1.00

        # Tier 3: Exact external requisition ID (same employer)
        if matched_job is None and ext_req_id and norm_comp:
            cand = by_req_id.get(f"{norm_comp}|{ext_req_id.lower()}")
            if cand is not None:
                matched_job = cand
                match_reason = "tier3:external_requisition_id"
                match_confidence = 0.98

        # Tier 4: Employer domain + normalized title + location
        if matched_job is None and emp_domain and norm_title and norm_loc:
            cand = by_domain_tl.get(f"{emp_domain}|{norm_title}|{norm_loc}")
            if cand is not None and not _is_distinct_req(cand):
                matched_job = cand
                match_reason = "tier4:domain_title_location"
                match_confidence = 0.92

        # Tier 5: Normalized title + employer + workplace type + location (and legacy hash/canon)
        if matched_job is None and norm_comp and norm_title and norm_loc:
            cand = by_emp_mode_tl.get(f"{norm_comp}|{norm_title}|{workplace_type}|{norm_loc}")
            if cand is not None and not _is_distinct_req(cand):
                matched_job = cand
                match_reason = "tier5:employer_title_workplace_location"
                match_confidence = 0.88
        if matched_job is None:
            cand = by_hash.get(d_hash)
            if cand is not None and not _is_distinct_req(cand):
                matched_job = cand
                match_reason = "tier5:dedup_hash"
                match_confidence = 0.88
        if matched_job is None and canon_key in by_canon:
            cand = by_canon[canon_key]
            if not _is_distinct_req(cand):
                matched_job = cand
                match_reason = "tier5:canonical_employer_title_location"
                match_confidence = 0.87

        # Tier 6: Cross-provider soft city + bounded fuzzy title match (strictly same employer & US state)
        soft_key = _soft_city_key(comp_name, title, loc)
        if matched_job is None and soft_key and soft_key in by_soft_city:
            cand = by_soft_city[soft_key]
            if cand.provider_name and cand.provider_name.lower() != provider_label.lower() and not _is_distinct_req(cand):
                cand_st = _extract_us_state_code(cand.location or "")
                item_st = _extract_us_state_code(loc)
                if not (cand_st and item_st and cand_st != item_st):
                    matched_job = cand
                    match_reason = "tier6:cross_provider_soft_city"
                    match_confidence = 0.85

        # Tier 6 fuzzy title similarity is strictly REVIEW-ONLY (never auto-merges distinct roles
        # such as 'Full Stack Developer' vs 'Sr. Full Stack Developer' or 'Growth' vs 'DotCom').
        if matched_job is None and norm_comp and norm_title:
            item_st = _extract_us_state_code(loc) or ""
            for cand in by_emp_state.get(f"{norm_comp}|{item_st}", ()):
                if not (cand.provider_name and cand.provider_name.lower() != provider_label.lower()):
                    continue
                if _is_distinct_req(cand):
                    continue
                cand_wt = (getattr(cand, "workplace_type", None) or "").upper()
                if cand_wt and cand_wt != workplace_type:
                    continue
                sim = fuzzy_title_similarity(title, cand.title or "")
                if sim >= 0.88:
                    logger.debug(
                        f"Tier-6 fuzzy review candidate (not auto-merged): sim={sim:.2f} "
                        f"incoming={comp_name!r}:{title!r} vs existing={cand.job_id}:{cand.title!r}"
                    )
                    break

        if matched_job is not None:
            seen_active_job_ids.add(str(matched_job.job_id))
            prev_seen = getattr(matched_job, "last_seen_at", None) or getattr(matched_job, "last_checked_at", None)
            if prev_seen is not None and getattr(prev_seen, "tzinfo", None) is not None:
                prev_seen = prev_seen.astimezone(timezone.utc).replace(tzinfo=None)
            touch_stale = (prev_seen is None) or ((now - prev_seen).total_seconds() >= 24 * 3600)
            if touch_stale or int(matched_job.missing_checks or 0) > 0:
                matched_job.last_checked_at = now
                matched_job.last_seen_at = now
            if not getattr(matched_job, "first_seen_at", None):
                matched_job.first_seen_at = matched_job.synced_at or now
            if not getattr(matched_job, "duplicate_group_id", None):
                matched_job.duplicate_group_id = str(matched_job.job_id)
            if not getattr(matched_job, "duplicate_match_reason", None) or match_confidence > float(matched_job.duplicate_confidence or 0):
                matched_job.duplicate_confidence = match_confidence
                matched_job.duplicate_match_reason = match_reason
            # Store job_source_refs ONLY for genuinely secondary / cross-provider merges
            is_secondary_provider = provider_label.strip().lower() != (matched_job.provider_name or "").strip().lower()
            is_secondary_url = bool(norm_url) and norm_url != canonicalize_application_url(matched_job.source_url or "")
            if is_secondary_provider or is_secondary_url:
                _record_source_ref(matched_job, source_url, prov_job_id, ext_req_id, match_reason, match_confidence)

            was_closed = (matched_job.status == "CLOSED") or (matched_job.availability_status in ("CLOSED", "EXPIRED"))
            if was_closed:
                explicit_reopen = bool(item.get("explicitly_reopened"))
                reopen_evidence = str(item.get("reopen_evidence") or "").strip()
                incoming_dl = parse_deadline_utc(item.get("application_deadline"))
                prev_reason = matched_job.closure_reason
                allow_reopen = False
                evidence_used = ""

                if matched_job.availability_status == "EXPIRED":
                    if explicit_reopen and reopen_evidence:
                        allow_reopen = True
                        evidence_used = reopen_evidence
                    elif incoming_dl is not None and incoming_dl > now:
                        allow_reopen = True
                        evidence_used = f"updated_future_deadline:{incoming_dl.isoformat()}Z"
                        matched_job.application_deadline = incoming_dl
                elif is_sticky_closure(prev_reason):
                    # Employer-confirmed closures stay sticky unless an explicit reopening signal exists
                    if explicit_reopen and reopen_evidence:
                        allow_reopen = True
                        evidence_used = reopen_evidence
                else:
                    if explicit_reopen and reopen_evidence:
                        allow_reopen = True
                        evidence_used = reopen_evidence
                    elif provider_key in ("greenhouse", "lever", "ashby", "workday", "smartrecruiters"):
                        allow_reopen = True
                        evidence_used = f"reappeared_in_authoritative_feed:{provider_key}"

                if not allow_reopen:
                    closures_preserved += 1
                    duplicates_skipped += 1
                    continue

                matched_job.status = "ACTIVE"
                matched_job.availability_status = "ACTIVE"
                matched_job.closure_reason = None
                matched_job.last_validated_at = now
                matched_job.last_checked_at = now
                matched_job.last_seen_at = now
                matched_job.missing_checks = 0
                reopened += 1
                reopened_details.append(
                    {
                        "job_id": str(matched_job.job_id),
                        "company": matched_job.company_name,
                        "title": matched_job.title,
                        "provider": provider_label,
                        "previous_reason": prev_reason,
                        "evidence": evidence_used,
                    }
                )
            elif matched_job.missing_checks:
                matched_job.missing_checks = 0

            existing_provider_norm = (matched_job.provider_name or "").strip().lower()
            incoming_provider_norm = provider_label.strip().lower()
            existing_platform_norm = (matched_job.source_platform or "").strip().lower()
            known_provider_labels = {cfg["display_name"].strip().lower() for cfg in PROVIDER_CONFIGS}
            known_other_platform = (
                existing_platform_norm in known_provider_labels
                and existing_platform_norm != incoming_provider_norm
            )
            can_backfill_provider = (
                existing_provider_norm == incoming_provider_norm
                or (not existing_provider_norm and not known_other_platform)
            )
            if not existing_provider_norm and can_backfill_provider:
                matched_job.provider_name = provider_label
            if prov_job_id and not matched_job.provider_job_id and can_backfill_provider:
                matched_job.provider_job_id = prov_job_id
                by_provider_id[f"{incoming_provider_norm}|{prov_job_id}"] = matched_job

            changed = False
            compact_desc = compact_job_description(title, desc or title) if desc else ""
            if compact_desc and len(desc) >= 40 and compact_desc != (matched_job.description or ""):
                # Only update description when substantially different (avoid whitespace churn)
                if re.sub(r"\s+", " ", compact_desc) != re.sub(r"\s+", " ", matched_job.description or ""):
                    matched_job.description = compact_desc
                    changed = True
            if s_min is not None and matched_job.salary_min != s_min:
                matched_job.salary_min = s_min
                changed = True
            if s_max is not None and matched_job.salary_max != s_max:
                matched_job.salary_max = s_max
                changed = True
            if loc and loc != (matched_job.location or "") and len(loc) >= len(matched_job.location or ""):
                matched_job.location = loc
                changed = True
            if not matched_job.work_mode and work_mode:
                matched_job.work_mode = work_mode
            if not getattr(matched_job, "workplace_type", None):
                matched_job.workplace_type = workplace_type
                matched_job.remote_eligibility = rem_info["remote_eligibility"]
                matched_job.remote_state_restrictions = rem_info["remote_state_restrictions"]
                matched_job.remote_timezone_constraint = rem_info["remote_timezone_constraint"]
                matched_job.work_auth_requirement = rem_info["work_auth_requirement"]
            if not getattr(matched_job, "external_requisition_id", None) and ext_req_id and can_backfill_provider:
                matched_job.external_requisition_id = ext_req_id
            if emp_type and not matched_job.employment_type:
                matched_job.employment_type = emp_type
            # Strictly keep HYBRID/ONSITE non-remote
            if workplace_type in ("HYBRID", "ONSITE") and matched_job.is_remote:
                matched_job.is_remote = False
                changed = True
            elif is_rem and not matched_job.is_remote:
                matched_job.is_remote = True
                changed = True
            if source_url and source_url != (matched_job.source_url or "") and (
                provider_key in ("greenhouse", "lever", "ashby", "workday", "smartrecruiters", "workable", "recruitee", "teamtailor", "personio")
                or url_authority_rank(source_url, provider_key) > url_authority_rank(matched_job.source_url or "", "")
            ):
                matched_job.source_url = source_url
                matched_job.canonical_url = norm_url
                changed = True

            if changed:
                matched_job.last_updated_at = now
                matched_job.last_checked_at = now
                matched_job.last_seen_at = now
                updated += 1
            else:
                duplicates_skipped += 1
            continue

        # New unique USA job (cached company/source lookup + batched flushes)
        if d_hash in by_hash and prov_job_id:
            d_hash = make_dedup_hash(comp_name, f"{title}#{prov_job_id}", loc)
        company = _get_company_cached(comp_name, item.get("domain", ""))
        source = _get_source_cached(
            (item.get("source_name") or provider_label)[:100],
            item.get("source_type", "API"),
            base_url=item.get("source_base_url") or default_base_url,
        )
        # Never invent missing publication date: only set posted_at if source provided one
        posted_val = item.get("posted_at")
        recency_bucket, _age = classify_recency(posted_val, now)
        deadline_val = parse_deadline_utc(item.get("application_deadline")) or extract_deadline_from_text(desc)
        avail_status, close_reason = evaluate_deadline_and_text(
            title=title,
            description=desc,
            deadline=deadline_val,
            now=now,
        )
        new_job_id = uuid.uuid4()
        stored_desc = compact_job_description(title, desc or title)
        new_job = Job(
            job_id=new_job_id,
            company_id=company.company_id,
            source_id=source.source_id,
            title=title,
            company_name=comp_name,
            description=stored_desc or title,
            location=loc,
            is_remote=is_rem,
            min_yoe=2,
            salary_min=s_min,
            salary_max=s_max,
            source_url=source_url,
            canonical_url=norm_url[:1000] if norm_url else None,
            source_platform=(item.get("source_name") or provider_label)[:100],
            provider_name=provider_label,
            provider_job_id=prov_job_id,
            external_requisition_id=ext_req_id,
            duplicate_group_id=str(new_job_id),
            duplicate_confidence=1.00,
            duplicate_match_reason="canonical_origin",
            employment_type=emp_type,
            work_mode=work_mode,
            workplace_type=workplace_type,
            remote_eligibility=rem_info["remote_eligibility"],
            remote_state_restrictions=rem_info["remote_state_restrictions"],
            remote_timezone_constraint=rem_info["remote_timezone_constraint"],
            work_auth_requirement=rem_info["work_auth_requirement"],
            recency_bucket=recency_bucket,
            deduplication_hash=d_hash,
            status="CLOSED" if avail_status in ("EXPIRED", "CLOSED") else "ACTIVE",
            availability_status=avail_status,
            application_deadline=deadline_val,
            last_validated_at=now,
            closure_reason=close_reason,
            posted_at=posted_val,
            first_seen_at=now,
            last_seen_at=now,
            synced_at=now,
            last_checked_at=now,
            last_updated_at=None,
            missing_checks=0,
        )
        pending_jobs.append(new_job)
        # Primary origin is already stored on jobs (provider_name, provider_job_id, source_url)
        seen_active_job_ids.add(str(new_job_id))
        if prov_job_id:
            by_provider_id[f"{provider_label.lower()}|{prov_job_id}"] = new_job
        if norm_url:
            by_url[norm_url] = new_job
        if ext_req_id and norm_comp:
            by_req_id[f"{norm_comp}|{ext_req_id.lower()}"] = new_job
        if emp_domain and norm_title and norm_loc:
            by_domain_tl[f"{emp_domain}|{norm_title}|{norm_loc}"] = new_job
        if norm_comp and norm_title and norm_loc:
            by_emp_mode_tl[f"{norm_comp}|{norm_title}|{workplace_type}|{norm_loc}"] = new_job
        if norm_comp and norm_title:
            by_emp_state.setdefault(f"{norm_comp}|{_extract_us_state_code(loc) or ''}", []).append(new_job)
        by_hash[d_hash] = new_job
        if canon_key:
            by_canon[canon_key] = new_job
        if soft_key:
            by_soft_city[soft_key] = new_job
        inserted += 1
        if len(pending_jobs) >= safe_batch:
            await _flush_pending()

    if pending_companies or pending_sources or pending_jobs or pending_source_refs:
        await _flush_pending()

    # Confirmed closure detection ONLY on authoritative, complete full-board sweeps
    closed = 0
    if seen_full_board_hosts:
        for job in existing_jobs:
            if job.status != "ACTIVE":
                continue
            if str(job.job_id) in seen_active_job_ids:
                continue
            if job.provider_name != provider_label:
                continue
            u_low = (job.source_url or "").lower()
            if any(prefix in u_low for prefix in seen_full_board_hosts):
                job.missing_checks = int(job.missing_checks or 0) + 1
                job.last_checked_at = now
                if job.missing_checks >= 2:
                    job.status = "CLOSED"
                    job.availability_status = "CLOSED"
                    job.closure_reason = "removed_from_active_ats_2x"
                    job.last_validated_at = now
                    closed += 1

    await db.commit()
    return {
        "inserted": inserted,
        "updated": updated,
        "reopened": reopened,
        "reopened_details": reopened_details,
        "closures_preserved": closures_preserved,
        "duplicates_skipped": duplicates_skipped,
        "country_skipped": country_skipped,
        "promo_skipped": promo_skipped,
        "invalid_url_skipped": invalid_url_skipped,
        "source_refs_added": source_refs_added,
        "closed": closed,
    }


async def _count_usa_active(db: AsyncSession, provider_label: Optional[str] = None) -> int:
    stmt = select(Job.title, Job.location).where(Job.status == "ACTIVE")
    if provider_label:
        stmt = stmt.where(
            or_(
                Job.provider_name == provider_label,
                Job.source_platform == provider_label,
            )
        )
    rows = (await db.execute(stmt)).all()
    return sum(1 for t, loc in rows if is_usa_job(loc or "", title=t or ""))


class UsaJobScheduler:
    """In-process asyncio scheduler managing periodic, locked, fault-isolated USA job syncs."""

    def __init__(self) -> None:
        self._task: Optional[asyncio.Task[None]] = None
        self._stop_event = asyncio.Event()
        self._provider_locks: Dict[str, asyncio.Lock] = {cfg["key"]: asyncio.Lock() for cfg in PROVIDER_CONFIGS}
        self._all_lock = asyncio.Lock()
        self._rotation_idx: Dict[str, int] = {"adzuna": 0, "jsearch": 0, "jooble": 0}
        self.running: bool = False
        self.started_at: Optional[datetime] = None

    def start(self) -> None:
        if self._task is not None and not self._task.done():
            return
        self._stop_event.clear()
        self.running = True
        self.started_at = _utcnow_naive()
        self._task = asyncio.create_task(self._loop(), name="usa-job-scheduler")
        logger.info("USA job background scheduler started.")

    async def stop(self) -> None:
        self.running = False
        self._stop_event.set()
        if self._task is not None:
            try:
                await asyncio.wait_for(self._task, timeout=5.0)
            except (asyncio.TimeoutError, asyncio.CancelledError):
                self._task.cancel()
            self._task = None
        logger.info("USA job background scheduler stopped.")

    async def _loop(self) -> None:
        # Short delay after server boot so health checks respond immediately
        try:
            await asyncio.wait_for(self._stop_event.wait(), timeout=15.0)
            return
        except asyncio.TimeoutError:
            pass

        while not self._stop_event.is_set():
            try:
                await self.run_due_providers()
            except Exception as exc:
                logger.warning(f"USA scheduler tick error: {exc}")
            try:
                await asyncio.wait_for(
                    self._stop_event.wait(),
                    timeout=max(15, int(settings.USA_SYNC_CHECK_INTERVAL_SECONDS)),
                )
            except asyncio.TimeoutError:
                continue

    async def run_due_providers(self) -> List[Dict[str, Any]]:
        now = _utcnow_naive()
        due: List[str] = []
        async with AsyncSessionLocal() as db:
            await ensure_provider_states(db)
            await revalidate_usa_deadlines(db)
            states = (await db.execute(select(UsaProviderSyncState))).scalars().all()
            for st in states:
                if not st.enabled or not st.configured:
                    continue
                if st.status in ("RUNNING", "QUOTA_NEAR_LIMIT"):
                    continue
                if st.cooldown_until and st.cooldown_until > now:
                    continue
                if st.next_scheduled_at is None or st.next_scheduled_at <= now:
                    due.append(st.provider)

        results: List[Dict[str, Any]] = []
        for pkey in due:
            if self._stop_event.is_set():
                break
            res = await self.run_provider_sync(pkey, trigger="SCHEDULED")
            results.append(res)
        return results

    async def run_all_providers(self, trigger: str = "MANUAL") -> Dict[str, Any]:
        if self._all_lock.locked():
            return {"status": "ALREADY_RUNNING", "results": []}
        async with self._all_lock:
            results: List[Dict[str, Any]] = []
            for cfg in PROVIDER_CONFIGS:
                res = await self.run_provider_sync(cfg["key"], trigger=trigger)
                results.append(res)
            return {"status": "COMPLETED", "results": results}

    async def run_provider_sync(
        self,
        provider_key: str,
        trigger: str = "MANUAL",
        *,
        session_factory=None,
    ) -> Dict[str, Any]:
        key = provider_key.strip().lower()
        if key not in PROVIDER_MAP:
            return {"provider": key, "status": "UNKNOWN_PROVIDER", "error": f"Unknown provider: {key}"}

        lock = self._provider_locks[key]
        if lock.locked():
            return {"provider": key, "status": "ALREADY_RUNNING"}

        sf = session_factory or AsyncSessionLocal
        cfg = PROVIDER_MAP[key]
        now = _utcnow_naive()

        async with lock:
            async with sf() as db:
                await ensure_provider_states(db)
                st = (
                    await db.execute(select(UsaProviderSyncState).where(UsaProviderSyncState.provider == key))
                ).scalar_one()

                if not _is_provider_configured(key):
                    st.configured = False
                    st.status = "DISABLED"
                    await db.commit()
                    return {"provider": key, "status": "DISABLED"}

                if key == "adzuna" and bool(getattr(settings, "USA_ADZUNA_PAUSED", False)):
                    used = int(getattr(settings, "USA_ADZUNA_MONTHLY_USED", 22))
                    lim = int(getattr(settings, "USA_ADZUNA_MONTHLY_LIMIT", 25))
                    st.enabled = False
                    st.status = "QUOTA_NEAR_LIMIT"
                    st.remaining_quota = f"{max(0, lim - used)}/{lim} monthly calls (paused)"
                    st.next_scheduled_at = None
                    st.last_error = (
                        f"Paused: {used}/{lim} monthly calls used (QUOTA_NEAR_LIMIT). Resume after quota renewal or plan upgrade."
                    )
                    await db.commit()
                    return {
                        "provider": key,
                        "status": "QUOTA_NEAR_LIMIT",
                        "requests_made": 0,
                        "remaining_quota": st.remaining_quota,
                        "last_error": st.last_error,
                    }

                if key == "jooble":
                    cd = _read_jooble_cooldown() or st.cooldown_until
                    if cd and cd > now:
                        st.cooldown_until = cd
                        st.status = "COOLDOWN"
                        st.next_scheduled_at = cd
                        await db.commit()
                        return {
                            "provider": key,
                            "status": "COOLDOWN",
                            "cooldown_until": cd.isoformat(),
                        }

                st.status = "RUNNING"
                st.last_started_at = now
                st.last_error = None
                await db.commit()

            fetch_stats: Dict[str, Any] = {}
            items: List[Dict[str, Any]] = []
            error_msg: Optional[str] = None
            rate_limited = False
            quota_hit = False
            remaining_quota: Optional[str] = None
            cooldown_until: Optional[datetime] = None

            try:
                items, fetch_stats = await self._fetch_provider(key, cfg)
                rate_limited = bool(fetch_stats.get("rate_limit_errors", 0))
                quota_hit = bool(fetch_stats.get("quota_exhausted"))
                if fetch_stats.get("ratelimit_remaining") is not None:
                    remaining_quota = str(fetch_stats["ratelimit_remaining"])
                elif key in ("greenhouse", "lever", "ashby", "workday", "smartrecruiters"):
                    remaining_quota = "Unlimited (public)"
                if quota_hit:
                    retry_sec = int(fetch_stats.get("retry_after_seconds") or 3600)
                    cooldown_until = _utcnow_naive() + timedelta(seconds=retry_sec)
                    if key == "jooble":
                        _write_jooble_cooldown(cooldown_until)
            except Exception as exc:
                secret = (
                    (settings.JOOBLE_API_KEY if key == "jooble" else "")
                    or (settings.ADZUNA_APP_KEY if key == "adzuna" else "")
                    or (settings.JSEARCH_RAPIDAPI_KEY if key == "jsearch" else "")
                    or (settings.USAJOBS_API_KEY if key == "usajobs" else "")
                    or (settings.SULEKHA_API_KEY if key == "sulekha" else "")
                )
                error_msg = _redact_secret(str(exc), secret)[:480]
                logger.warning(f"USA sync error for {key} ({trigger}): {error_msg}")

            upsert_stats: Dict[str, Any] = {
                "inserted": 0,
                "updated": 0,
                "duplicates_skipped": 0,
                "country_skipped": 0,
                "closed": 0,
            }
            if items or (fetch_stats.get("complete_boards") and not error_msg):
                complete_prefixes = fetch_stats.get("complete_boards") or None
                try:
                    async with sf() as db:
                        upsert_stats = await upsert_usa_jobs(
                            db,
                            items,
                            provider_key=key,
                            seen_full_board_hosts=complete_prefixes,
                        )
                except Exception as exc:
                    error_msg = _redact_secret(str(exc), "")[:480]
                    logger.warning(f"USA upsert error for {key} ({trigger}): {error_msg}")

            finish_now = _utcnow_naive()
            async with sf() as db:
                st = (
                    await db.execute(select(UsaProviderSyncState).where(UsaProviderSyncState.provider == key))
                ).scalar_one()
                interval_min = int(getattr(settings, cfg["interval_attr"], cfg["default_interval"]))
                st.requests_made = int(fetch_stats.get("requests_made", 0))
                st.raw_returned = int(fetch_stats.get("raw_fetched", 0))
                st.valid_usa = len(items)
                st.inserted_count = upsert_stats["inserted"]
                st.updated_count = upsert_stats["updated"]
                st.duplicates_skipped = int(fetch_stats.get("skipped_duplicates", 0)) + upsert_stats["duplicates_skipped"]
                st.closed_count = upsert_stats["closed"]
                st.api_errors = int(fetch_stats.get("api_failures", 0)) + (1 if error_msg else 0)
                st.rate_limit_errors = int(fetch_stats.get("rate_limit_errors", 0))
                if remaining_quota is not None:
                    st.remaining_quota = remaining_quota
                st.last_error = error_msg or (fetch_stats.get("error_summary") if fetch_stats.get("api_failures", 0) > 0 else None)
                st.cooldown_until = cooldown_until

                if quota_hit:
                    st.status = "COOLDOWN"
                    st.next_scheduled_at = cooldown_until
                    st.last_error = f"Quota exhausted; retry after {cooldown_until.isoformat()}" if cooldown_until else "Quota exhausted"
                elif error_msg or (st.api_errors > 0 and len(items) == 0):
                    st.status = "ERROR"
                    st.next_scheduled_at = finish_now + timedelta(minutes=min(30, max(5, interval_min // 6)))
                else:
                    st.status = "SUCCESS"
                    st.last_success_at = finish_now
                    st.next_scheduled_at = finish_now + timedelta(minutes=interval_min)

                st.total_stored_usa = await _count_usa_active(db, cfg["display_name"])
                st.updated_at = finish_now
                await db.commit()

                logger.info(
                    f"[USA Scheduler:{trigger}] {key} status={st.status} req={st.requests_made} "
                    f"raw={st.raw_returned} valid={st.valid_usa} inserted={st.inserted_count} "
                    f"updated={st.updated_count} dup={st.duplicates_skipped} closed={st.closed_count} "
                    f"errors={st.api_errors}"
                )
                return {
                    "provider": key,
                    "status": st.status,
                    "requests_made": st.requests_made,
                    "raw_returned": st.raw_returned,
                    "valid_usa": st.valid_usa,
                    "inserted": st.inserted_count,
                    "updated": st.updated_count,
                    "duplicates_skipped": st.duplicates_skipped,
                    "closed": st.closed_count,
                    "api_errors": st.api_errors,
                    "rate_limit_errors": st.rate_limit_errors,
                    "remaining_quota": st.remaining_quota,
                    "last_error": st.last_error,
                    "next_scheduled_at": st.next_scheduled_at.isoformat() if st.next_scheduled_at else None,
                }

    async def _fetch_provider(self, key: str, cfg: Dict[str, Any]) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
        stats: Dict[str, Any] = {}
        async with httpx.AsyncClient(timeout=httpx.Timeout(45.0, connect=12.0), follow_redirects=True) as client:
            if key == "greenhouse":
                items = await fetch_greenhouse_usa(client, boards=GREENHOUSE_USA_BOARDS, max_per_board=None, concurrency=6, stats=stats)
                return items, stats
            if key == "lever":
                items = await fetch_lever_usa(client, boards=LEVER_USA_BOARDS, max_per_board=None, concurrency=5, stats=stats)
                return items, stats
            if key == "ashby":
                items = await fetch_ashby_usa(client, boards=ASHBY_USA_BOARDS, max_per_board=None, concurrency=6, stats=stats)
                return items, stats
            if key == "workday":
                items = await fetch_workday_usa(
                    client,
                    boards=WORKDAY_USA_BOARDS,
                    max_pages_per_board=100,
                    page_size=20,
                    concurrency=1,
                    request_delay=0.35,
                    inter_board_delay=0.75,
                    max_retries=3,
                    base_backoff_seconds=1.5,
                    max_backoff_seconds=15.0,
                    stats=stats,
                )
                return items, stats
            if key == "adzuna":
                aid = (settings.ADZUNA_APP_ID or os.getenv("ADZUNA_APP_ID", "")).strip()
                akey = (settings.ADZUNA_APP_KEY or os.getenv("ADZUNA_APP_KEY", "")).strip()
                idx = self._rotation_idx["adzuna"]
                batch_queries = [_ADZUNA_ROTATION_QUERIES[(idx + i) % len(_ADZUNA_ROTATION_QUERIES)] for i in range(6)]
                self._rotation_idx["adzuna"] = (idx + 6) % len(_ADZUNA_ROTATION_QUERIES)
                collected: List[Dict[str, Any]] = []
                merged: Dict[str, Any] = {"requests_made": 0, "raw_fetched": 0, "skipped_duplicates": 0, "skipped_non_usa": 0, "api_failures": 0, "rate_limit_errors": 0, "quota_exhausted": False}
                for q in batch_queries:
                    qs: Dict[str, Any] = {}
                    batch = await fetch_adzuna_usa(client, q, aid, akey, max_pages=1, results_per_page=50, request_delay=0.25, stats=qs)
                    collected.extend(batch)
                    for k in ("requests_made", "raw_fetched", "skipped_duplicates", "skipped_non_usa", "api_failures", "rate_limit_errors"):
                        merged[k] += qs.get(k, 0)
                    if qs.get("quota_exhausted"):
                        merged["quota_exhausted"] = True
                        break
                    await asyncio.sleep(0.25)
                return collected, merged
            if key == "jsearch":
                jkey = (settings.JSEARCH_RAPIDAPI_KEY or os.getenv("JSEARCH_RAPIDAPI_KEY", "")).strip()
                idx = self._rotation_idx["jsearch"]
                batch_queries = [_JSEARCH_ROTATION_QUERIES[(idx + i) % len(_JSEARCH_ROTATION_QUERIES)] for i in range(4)]
                self._rotation_idx["jsearch"] = (idx + 4) % len(_JSEARCH_ROTATION_QUERIES)
                collected = []
                merged = {"requests_made": 0, "raw_fetched": 0, "skipped_duplicates": 0, "skipped_non_usa": 0, "api_failures": 0, "rate_limit_errors": 0, "quota_exhausted": False, "ratelimit_remaining": None}
                for q in batch_queries:
                    qs = {}
                    batch = await fetch_jsearch_usa(client, q, jkey, num_pages=1, page=1, request_timeout=45.0, stats=qs)
                    collected.extend(batch)
                    for k in ("requests_made", "raw_fetched", "skipped_non_usa", "api_failures", "rate_limit_errors"):
                        merged[k] += qs.get(k, 0)
                    if qs.get("ratelimit_remaining") is not None:
                        merged["ratelimit_remaining"] = qs["ratelimit_remaining"]
                    if qs.get("quota_exhausted"):
                        merged["quota_exhausted"] = True
                        break
                    await asyncio.sleep(0.4)
                return collected, merged
            if key == "jooble":
                jbkey = (settings.JOOBLE_API_KEY or os.getenv("JOOBLE_API_KEY", "")).strip()
                idx = self._rotation_idx["jooble"]
                plan = [JOOBLE_USA_CATEGORY_QUERIES[(idx + i) % len(JOOBLE_USA_CATEGORY_QUERIES)] for i in range(6)]
                self._rotation_idx["jooble"] = (idx + 6) % len(JOOBLE_USA_CATEGORY_QUERIES)
                collected = []
                merged = {"requests_made": 0, "raw_fetched": 0, "skipped_duplicates": 0, "skipped_non_usa": 0, "api_failures": 0, "rate_limit_errors": 0, "quota_exhausted": False, "retry_after_seconds": None}
                for cat, q in plan:
                    qs = {}
                    batch = await fetch_jooble_usa(client, q, jbkey, max_pages=1, location="United States", results_per_page=100, request_delay=0.5, stats=qs, category=cat)
                    collected.extend(batch)
                    for k in ("requests_made", "raw_fetched", "skipped_duplicates", "skipped_non_usa", "api_failures", "rate_limit_errors"):
                        merged[k] += qs.get(k, 0)
                    if qs.get("quota_exhausted"):
                        merged["quota_exhausted"] = True
                        merged["retry_after_seconds"] = qs.get("retry_after_seconds")
                        break
                    await asyncio.sleep(0.5)
                return collected, merged
            if key == "usajobs":
                from app.modules.jobs.usajobs_provider import (
                    collect_usajobs_usa_jobs,
                    get_usajobs_credentials,
                )
                uj_key, uj_email = get_usajobs_credentials()
                items = await collect_usajobs_usa_jobs(
                    client,
                    api_key=uj_key,
                    user_agent_email=uj_email,
                    results_per_page=int(getattr(settings, "USA_USAJOBS_RESULTS_PER_PAGE", 500)),
                    max_pages_per_query=int(getattr(settings, "USA_USAJOBS_MAX_PAGES_PER_QUERY", 2)),
                    request_delay=float(getattr(settings, "USA_USAJOBS_REQUEST_DELAY_SECONDS", 0.4)),
                    max_retries=int(getattr(settings, "USA_USAJOBS_MAX_RETRIES", 3)),
                    base_backoff_seconds=float(getattr(settings, "USA_USAJOBS_BASE_BACKOFF_SECONDS", 1.5)),
                    max_backoff_seconds=float(getattr(settings, "USA_USAJOBS_MAX_BACKOFF_SECONDS", 20.0)),
                    stats=stats,
                )
                return items, stats
            if key == "sulekha":
                from app.modules.jobs.sulekha_provider import collect_sulekha_usa_jobs
                items = await collect_sulekha_usa_jobs(client, request_delay=0.5, stats=stats)
                return items, stats
            if key == "smartrecruiters":
                from app.modules.jobs.smartrecruiters_provider import collect_smartrecruiters_usa_jobs
                items = await collect_smartrecruiters_usa_jobs(
                    client,
                    max_pages_per_board=int(getattr(settings, "USA_SMARTRECRUITERS_MAX_PAGES_PER_BOARD", 20)),
                    fetch_details=bool(getattr(settings, "USA_SMARTRECRUITERS_FETCH_DETAILS", True)),
                    detail_concurrency=4,
                    request_delay=0.15,
                    inter_board_delay=0.3,
                    stats=stats,
                )
                return items, stats
        return [], stats

    async def get_monitor_snapshot(self, db: AsyncSession) -> Dict[str, Any]:
        await ensure_provider_states(db)
        states = (await db.execute(select(UsaProviderSyncState))).scalars().all()
        order = {cfg["key"]: idx for idx, cfg in enumerate(PROVIDER_CONFIGS)}
        states.sort(key=lambda s: order.get(s.provider, 99))

        all_jobs = (
            await db.execute(select(Job.title, Job.location, Job.status, Job.source_url, Job.source_platform, Job.provider_name))
        ).all()
        total_active = 0
        total_usa = 0
        total_india = 0
        closed_usa = 0
        prov_counts: Dict[str, int] = {cfg["key"]: 0 for cfg in PROVIDER_CONFIGS}
        for title, loc, status, url, plat, pname in all_jobs:
            is_us = is_usa_job(loc or "", title=title or "")
            is_in = is_india_job(loc or "", title=title or "")
            if status == "ACTIVE":
                total_active += 1
                if is_us:
                    total_usa += 1
                    u_low = (url or "").lower()
                    p_low = (plat or "").lower()
                    pn_low = (pname or "").lower()
                    if "jooble.org" in u_low or pn_low == "jooble usa":
                        prov_counts["jooble"] += 1
                    elif p_low == "adzuna usa" or "adzuna.com/land/ad/" in u_low or pn_low == "adzuna usa":
                        prov_counts["adzuna"] += 1
                    elif pn_low == "greenhouse ats" or p_low == "greenhouse ats":
                        prov_counts["greenhouse"] += 1
                    elif pn_low == "lever ats" or p_low == "lever ats":
                        prov_counts["lever"] += 1
                    elif pn_low == "ashby ats" or p_low == "ashby ats":
                        prov_counts["ashby"] += 1
                    elif pn_low == "workday ats" or p_low == "workday ats":
                        prov_counts["workday"] += 1
                    elif pn_low == "usajobs" or p_low == "usajobs" or "usajobs.gov" in u_low:
                        prov_counts["usajobs"] += 1
                    elif pn_low == "sulekha jobs" or p_low == "sulekha jobs" or "sulekha.com" in u_low:
                        prov_counts["sulekha"] += 1
                    elif pn_low == "smartrecruiters" or p_low == "smartrecruiters" or "jobs.smartrecruiters.com" in u_low:
                        prov_counts["smartrecruiters"] += 1
                    else:
                        prov_counts["jsearch"] += 1
                if is_in:
                    total_india += 1
            elif is_us:
                closed_usa += 1

        return {
            "scheduler": {
                "enabled": settings.USA_SYNC_SCHEDULER_ENABLED,
                "running": self.running,
                "started_at": self.started_at.isoformat() if self.started_at else None,
                "check_interval_seconds": settings.USA_SYNC_CHECK_INTERVAL_SECONDS,
                "freshness_max_age_days": settings.USA_FRESHNESS_MAX_AGE_DAYS,
                "stale_age_days": settings.USA_STALE_AGE_DAYS,
            },
            "totals": {
                "total_active": total_active,
                "total_usa": total_usa,
                "total_india": total_india,
                "closed_usa": closed_usa,
            },
            "providers": [
                {
                    "provider": s.provider,
                    "display_name": s.display_name,
                    "enabled": bool(s.enabled),
                    "configured": bool(s.configured),
                    "interval_minutes": s.interval_minutes,
                    "status": s.status,
                    "last_started_at": s.last_started_at.isoformat() if s.last_started_at else None,
                    "last_success_at": s.last_success_at.isoformat() if s.last_success_at else None,
                    "next_scheduled_at": s.next_scheduled_at.isoformat() if s.next_scheduled_at else None,
                    "cooldown_until": s.cooldown_until.isoformat() if s.cooldown_until else None,
                    "requests_made": s.requests_made,
                    "raw_returned": s.raw_returned,
                    "valid_usa": s.valid_usa,
                    "inserted_count": s.inserted_count,
                    "updated_count": s.updated_count,
                    "duplicates_skipped": s.duplicates_skipped,
                    "closed_count": s.closed_count,
                    "api_errors": s.api_errors,
                    "rate_limit_errors": s.rate_limit_errors,
                    "remaining_quota": s.remaining_quota,
                    "last_error": s.last_error,
                    "total_stored_usa": prov_counts.get(s.provider, 0),
                }
                for s in states
            ],
        }


usa_scheduler = UsaJobScheduler()
