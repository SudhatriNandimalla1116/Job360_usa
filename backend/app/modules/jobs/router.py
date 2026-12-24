"""Job Exploration & Ingestion Router (Developer Squad 3)"""
from typing import Optional
import uuid
from fastapi import APIRouter, Depends, HTTPException, Query, status
from sqlalchemy import or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.common.responses import standard_success_response
from app.core.database import get_db_session
from app.core.security import get_current_user
from app.modules.auth.models import User
from app.modules.jobs.aggregators import strip_html
from app.modules.jobs.models import Company, Job, JobSource
from app.modules.jobs.service import JobService
from app.modules.matching.service import MatchingService, compute_job_scores

router = APIRouter()


@router.get("/search")
async def search_jobs(
    query: Optional[str] = Query(default=None),
    location: Optional[str] = Query(default=None),
    remote: Optional[bool] = Query(default=None),
    source: Optional[str] = Query(default=None),
    min_score: float = Query(default=0.0, ge=0.0, le=100.0),
    sort_by: str = Query(default="best_match"),
    india_only: bool = Query(default=True),
    country: Optional[str] = Query(default=None),
    match_roles: bool = Query(default=True),
    active_only: bool = Query(default=True),
    workplace_type: Optional[str] = Query(default=None),
    posted_within: Optional[str] = Query(default=None),
    role_track: Optional[str] = Query(default=None),
    industry: Optional[str] = Query(default=None),
    employment_type: Optional[str] = Query(default=None),
    us_state: Optional[str] = Query(default=None),
    min_salary: Optional[float] = Query(default=None, ge=0),
    max_salary: Optional[float] = Query(default=None, ge=0),
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=20, ge=1, le=100),
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
):
    """Paginated job search supporting India ('in'), USA ('us'), or all ('all')."""
    data = await JobService.search_jobs_paginated(
        db=db,
        user=current_user,
        query=query,
        location=location,
        remote=remote,
        source_filter=source,
        min_score=min_score,
        sort_by=sort_by,
        india_only=india_only,
        country=country,
        match_roles=match_roles,
        active_only=active_only,
        workplace_type=workplace_type,
        posted_within=posted_within,
        role_track=role_track,
        industry=industry,
        employment_type=employment_type,
        us_state=us_state,
        min_salary=min_salary,
        max_salary=max_salary,
        page=page,
        page_size=page_size,
        auto_sync_if_low=True,
    )
    return standard_success_response(data)


@router.post("/sync")
async def sync_jobs(
    query: Optional[str] = Query(default=None),
    country: str = Query(default="in"),
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
):
    """Pull fresh India or USA listings from ATS feeds & configured aggregator APIs across user's roles."""
    target_roles = await JobService.get_user_target_roles(db, current_user)
    primary_query = (query or "").strip() or (target_roles[0] if target_roles else "Software Engineer")
    extra_queries = [] if (query and query.strip()) else target_roles[1:]
    inserted = await JobService.sync_external_sources(
        db,
        query=primary_query,
        extra_queries=extra_queries,
        country=country,
    )
    return standard_success_response({"inserted": inserted, "country": country})


@router.get("/latest-usa")
async def get_latest_usa_jobs(
    query: Optional[str] = Query(default=None),
    location: Optional[str] = Query(default=None),
    source: Optional[str] = Query(default=None),
    work_mode: Optional[str] = Query(default=None),
    freshness: str = Query(default="all"),
    active_only: bool = Query(default=True),
    max_age_days: int = Query(default=45, ge=1, le=365),
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=24, ge=1, le=100),
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
):
    """Fast, read-only Latest USA Jobs feed strictly ordered by publication date (posted_at DESC)."""
    import math
    from datetime import datetime, timedelta, timezone
    from app.core.config import settings
    from app.modules.jobs.aggregators import is_usa_job
    from app.modules.jobs.service import matches_source_filter
    from app.modules.jobs.usa_sync_service import infer_employment_type, infer_work_mode

    now = datetime.now(timezone.utc).replace(tzinfo=None)
    fresh_cutoff = now - timedelta(days=max_age_days)
    stale_cutoff = now - timedelta(days=int(settings.USA_STALE_AGE_DAYS))
    new_cutoff = now - timedelta(hours=24)
    updated_cutoff = now - timedelta(hours=48)

    stmt = (
        select(Job, Company, JobSource)
        .outerjoin(Company, Job.company_id == Company.company_id)
        .outerjoin(JobSource, Job.source_id == JobSource.source_id)
        .where(
            Job.status == "ACTIVE",
            Job.availability_status == "ACTIVE" if active_only else Job.availability_status.notin_(("EXPIRED", "CLOSED")),
            or_(Job.created_by_user_id.is_(None), Job.created_by_user_id == current_user.user_id),
            or_(
                Job.location.ilike("%usa%"),
                Job.location.ilike("%united states%"),
                Job.location.ilike("%u.s.%"),
                Job.location.ilike("%, us%"),
                Job.location.ilike("%remote%us%"),
                Job.source_platform.ilike("%usa%"),
            ),
        )
        .order_by(Job.posted_at.desc(), Job.synced_at.desc())
    )
    rows = (await db.execute(stmt)).all()

    q_low = (query or "").strip().lower()
    loc_low = (location or "").strip().lower()
    src_low = (source or "").strip().lower()
    wm_low = (work_mode or "").strip().lower()
    fr_low = (freshness or "all").strip().lower()

    matched = []
    latest_synced_at = None
    new_count = 0
    updated_count = 0
    total_active_usa = 0

    for job, company, source_obj in rows:
        if not is_usa_job(job.location or "", title=job.title or ""):
            continue
        total_active_usa += 1
        if job.synced_at and (latest_synced_at is None or job.synced_at > latest_synced_at):
            latest_synced_at = job.synced_at

        posted = job.posted_at
        is_stale = bool(posted is None or posted < stale_cutoff)
        if posted is not None and posted < fresh_cutoff:
            continue

        is_updated = bool(job.last_updated_at and job.last_updated_at >= updated_cutoff)
        is_new = bool(not is_updated and job.synced_at and job.synced_at >= new_cutoff)
        f_status = "updated" if is_updated else ("new" if is_new else "stored")
        if f_status == "new":
            new_count += 1
        elif f_status == "updated":
            updated_count += 1

        if fr_low in ("new", "updated", "stored") and f_status != fr_low:
            continue

        comp_name = (company.name if company else None) or job.company_name or "Company"
        src_name = (source_obj.source_name if source_obj else None) or job.source_platform or "Direct Portal"
        wm = job.work_mode or infer_work_mode(job.title or "", job.location or "", job.description or "", bool(job.is_remote))
        emp_type = job.employment_type or infer_employment_type(None, job.title or "", job.description or "")

        if src_low and not matches_source_filter(src_low, src_name, job.source_url or "", "us"):
            continue
        if wm_low and wm_low != "all" and wm.lower() != wm_low:
            continue
        if q_low and q_low not in (job.title or "").lower() and q_low not in comp_name.lower() and q_low not in (job.description or "").lower():
            continue
        if loc_low and loc_low not in (job.location or "").lower():
            continue

        matched.append(
            {
                "job_id": str(job.job_id),
                "title": job.title,
                "company_name": comp_name,
                "location": job.location,
                "salary_min": float(job.salary_min) if job.salary_min else None,
                "salary_max": float(job.salary_max) if job.salary_max else None,
                "employment_type": emp_type,
                "work_mode": wm,
                "is_remote": bool(job.is_remote),
                "source_name": src_name,
                "provider_name": job.provider_name or src_name,
                "source_url": job.source_url,
                "posted_at": posted.isoformat() if posted else None,
                "synced_at": job.synced_at.isoformat() if job.synced_at else None,
                "last_checked_at": job.last_checked_at.isoformat() if job.last_checked_at else None,
                "last_updated_at": job.last_updated_at.isoformat() if job.last_updated_at else None,
                "last_validated_at": job.last_validated_at.isoformat() if job.last_validated_at else None,
                "application_deadline": job.application_deadline.isoformat() if job.application_deadline else None,
                "availability_status": job.availability_status or "ACTIVE",
                "closure_reason": job.closure_reason,
                "freshness_status": f_status,
                "is_stale": is_stale,
                "description_snippet": strip_html(job.description or "")[:220],
            }
        )

    total = len(matched)
    total_pages = max(1, math.ceil(total / page_size)) if total > 0 else 1
    safe_page = max(1, min(page, total_pages))
    start = (safe_page - 1) * page_size
    return standard_success_response(
        {
            "jobs": matched[start : start + page_size],
            "total": total,
            "total_active_usa": total_active_usa,
            "new_count": new_count,
            "updated_count": updated_count,
            "page": safe_page,
            "page_size": page_size,
            "total_pages": total_pages,
            "max_age_days": max_age_days,
            "latest_synced_at": latest_synced_at.isoformat() if latest_synced_at else None,
        }
    )


@router.get("/{job_id}")
async def get_job_detail(
    job_id: str,
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
):
    """Retrieve full job description and ATS/Best Match breakdown."""
    try:
        job_uuid = uuid.UUID(job_id)
    except ValueError:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Invalid job ID.")
    res = await db.execute(
        select(Job, Company, JobSource)
        .outerjoin(Company, Job.company_id == Company.company_id)
        .outerjoin(JobSource, Job.source_id == JobSource.source_id)
        .where(
            Job.job_id == job_uuid,
            or_(Job.created_by_user_id.is_(None), Job.created_by_user_id == current_user.user_id),
        )
    )
    row = res.first()
    if not row:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Job not found.")
    job, company, source = row
    profile, resume = await MatchingService.get_candidate_context(db, current_user)
    scores = compute_job_scores(
        job.title, job.description, job.location, bool(job.is_remote), job.min_yoe or 0, profile, resume
    )
    return standard_success_response(
        {
            "job_id": str(job.job_id),
            "title": job.title,
            "company_name": (company.name if company else None) or job.company_name or "Company",
            "source_name": (source.source_name if source else None) or job.source_platform or "Direct Portal",
            "source_url": job.source_url,
            "location": job.location,
            "is_remote": bool(job.is_remote),
            "posted_at": job.posted_at.isoformat() if job.posted_at else None,
            "description": strip_html(job.description),
            **scores,
        }
    )


@router.post("/{job_id}/save")
async def save_job(
    job_id: str,
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
):
    """Bookmark job listing to candidate profile."""
    data = await JobService.save_job(db, current_user, job_id)
    return standard_success_response(data)


@router.delete("/{job_id}/save")
async def unsave_job(
    job_id: str,
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
):
    """Remove bookmarked job listing."""
    data = await JobService.unsave_job(db, current_user, job_id)
    return standard_success_response(data)
