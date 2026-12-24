"""Job-Specific Resume Matching & Tri-Score Router (Developer Squad 4)"""
import math
import uuid
from typing import Optional
from urllib.parse import urlparse

from fastapi import APIRouter, Depends, HTTPException, Query, status
from pydantic import BaseModel
from sqlalchemy import or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.common.responses import standard_success_response
from app.core.database import get_db_session
from app.core.security import get_current_user
from app.modules.auth.models import User
from app.modules.jobs.aggregators import is_usa_job, strip_html
from app.modules.jobs.models import Company, Job, JobSource
from app.modules.jobs.usa_sync_service import infer_employment_type, infer_work_mode
from app.modules.matching.service import MatchingService
from app.modules.matching.usa_ats_matcher import (
    build_usa_resume_profile,
    get_usa_ats_cache_stats,
    is_official_employer_listing,
    score_usa_job_ats,
)
from app.modules.profiles.models import Education

router = APIRouter()

_GROUP_MAP = {
    "excellent": "Excellent Match",
    "strong": "Strong Match",
    "good": "Good Match",
    "partial": "Partial Match",
    "low": "Low Match",
}


class MatchCalculateRequest(BaseModel):
    job_id: str


@router.get("/usa-recommendations")
async def get_usa_ats_recommendations(
    query: Optional[str] = Query(default=None),
    location: Optional[str] = Query(default=None),
    work_mode: str = Query(default="all"),
    experience_level: str = Query(default="all"),
    match_group: str = Query(default="all"),
    official_only: bool = Query(default=False),
    sort_by: str = Query(default="ats_score"),
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=20, ge=1, le=100),
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
):
    """Resume-based ATS job recommendations across active USA jobs (official employer pages preferred)."""
    profile, resume = await MatchingService.get_candidate_context(db, current_user)
    educations = []
    if profile:
        edu_res = await db.execute(select(Education).where(Education.profile_id == profile.profile_id))
        educations = edu_res.scalars().all()
    resume_ctx = build_usa_resume_profile(profile, resume, educations=educations)

    stmt = (
        select(Job, Company, JobSource)
        .outerjoin(Company, Job.company_id == Company.company_id)
        .outerjoin(JobSource, Job.source_id == JobSource.source_id)
        .where(
            Job.status == "ACTIVE",
            Job.availability_status == "ACTIVE",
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
    )
    rows = (await db.execute(stmt)).all()

    q_low = (query or "").strip().lower()
    loc_low = (location or "").strip().lower()
    wm_low = (work_mode or "all").strip().lower()
    exp_low = (experience_level or "all").strip().lower()
    grp_target = _GROUP_MAP.get((match_group or "all").strip().lower())

    group_counts = {
        "Excellent Match": 0,
        "Strong Match": 0,
        "Good Match": 0,
        "Partial Match": 0,
        "Low Match": 0,
    }
    matched_items = []
    official_total = 0

    for job, company, src_obj in rows:
        if not is_usa_job(job.location or "", title=job.title or ""):
            continue
        comp_name = (company.name if company else None) or job.company_name or "Company"
        src_name = (src_obj.source_name if src_obj else None) or job.source_platform or "Direct Portal"
        is_official = is_official_employer_listing(src_name, job.provider_name, job.source_url or "")
        if is_official:
            official_total += 1
        if official_only and not is_official:
            continue

        wm = job.work_mode or infer_work_mode(job.title or "", job.location or "", job.description or "", bool(job.is_remote))
        if wm_low != "all" and wm.lower() != wm_low:
            continue
        if loc_low and loc_low not in (job.location or "").lower():
            continue
        if q_low and q_low not in (job.title or "").lower() and q_low not in comp_name.lower() and q_low not in (job.description or "").lower():
            continue

        j_ver = str(job.last_updated_at or job.synced_at or job.posted_at or "")
        sc = score_usa_job_ats(
            resume_ctx,
            job_id=str(job.job_id),
            job_version=j_ver,
            title=job.title or "",
            description=job.description or "",
            location=job.location or "",
            work_mode=wm,
            is_remote=bool(job.is_remote),
            min_yoe=job.min_yoe or 0,
        )

        if exp_low != "all" and sc["experience_level"].lower() != exp_low:
            continue
        if sc["match_group"]:
            group_counts[sc["match_group"]] += 1
        if grp_target and sc["match_group"] != grp_target:
            continue

        parsed = urlparse(job.source_url or "")
        career_url = f"{parsed.scheme}://{parsed.netloc}" if parsed.scheme in ("http", "https") and parsed.netloc else job.source_url

        matched_items.append(
            {
                "job_id": str(job.job_id),
                "title": job.title,
                "company_name": comp_name,
                "location": job.location,
                "employment_type": job.employment_type or infer_employment_type(None, job.title or "", job.description or ""),
                "work_mode": wm,
                "is_remote": bool(job.is_remote),
                "salary_min": float(job.salary_min) if job.salary_min else None,
                "salary_max": float(job.salary_max) if job.salary_max else None,
                "source_name": src_name,
                "provider_name": job.provider_name or src_name,
                "is_official_employer": is_official,
                "official_career_url": career_url,
                "apply_url": job.source_url,
                "posted_at": job.posted_at.isoformat() if job.posted_at else None,
                "application_deadline": job.application_deadline.isoformat() if job.application_deadline else None,
                "availability_status": job.availability_status or "ACTIVE",
                **sc,
            }
        )

    sort_key = (sort_by or "ats_score").strip().lower()
    if sort_key == "newest":
        matched_items.sort(key=lambda x: (x["posted_at"] or "", x["is_official_employer"]), reverse=True)
    elif sort_key == "salary":
        matched_items.sort(key=lambda x: (x["salary_max"] or x["salary_min"] or 0.0, x["is_official_employer"]), reverse=True)
    elif sort_key == "experience":
        matched_items.sort(key=lambda x: (x["required_yoe"], x["ats_compatibility_score"] or 0.0))
    elif sort_key == "location":
        matched_items.sort(key=lambda x: ((x["location"] or "").lower(), -(x["ats_compatibility_score"] or 0.0)))
    else:
        matched_items.sort(
            key=lambda x: (
                x["ats_compatibility_score"] if x["ats_compatibility_score"] is not None else -1.0,
                1 if x["is_official_employer"] else 0,
                x["posted_at"] or "",
            ),
            reverse=True,
        )

    total = len(matched_items)
    total_pages = max(1, math.ceil(total / page_size)) if total > 0 else 1
    safe_page = max(1, min(page, total_pages))
    start = (safe_page - 1) * page_size

    return standard_success_response(
        {
            "has_resume": resume_ctx.has_resume,
            "resume_title": resume.title if resume else None,
            "resume_skills_count": len(resume_ctx.skills),
            "official_employer_count": official_total,
            "group_counts": group_counts,
            "jobs": matched_items[start : start + page_size],
            "total": total,
            "page": safe_page,
            "page_size": page_size,
            "total_pages": total_pages,
            "cache_stats": get_usa_ats_cache_stats(),
        }
    )


@router.get("/usa-recommendations/{job_id}")
async def get_usa_ats_recommendation_detail(
    job_id: str,
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
):
    """Return full job description + detailed 8-dimension ATS match explanation for a USA job."""
    try:
        job_uuid = uuid.UUID(job_id)
    except ValueError:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Invalid job ID.")

    row = (
        await db.execute(
            select(Job, Company, JobSource)
            .outerjoin(Company, Job.company_id == Company.company_id)
            .outerjoin(JobSource, Job.source_id == JobSource.source_id)
            .where(Job.job_id == job_uuid)
        )
    ).first()
    if not row:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Job not found.")
    job, company, src_obj = row

    profile, resume = await MatchingService.get_candidate_context(db, current_user)
    educations = []
    if profile:
        edu_res = await db.execute(select(Education).where(Education.profile_id == profile.profile_id))
        educations = edu_res.scalars().all()
    resume_ctx = build_usa_resume_profile(profile, resume, educations=educations)

    comp_name = (company.name if company else None) or job.company_name or "Company"
    src_name = (src_obj.source_name if src_obj else None) or job.source_platform or "Direct Portal"
    wm = job.work_mode or infer_work_mode(job.title or "", job.location or "", job.description or "", bool(job.is_remote))
    j_ver = str(job.last_updated_at or job.synced_at or job.posted_at or "")
    sc = score_usa_job_ats(
        resume_ctx,
        job_id=str(job.job_id),
        job_version=j_ver,
        title=job.title or "",
        description=job.description or "",
        location=job.location or "",
        work_mode=wm,
        is_remote=bool(job.is_remote),
        min_yoe=job.min_yoe or 0,
    )
    parsed = urlparse(job.source_url or "")
    career_url = f"{parsed.scheme}://{parsed.netloc}" if parsed.scheme in ("http", "https") and parsed.netloc else job.source_url
    return standard_success_response(
        {
            "job_id": str(job.job_id),
            "has_resume": resume_ctx.has_resume,
            "title": job.title,
            "company_name": comp_name,
            "location": job.location,
            "employment_type": job.employment_type or infer_employment_type(None, job.title or "", job.description or ""),
            "work_mode": wm,
            "salary_min": float(job.salary_min) if job.salary_min else None,
            "salary_max": float(job.salary_max) if job.salary_max else None,
            "source_name": src_name,
            "provider_name": job.provider_name or src_name,
            "is_official_employer": is_official_employer_listing(src_name, job.provider_name, job.source_url or ""),
            "official_career_url": career_url,
            "apply_url": job.source_url,
            "posted_at": job.posted_at.isoformat() if job.posted_at else None,
            "application_deadline": job.application_deadline.isoformat() if job.application_deadline else None,
            "availability_status": job.availability_status or "ACTIVE",
            "description": strip_html(job.description or ""),
            **sc,
        }
    )


@router.post("/calculate")
async def calculate_match_scores(
    payload: MatchCalculateRequest,
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
):
    """Compute Tri-Score: Best Match %, Job Match %, Resume Match %, and ATS Score %."""
    data = await MatchingService.calculate_for_job(db, current_user, payload.job_id)
    return standard_success_response(data)


@router.get("/job/{job_id}")
async def get_job_match_breakdown(
    job_id: str,
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
):
    """Fetch granular score breakdown and missing skills for target job."""
    data = await MatchingService.calculate_for_job(db, current_user, job_id)
    return standard_success_response(data)


@router.get("/recommended")
async def get_recommended_jobs(
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
):
    """Retrieve top AI-recommended jobs sorted by Best Match %."""
    data = await MatchingService.get_recommended_jobs(db, current_user)
    return standard_success_response(data)
