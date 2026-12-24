"""Unit tests for explainable USA resume-based ATS matching, versioned caching, and official employer attribution."""
from datetime import datetime
from types import SimpleNamespace

from app.modules.matching.usa_ats_matcher import (
    build_usa_resume_profile,
    classify_match_group,
    is_official_employer_listing,
    score_usa_job_ats,
)


def _mk_resume(rid: str, text: str, skills=None):
    return SimpleNamespace(
        resume_id=rid,
        created_at=datetime(2026, 12, 20, 10, 0, 0),
        raw_text=text,
        parsed_json={"skills": skills or []},
    )


def _mk_profile(location: str = "San Francisco, CA", remote_pref: str = "REMOTE", yoe: float = 4.0):
    return SimpleNamespace(location=location, remote_pref=remote_pref, yoe=yoe, skills=[])


def test_missing_resume_never_fabricates_scores():
    ctx = build_usa_resume_profile(_mk_profile(), None)
    assert ctx.has_resume is False
    res = score_usa_job_ats(
        ctx,
        job_id="j-none",
        job_version="v1",
        title="Software Engineer",
        description="Python, AWS, Docker, Kubernetes, PostgreSQL",
        location="Remote, USA",
        work_mode="Remote",
        is_remote=True,
        min_yoe=2,
    )
    assert res["ats_compatibility_score"] is None
    assert res["match_group"] is None


def test_match_groups_and_official_employer_detection():
    assert classify_match_group(92.0) == "Excellent Match"
    assert classify_match_group(84.0) == "Strong Match"
    assert classify_match_group(73.0) == "Good Match"
    assert classify_match_group(60.0) == "Partial Match"
    assert classify_match_group(35.0) == "Low Match"

    assert is_official_employer_listing("Greenhouse ATS", "Greenhouse ATS", "https://boards.greenhouse.io/stripe/jobs/1") is True
    assert is_official_employer_listing("Ashby ATS", "Ashby ATS", "https://jobs.ashbyhq.com/openai/abc") is True
    assert is_official_employer_listing("Lever ATS", "Lever ATS", "https://jobs.lever.co/palantir/xyz") is True
    assert is_official_employer_listing("Workday ATS", "Workday ATS", "https://nvidia.wd5.myworkdayjobs.com/x") is True
    assert is_official_employer_listing("Adzuna USA", "Adzuna USA", "https://www.adzuna.com/land/ad/123") is False
    assert is_official_employer_listing("boards.greenhouse.io", "Jooble USA", "https://jooble.org/jdp/123") is False


def test_tech_vs_nontech_resumes_and_cache_invalidation():
    prof = _mk_profile()
    tech_res = _mk_resume(
        "r-tech",
        "Senior Backend Engineer with 5 years of experience. Skills: Python, FastAPI, PostgreSQL, Docker, Kubernetes, AWS, Terraform. "
        "Projects: Built distributed microservices API on AWS EKS reducing latency by 40%. AWS Certified Solutions Architect. Bachelor of Science in Computer Science.",
        skills=["Python", "FastAPI", "PostgreSQL", "Docker", "Kubernetes", "AWS", "Terraform"],
    )
    nurse_res = _mk_resume(
        "r-rn",
        "Registered Nurse (BSN / RN) with 5 years of experience in ICU patient care, EHR charting, medication administration, HIPAA compliance, and clinical triage. "
        "Active RN license. Bachelor of Science in Nursing.",
        skills=["Patient Care", "HIPAA", "Nursing", "Clinical Triage"],
    )

    sw_jd = (
        "Seeking a Senior Backend Engineer with 4+ years of experience in Python, FastAPI, PostgreSQL, Docker, and AWS. "
        "Preferred: Kubernetes, Terraform. AWS Certified preferred. Bachelor's degree in Computer Science."
    )
    rn_jd = (
        "Seeking a Registered Nurse (RN) with 3+ years of experience in ICU patient care, HIPAA compliance, and EHR charting. "
        "Active RN license required. Bachelor's degree required."
    )

    tech_ctx = build_usa_resume_profile(prof, tech_res)
    nurse_ctx = build_usa_resume_profile(prof, nurse_res)

    tech_on_sw = score_usa_job_ats(
        tech_ctx, job_id="sw-1", job_version="v1", title="Senior Backend Engineer",
        description=sw_jd, location="Remote, USA", work_mode="Remote", is_remote=True, min_yoe=4,
    )
    nurse_on_sw = score_usa_job_ats(
        nurse_ctx, job_id="sw-1", job_version="v1", title="Senior Backend Engineer",
        description=sw_jd, location="Remote, USA", work_mode="Remote", is_remote=True, min_yoe=4,
    )
    nurse_on_rn = score_usa_job_ats(
        nurse_ctx, job_id="rn-1", job_version="v1", title="Registered Nurse - ICU",
        description=rn_jd, location="Remote, USA", work_mode="Remote", is_remote=True, min_yoe=3,
    )
    tech_on_rn = score_usa_job_ats(
        tech_ctx, job_id="rn-1", job_version="v1", title="Registered Nurse - ICU",
        description=rn_jd, location="Remote, USA", work_mode="Remote", is_remote=True, min_yoe=3,
    )

    assert tech_on_sw["ats_compatibility_score"] > nurse_on_sw["ats_compatibility_score"] + 25
    assert nurse_on_rn["ats_compatibility_score"] > tech_on_rn["ats_compatibility_score"] + 20
    assert "Python" in tech_on_sw["matched_skills"]
    assert "RN License" in nurse_on_rn["matched_certifications"]
    assert len(tech_on_sw["explanation"]) >= 3

    # Changing the resume invalidates the versioned cache and updates scores
    upgraded_res = _mk_resume("r-tech-v2", tech_res.raw_text + "\nCI/CD, Redis, Kafka, GraphQL", skills=tech_res.parsed_json["skills"])
    upgraded_ctx = build_usa_resume_profile(prof, upgraded_res)
    assert upgraded_ctx.version_key != tech_ctx.version_key
