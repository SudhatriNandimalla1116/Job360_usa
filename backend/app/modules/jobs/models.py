"""Job Exploration & Aggregation Models (Section 8.2: companies, job_sources, jobs, saved_jobs)"""
import uuid
from datetime import datetime
from sqlalchemy import Boolean, Column, DateTime, Enum, ForeignKey, Index, Integer, Numeric, String, Text
from app.core.database import Base
from app.core.db_types import GUID, VectorType


class Company(Base):
    __tablename__ = "companies"

    company_id = Column(GUID(), primary_key=True, default=uuid.uuid4)
    name = Column(String(255), unique=True, nullable=False, index=True)
    domain = Column(String(255), nullable=True)
    logo_url = Column(String(500), nullable=True)
    industry = Column(String(100), nullable=True)
    size_range = Column(String(50), nullable=True)


class JobSource(Base):
    __tablename__ = "job_sources"

    source_id = Column(GUID(), primary_key=True, default=uuid.uuid4)
    source_name = Column(String(100), nullable=False)
    source_type = Column(Enum("API", "PARTNER", "FEED", "PROXY_SCRAPER", name="source_type_enum"), nullable=False)
    base_url = Column(String(500), nullable=True)
    is_active = Column(Boolean, default=True)


class Job(Base):
    __tablename__ = "jobs"

    job_id = Column(GUID(), primary_key=True, default=uuid.uuid4)
    company_id = Column(GUID(), ForeignKey("companies.company_id"), nullable=True, index=True)
    source_id = Column(GUID(), ForeignKey("job_sources.source_id"), nullable=True, index=True)
    title = Column(String(255), nullable=False, index=True)
    company_name = Column(String(255), nullable=True)
    description = Column(Text, nullable=False)
    location = Column(String(255), nullable=True)
    is_remote = Column(Boolean, default=False)
    min_yoe = Column(Integer, default=0)
    salary_min = Column(Numeric(12, 2), nullable=True)
    salary_max = Column(Numeric(12, 2), nullable=True)
    source_url = Column(String(1000), nullable=False)
    source_platform = Column(String(100), nullable=True)
    embedding = Column(VectorType(1024), nullable=True)
    deduplication_hash = Column(String(32), unique=True, nullable=False, index=True)
    status = Column(Enum("ACTIVE", "CLOSED", name="job_status_enum"), default="ACTIVE", index=True)
    availability_status = Column(String(20), default="ACTIVE", nullable=False, index=True)
    application_deadline = Column(DateTime, nullable=True, index=True)
    last_validated_at = Column(DateTime, nullable=True, index=True)
    closure_reason = Column(String(255), nullable=True)
    created_by_user_id = Column(GUID(), ForeignKey("users.user_id"), nullable=True, index=True)
    provider_name = Column(String(60), nullable=True, index=True)
    provider_job_id = Column(String(180), nullable=True, index=True)
    employment_type = Column(String(60), nullable=True)
    work_mode = Column(String(20), nullable=True)
    workplace_type = Column(String(40), nullable=True, index=True)
    remote_eligibility = Column(String(120), nullable=True)
    remote_state_restrictions = Column(String(200), nullable=True)
    remote_timezone_constraint = Column(String(120), nullable=True)
    work_auth_requirement = Column(String(200), nullable=True)
    canonical_url = Column(String(1000), nullable=True, index=True)
    external_requisition_id = Column(String(120), nullable=True, index=True)
    duplicate_group_id = Column(String(64), nullable=True, index=True)
    duplicate_confidence = Column(Numeric(4, 3), nullable=True)
    duplicate_match_reason = Column(String(120), nullable=True)
    recency_bucket = Column(String(20), nullable=True, index=True)
    posted_at = Column(DateTime, nullable=True, index=True)
    first_seen_at = Column(DateTime, nullable=True, index=True)
    last_seen_at = Column(DateTime, nullable=True, index=True)
    synced_at = Column(DateTime, default=datetime.utcnow, nullable=True)
    last_checked_at = Column(DateTime, nullable=True, index=True)
    last_updated_at = Column(DateTime, nullable=True, index=True)
    missing_checks = Column(Integer, default=0, nullable=False)


class JobSourceRef(Base):
    """Preserves every cross-provider source reference merged onto a canonical Job row."""
    __tablename__ = "job_source_refs"

    ref_id = Column(GUID(), primary_key=True, default=uuid.uuid4)
    job_id = Column(GUID(), ForeignKey("jobs.job_id"), nullable=False, index=True)
    provider_name = Column(String(60), nullable=False)
    provider_job_id = Column(String(180), nullable=True)
    external_requisition_id = Column(String(120), nullable=True)
    source_url = Column(String(1000), nullable=False)
    match_reason = Column(String(120), nullable=True)
    match_confidence = Column(Numeric(4, 3), nullable=True)
    first_seen_at = Column(DateTime, default=datetime.utcnow, nullable=True)
    last_seen_at = Column(DateTime, default=datetime.utcnow, nullable=True)


class JobBoardHealth(Base):
    """Per-board ATS health, recency, remote eligibility, and failure telemetry."""
    __tablename__ = "job_board_health"

    board_key = Column(String(180), primary_key=True)
    ats = Column(String(40), nullable=False, index=True)
    slug = Column(String(120), nullable=False)
    career_url = Column(String(500), nullable=True)
    api_url = Column(String(500), nullable=True)
    status = Column(String(30), default="UNKNOWN", nullable=False)
    last_success_at = Column(DateTime, nullable=True)
    active_jobs = Column(Integer, default=0, nullable=False)
    recent_30d_jobs = Column(Integer, default=0, nullable=False)
    remote_usa_jobs = Column(Integer, default=0, nullable=False)
    rejected_count = Column(Integer, default=0, nullable=False)
    consecutive_failures = Column(Integer, default=0, nullable=False)
    last_error = Column(String(500), nullable=True)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)


class UsaProviderSyncState(Base):
    __tablename__ = "usa_provider_sync_states"

    provider = Column(String(40), primary_key=True)
    display_name = Column(String(80), nullable=False)
    enabled = Column(Boolean, default=True, nullable=False)
    configured = Column(Boolean, default=False, nullable=False)
    interval_minutes = Column(Integer, default=360, nullable=False)
    max_requests_per_run = Column(Integer, default=10, nullable=False)
    status = Column(String(30), default="IDLE", nullable=False)
    last_started_at = Column(DateTime, nullable=True)
    last_success_at = Column(DateTime, nullable=True)
    next_scheduled_at = Column(DateTime, nullable=True)
    cooldown_until = Column(DateTime, nullable=True)
    requests_made = Column(Integer, default=0, nullable=False)
    raw_returned = Column(Integer, default=0, nullable=False)
    valid_usa = Column(Integer, default=0, nullable=False)
    inserted_count = Column(Integer, default=0, nullable=False)
    updated_count = Column(Integer, default=0, nullable=False)
    duplicates_skipped = Column(Integer, default=0, nullable=False)
    closed_count = Column(Integer, default=0, nullable=False)
    api_errors = Column(Integer, default=0, nullable=False)
    rate_limit_errors = Column(Integer, default=0, nullable=False)
    remaining_quota = Column(String(80), nullable=True)
    last_error = Column(String(500), nullable=True)
    total_stored_usa = Column(Integer, default=0, nullable=False)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)


class SavedJob(Base):
    __tablename__ = "saved_jobs"

    saved_id = Column(GUID(), primary_key=True, default=uuid.uuid4)
    user_id = Column(GUID(), ForeignKey("users.user_id"), nullable=False, index=True)
    job_id = Column(GUID(), ForeignKey("jobs.job_id"), nullable=False, index=True)
    folder = Column(String(100), default="Default")
    notes = Column(Text, nullable=True)
    saved_at = Column(DateTime, default=datetime.utcnow, nullable=False)

    __table_args__ = (
        Index("idx_unique_user_saved_job", "user_id", "job_id", unique=True),
    )
