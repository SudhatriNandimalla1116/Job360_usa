"""Acceptance & unit tests for Job360 v4 Quality, Recency, Remote Eligibility, URL Retries & 6-Tier Dedup."""
from datetime import datetime, timedelta
from unittest.mock import AsyncMock

import httpx
import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.core.database import Base
from app.modules.jobs.aggregators import parse_posted_at_optional
from app.modules.jobs.availability import check_url_availability
from app.modules.jobs.models import Job, JobBoardHealth, JobSourceRef
from app.modules.jobs.quality import (
    canonicalize_application_url,
    classify_recency,
    classify_remote_eligibility,
    is_promotional_or_evergreen_listing,
    is_usa_eligible_remote,
    url_authority_rank,
)
from app.modules.jobs.schema_migration import migrate_sqlite_additive
from app.modules.jobs.usa_sync_service import upsert_usa_jobs


def test_promotional_and_evergreen_filtering():
    assert is_promotional_or_evergreen_listing("Connect with us at ICLR 2026!")[0] is True
    assert is_promotional_or_evergreen_listing("WPP Media – Expression of Interest: Growth Roles")[0] is True
    assert is_promotional_or_evergreen_listing("Talent Community - Dallas")[0] is True
    assert is_promotional_or_evergreen_listing("General Application - Aqueos Corporation")[0] is True
    assert is_promotional_or_evergreen_listing("Future Opportunities – Business Development Representative")[0] is True

    # Genuine named role merely tagged "Evergreen" must NOT be dropped
    assert is_promotional_or_evergreen_listing("Staff Nurse - Telemetry - Evergreen - DCMC")[0] is False
    assert is_promotional_or_evergreen_listing("Senior Software Engineer")[0] is False


def test_posted_at_never_fabricated_and_recency_buckets():
    assert parse_posted_at_optional(None) is None
    assert parse_posted_at_optional("") is None
    assert parse_posted_at_optional("not-a-real-date") is None

    now = datetime(2026, 12, 24, 12, 0, 0)
    assert classify_recency(now - timedelta(days=3), now) == ("very_recent", 3)
    assert classify_recency(now - timedelta(days=10), now) == ("recent", 10)
    assert classify_recency(now - timedelta(days=20), now) == ("active", 20)
    assert classify_recency(now - timedelta(days=38), now) == ("older", 38)
    assert classify_recency(now - timedelta(days=60), now) == ("stale", 60)
    assert classify_recency(None, now) == ("unknown", None)


def test_remote_eligibility_6_class_taxonomy():
    # Hybrid MUST NEVER be marked remote
    h = classify_remote_eligibility(title="Software Engineer (Hybrid)", location="Austin, TX", is_remote_flag=True)
    assert h["workplace_type"] == "HYBRID" and h["is_remote"] is False
    assert is_usa_eligible_remote(h["workplace_type"]) is False

    # Onsite MUST NEVER be marked remote
    o = classify_remote_eligibility(title="Registered Nurse", location="Dallas, TX", structured_workplace="onsite", is_remote_flag=False)
    assert o["workplace_type"] == "ONSITE" and o["is_remote"] is False

    # State-restricted remote
    rs = classify_remote_eligibility(title="Customer Support Specialist", location="Remote - CA, NY, TX", is_remote_flag=True)
    assert rs["workplace_type"] == "REMOTE_US_STATE_RESTRICTED" and rs["is_remote"] is True
    assert rs["remote_state_restrictions"] == "CA,NY,TX"
    assert is_usa_eligible_remote(rs["workplace_type"]) is True

    # Timezone-restricted remote
    rt = classify_remote_eligibility(
        title="Account Executive - Remote",
        location="Remote, United States",
        description="Must work EST business hours. US citizenship required.",
        is_remote_flag=True,
    )
    assert rt["workplace_type"] == "REMOTE_US_TIMEZONE_RESTRICTED" and rt["is_remote"] is True
    assert rt["remote_timezone_constraint"] is not None
    assert rt["work_auth_requirement"] is not None

    # Global remote
    rg = classify_remote_eligibility(title="Senior Engineer", location="Remote - Worldwide", description="Open globally including USA", is_remote_flag=True)
    assert rg["workplace_type"] == "REMOTE_GLOBAL" and rg["is_remote"] is True
    assert is_usa_eligible_remote(rg["workplace_type"], rg["remote_eligibility"]) is True

    # Standard nationwide remote USA
    ru = classify_remote_eligibility(title="Backend Engineer", location="Remote, USA", is_remote_flag=True)
    assert ru["workplace_type"] == "REMOTE_USA" and ru["is_remote"] is True


def test_canonical_url_and_authority_rank():
    u1 = canonicalize_application_url("https://job-boards.greenhouse.io/stripe/jobs/123?utm_source=linkedin&gh_src=abc#apply")
    u2 = canonicalize_application_url("https://boards.greenhouse.io/stripe/jobs/123/?ref=indeed")
    assert u1 == u2 == "https://boards.greenhouse.io/stripe/jobs/123"
    assert url_authority_rank(u1, "greenhouse") > url_authority_rank("https://jooble.org/jdp/123", "jooble")
    assert url_authority_rank(u1, "greenhouse") > url_authority_rank("https://www.adzuna.com/land/ad/123", "adzuna")


@pytest.mark.asyncio
async def test_url_availability_retries_and_consecutive_failures():
    req = httpx.Request("GET", "https://example.com/job/1")
    client = AsyncMock(spec=httpx.AsyncClient)

    # Single 404 must NOT close immediately (returns UNKNOWN pending recheck)
    client.get = AsyncMock(return_value=httpx.Response(404, request=req))
    st1, r1 = await check_url_availability(client, "https://example.com/job/1", previous_failures=0, min_consecutive_failures=2)
    assert st1 == "UNKNOWN" and "pending_recheck" in (r1 or "")

    # Second consecutive 404 confirms CLOSED
    st2, r2 = await check_url_availability(client, "https://example.com/job/1", previous_failures=1, min_consecutive_failures=2)
    assert st2 == "CLOSED" and r2 == "http_404"

    # Transient 503 retries and recovers to ACTIVE
    client.get = AsyncMock(
        side_effect=[httpx.Response(503, request=req), httpx.Response(200, text="<html>Apply now</html>", request=req)]
    )
    st3, _ = await check_url_availability(client, "https://example.com/job/1", max_retries=1)
    assert st3 == "ACTIVE" and client.get.await_count == 2


@pytest.mark.asyncio
async def test_6tier_dedup_source_refs_promo_skip_and_distinct_reqs():
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    sm = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)

    base_items = [
        # Promotional event must be skipped
        {
            "company": "IMC",
            "title": "Connect with us at ICLR 2026!",
            "location": "Chicago, IL, United States",
            "source_url": "https://boards.greenhouse.io/imc/jobs/999",
            "description": "Come meet us.",
        },
        # Invalid URL must be skipped
        {
            "company": "Acme",
            "title": "Data Analyst",
            "location": "Austin, TX, USA",
            "source_url": "not-a-url",
            "description": "Invalid url job.",
        },
        # Valid job 1 (from Jooble aggregator) with unknown posted_at -> MUST remain None
        {
            "company": "Acme Technologies Inc.",
            "title": "Senior Backend Engineer",
            "location": "Austin, TX, USA",
            "source_name": "Jooble USA",
            "source_url": "https://jooble.org/jdp/111?utm_source=x",
            "description": "Build distributed Python APIs in Austin Texas.",
            "external_requisition_id": "REQ-5001",
            "posted_at": None,
        },
        # Distinct requisition at same company/title/location -> MUST NOT merge!
        {
            "company": "Acme Technologies Inc.",
            "title": "Senior Backend Engineer",
            "location": "Austin, TX, USA",
            "source_name": "Greenhouse ATS",
            "provider_job_id": "gh:888",
            "external_requisition_id": "REQ-5002",
            "source_url": "https://boards.greenhouse.io/acme/jobs/888",
            "description": "Second distinct opening REQ-5002.",
        },
    ]

    # Cross-provider match on REQ-5001 with minor title variation + official GH URL
    gh_match = [
        {
            "company": "Acme",
            "title": "Sr. Backend Engineer",
            "location": "Austin, TX, United States",
            "source_name": "Greenhouse ATS",
            "provider_job_id": "gh:5001",
            "external_requisition_id": "REQ-5001",
            "source_url": "https://boards.greenhouse.io/acme/jobs/5001?gh_src=xyz",
            "description": "Official posting for distributed Python APIs in Austin Texas.",
        }
    ]

    async with sm() as db:
        r1 = await upsert_usa_jobs(db, base_items, provider_key="jooble")
        assert r1["promo_skipped"] == 1
        assert r1["invalid_url_skipped"] == 1
        assert r1["inserted"] == 2  # REQ-5001 and REQ-5002 kept separate!

        r2 = await upsert_usa_jobs(db, gh_match, provider_key="greenhouse")
        assert r2["inserted"] == 0
        assert r2["updated"] == 1  # URL upgraded to official GH URL

        jobs = (await db.execute(select(Job))).scalars().all()
        assert len(jobs) == 2
        req1 = next(j for j in jobs if j.external_requisition_id == "REQ-5001")
        assert req1.posted_at is None  # never fabricated!
        assert req1.first_seen_at is not None and req1.last_seen_at is not None
        assert req1.source_url.startswith("https://boards.greenhouse.io/acme/jobs/5001")
        assert req1.duplicate_confidence is not None and float(req1.duplicate_confidence) >= 0.9

        refs = (await db.execute(select(JobSourceRef).where(JobSourceRef.job_id == req1.job_id))).scalars().all()
        assert len(refs) == 1  # Secondary Greenhouse cross-provider ref recorded (primary origin stays on Job)
        assert refs[0].provider_name == "Greenhouse ATS"

        # Verify JobBoardHealth table is usable
        db.add(JobBoardHealth(board_key="greenhouse:acme", ats="greenhouse", slug="acme", status="OK", active_jobs=2))
        await db.commit()

    await engine.dispose()


def test_additive_sqlite_migration_idempotent(tmp_path):
    db_file = tmp_path / "mig_test.db"
    import sqlite3
    conn = sqlite3.connect(str(db_file))
    conn.execute("CREATE TABLE jobs (job_id TEXT PRIMARY KEY, synced_at DATETIME, last_checked_at DATETIME, posted_at DATETIME)")
    conn.execute("INSERT INTO jobs VALUES ('j1', '2026-12-01 10:00:00', '2026-12-02 10:00:00', NULL)")
    conn.commit()
    conn.close()

    res1 = migrate_sqlite_additive(db_file)
    assert "first_seen_at" in res1["added_columns"]
    assert "workplace_type" in res1["added_columns"]
    res2 = migrate_sqlite_additive(db_file)
    assert res2["added_columns"] == []  # idempotent!

    conn = sqlite3.connect(str(db_file))
    row = conn.execute("SELECT posted_at, first_seen_at, last_seen_at FROM jobs WHERE job_id='j1'").fetchone()
    conn.close()
    assert row[0] is None  # NEVER fabricated posted_at!
    assert row[1] == "2026-12-01 10:00:00"
    assert row[2] == "2026-12-02 10:00:00"
