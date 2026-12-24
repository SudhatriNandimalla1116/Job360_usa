"""Unit tests for continuous USA job scheduler, upsert/update logic, dedup, and closure confirmation."""
from datetime import datetime, timedelta
from unittest.mock import AsyncMock, patch

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.core.database import Base
from app.modules.jobs.models import Job
from app.modules.jobs.usa_sync_service import UsaJobScheduler, ensure_provider_states, upsert_usa_jobs


@pytest.mark.asyncio
async def test_upsert_insert_update_dedup_requisitions_and_closure():
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    sm = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)

    orig_posted = datetime(2026, 12, 10, 9, 0, 0)
    base_item = {
        "company": "Stripe",
        "domain": "stripe.com",
        "source_name": "Greenhouse ATS",
        "source_type": "FEED",
        "title": "Senior Backend Engineer",
        "location": "San Francisco, CA, USA",
        "is_remote": False,
        "salary_min": 180000.0,
        "salary_max": 220000.0,
        "source_url": "https://boards.greenhouse.io/stripe/jobs/111111",
        "description": "Build resilient distributed payment APIs in Go and Python at Stripe.",
        "posted_at": orig_posted,
    }
    diff_req_item = {
        **base_item,
        "source_url": "https://boards.greenhouse.io/stripe/jobs/222222",
        "provider_job_id": "gh:222222",
    }

    async with sm() as db:
        # 1. Insert two legitimate distinct requisitions at the same company
        res1 = await upsert_usa_jobs(db, [base_item, diff_req_item], provider_key="greenhouse")
        assert res1["inserted"] == 2
        assert res1["updated"] == 0

        # 2. Update salary & description on req 111111 -> posted_at must remain unchanged
        updated_item = {
            **base_item,
            "salary_min": 195000.0,
            "salary_max": 240000.0,
            "description": "Build resilient distributed payment APIs in Go, Rust, and Python at Stripe HQ.",
        }
        res2 = await upsert_usa_jobs(db, [updated_item], provider_key="greenhouse")
        assert res2["inserted"] == 0
        assert res2["updated"] == 1

        j1 = (
            await db.execute(select(Job).where(Job.provider_job_id == "gh:111111"))
        ).scalar_one()
        assert float(j1.salary_min) == 195000.0
        assert j1.posted_at == orig_posted
        assert j1.last_updated_at is not None
        assert j1.last_checked_at is not None

        # 3. Cross-provider duplicate (same company/title/loc, different aggregator URL) is skipped
        dup_item = {
            "company": "Stripe",
            "source_name": "Adzuna USA",
            "source_type": "API",
            "title": "Senior Backend Engineer",
            "location": "San Francisco, CA, United States",
            "is_remote": False,
            "source_url": "https://www.adzuna.com/land/ad/99999999",
            "description": "Build resilient distributed payment APIs in Go, Rust, and Python at Stripe HQ.",
        }
        res3 = await upsert_usa_jobs(db, [dup_item], provider_key="adzuna")
        assert res3["inserted"] == 0

        # 4. Safe closure confirmation: missing once keeps ACTIVE; missing twice marks CLOSED
        miss1 = await upsert_usa_jobs(
            db,
            [updated_item],
            provider_key="greenhouse",
            seen_full_board_hosts=["boards.greenhouse.io/stripe/"],
        )
        assert miss1["closed"] == 0
        j2 = (
            await db.execute(select(Job).where(Job.provider_job_id == "gh:222222"))
        ).scalar_one()
        assert j2.status == "ACTIVE"
        assert j2.missing_checks == 1

        miss2 = await upsert_usa_jobs(
            db,
            [updated_item],
            provider_key="greenhouse",
            seen_full_board_hosts=["boards.greenhouse.io/stripe/"],
        )
        assert miss2["closed"] == 1
        await db.refresh(j2)
        assert j2.status == "CLOSED"

    await engine.dispose()


@pytest.mark.asyncio
async def test_scheduler_failure_recovery_and_isolation():
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    sm = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)

    sched = UsaJobScheduler()
    # Adzuna is paused due to 22/25 monthly quota usage and must make zero API calls
    with patch.object(sched, "_fetch_provider", new=AsyncMock(side_effect=RuntimeError("must not be called"))):
        res_az = await sched.run_provider_sync("adzuna", trigger="SCHEDULED", session_factory=sm)
    assert res_az["status"] == "QUOTA_NEAR_LIMIT"
    assert res_az["requests_made"] == 0

    # Non-paused provider failure transitions cleanly to ERROR and never leaks API key
    with patch.object(sched, "_fetch_provider", new=AsyncMock(side_effect=RuntimeError("boom api_key=secret"))):
        res = await sched.run_provider_sync("jsearch", trigger="SCHEDULED", session_factory=sm)
    assert res["status"] == "ERROR"
    assert res["api_errors"] == 1
    assert res["next_scheduled_at"] is not None

    # Jooble respects cooldown and skips HTTP call
    async with sm() as db:
        await ensure_provider_states(db)
    with patch("app.modules.jobs.usa_sync_service._read_jooble_cooldown", return_value=datetime.utcnow() + timedelta(hours=5)):
        jres = await sched.run_provider_sync("jooble", trigger="SCHEDULED", session_factory=sm)
    assert jres["status"] == "COOLDOWN"

    await engine.dispose()
