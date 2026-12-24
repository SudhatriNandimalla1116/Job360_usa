"""Unit tests for UTC deadline parsing, availability statuses, and non-destructive soft-expiration."""
from datetime import datetime, timedelta

import httpx
import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

import app.modules.auth.models  # noqa: F401
from app.core.database import Base
from app.modules.jobs.availability import (
    check_url_availability,
    evaluate_deadline_and_text,
    extract_deadline_from_text,
    has_confirmed_closed_text,
    parse_deadline_utc,
    revalidate_usa_deadlines,
)
from app.modules.jobs.models import Job


def test_parse_deadline_utc_and_text_rules():
    assert parse_deadline_utc(None) is None
    assert parse_deadline_utc("") is None
    # ISO UTC and offset conversion
    assert parse_deadline_utc("2026-12-25T10:00:00Z") == datetime(2026, 12, 25, 10, 0, 0)
    assert parse_deadline_utc("2026-12-25T15:30:00+05:30") == datetime(2026, 12, 25, 10, 0, 0)
    # Date-only defaults to end of day UTC
    assert parse_deadline_utc("2026-12-25") == datetime(2026, 12, 25, 23, 59, 59)
    # JD text extraction
    assert extract_deadline_from_text("Application deadline: Dec 25, 2026.") == datetime(2026, 12, 25, 23, 59, 59)
    assert extract_deadline_from_text("Posted Dec 1, 2026. Great benefits.") is None  # never invent from posting date


def test_closed_text_ignores_open_until_filled():
    assert has_confirmed_closed_text("Engineer", "Position remains open until position is filled.") is None
    assert has_confirmed_closed_text("Engineer", "Accepting applications until filled.") is None
    assert has_confirmed_closed_text("TAM", "This position is filled by a passionate engineer.") is None
    assert has_confirmed_closed_text("Engineer", "Sorry, we are no longer accepting applications.") is not None
    assert has_confirmed_closed_text("Engineer", "Applications are now closed.") is not None


@pytest.mark.asyncio
async def test_revalidate_and_url_probe_preserve_india_and_history():
    now = datetime(2026, 12, 22, 12, 0, 0)
    st_exp, r_exp = evaluate_deadline_and_text(
        title="Backend Eng", description="Great role", deadline=now - timedelta(days=1), now=now
    )
    assert st_exp == "EXPIRED" and "deadline_passed" in (r_exp or "")

    st_open, _ = evaluate_deadline_and_text(
        title="Backend Eng", description="Great role", deadline=None, now=now
    )
    assert st_open == "ACTIVE"

    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    sm = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)

    async with sm() as db:
        db.add_all([
            Job(
                title="Expired USA Job",
                company_name="Acme",
                location="Austin, TX, USA",
                description="Application deadline: Dec 1, 2025",
                source_url="https://example.com/1",
                deduplication_hash="1" * 32,
                status="ACTIVE",
                availability_status="ACTIVE",
            ),
            Job(
                title="Closed USA Job",
                company_name="Beta",
                location="New York, NY, USA",
                description="This job is no longer accepting applications.",
                source_url="https://example.com/2",
                deduplication_hash="2" * 32,
                status="ACTIVE",
                availability_status="ACTIVE",
            ),
            Job(
                title="Open India Job",
                company_name="TCS",
                location="Bengaluru, India",
                description="Application deadline: Dec 1, 2020",
                source_url="https://example.in/3",
                deduplication_hash="3" * 32,
                status="ACTIVE",
                availability_status="ACTIVE",
            ),
        ])
        await db.commit()

        stats = await revalidate_usa_deadlines(db, include_india=False)
        assert stats["expired"] == 1
        assert stats["closed"] == 1
        assert stats["india_skipped"] == 1

        all_rows = (await db.execute(select(Job))).scalars().all()
        assert len(all_rows) == 3  # nothing deleted!
        by_title = {j.title: j for j in all_rows}
        assert by_title["Expired USA Job"].availability_status == "EXPIRED"
        assert by_title["Closed USA Job"].availability_status == "CLOSED"
        assert by_title["Open India Job"].availability_status == "ACTIVE"

    await engine.dispose()

    def handler(req: httpx.Request) -> httpx.Response:
        if "gone" in str(req.url):
            return httpx.Response(404)
        if "blocked" in str(req.url):
            return httpx.Response(403)
        if "closed-page" in str(req.url):
            return httpx.Response(200, text="<html><body>Sorry, this job has expired.</body></html>")
        return httpx.Response(200, text="<html><body>Apply now!</body></html>")

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        # Single 404 or single page-closed hit stays UNKNOWN pending consecutive recheck
        assert (await check_url_availability(client, "https://x.com/gone"))[0] == "UNKNOWN"
        assert (await check_url_availability(client, "https://x.com/gone", previous_failures=1))[0] == "CLOSED"
        assert (await check_url_availability(client, "https://x.com/blocked"))[0] == "UNKNOWN"
        assert (await check_url_availability(client, "https://x.com/closed-page"))[0] == "UNKNOWN"
        assert (await check_url_availability(client, "https://x.com/closed-page", previous_failures=1))[0] == "CLOSED"
        assert (await check_url_availability(client, "https://x.com/open"))[0] == "ACTIVE"
