"""Unit tests for India-only job aggregators, timestamp parsing, and JobService sync/search."""
from datetime import datetime, timedelta
from unittest.mock import AsyncMock, patch

import httpx
import pytest
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.core.database import Base
from app.modules.auth.models import User
from app.modules.jobs.models import Job
from app.modules.jobs.aggregators import (
    fetch_adzuna_india,
    fetch_jsearch_india,
    fetch_jooble_india,
    is_india_job,
    parse_posted_at,
    parse_rss_jobs,
    strip_html,
)
from app.modules.jobs.service import JobService, matches_target_roles
from app.modules.tracker.service import TrackerService


def test_is_india_job_filters_strictly():
    assert is_india_job("Bengaluru, India") is True
    assert is_india_job("Hyderabad") is True
    assert is_india_job("Gurugram, Haryana") is True
    assert is_india_job("Remote (India)") is True
    assert is_india_job("Remote", title="Backend Engineer - India") is True

    assert is_india_job("San Francisco, CA") is False
    assert is_india_job("London, United Kingdom") is False
    assert is_india_job("Remote (US Only)") is False
    assert is_india_job("US-Remote", title="Account Executive", description="Global offices including India") is False
    assert is_india_job("Remote", title="Backend Engineer", description="US timezone only") is False
    assert is_india_job("") is False


def test_parse_posted_at_formats():
    iso_utc = parse_posted_at("2026-12-01T10:30:00Z")
    assert iso_utc == datetime(2026, 12, 1, 10, 30, 0)

    iso_ist = parse_posted_at("2026-12-01T16:00:00+05:30")
    assert iso_ist == datetime(2026, 12, 1, 10, 30, 0)

    rfc_dt = parse_posted_at("Tue, 01 Dec 2026 09:15:00 GMT")
    assert rfc_dt == datetime(2026, 12, 1, 9, 15, 0)

    epoch_sec = parse_posted_at(1764585000)
    assert isinstance(epoch_sec, datetime)

    epoch_ms = parse_posted_at(1764585000000)
    assert epoch_ms == epoch_sec

    rel_hours = parse_posted_at("3 hours ago")
    assert datetime.utcnow() - rel_hours >= timedelta(hours=2, minutes=59)

    rel_days = parse_posted_at("2 days ago")
    assert datetime.utcnow() - rel_days >= timedelta(days=1, hours=23)


def test_strip_html_and_rss_parser():
    cleaned = strip_html("<p>Build <b>APIs</b> &amp; services.<br>Bengaluru</p>")
    assert "Build APIs & services." in cleaned
    assert "Bengaluru" in cleaned

    double_escaped = strip_html("&lt;div class=&quot;content-intro&quot;&gt;&lt;p&gt;Figma India&lt;/p&gt;&lt;/div&gt;")
    assert double_escaped == "Figma India"

    xml = """<?xml version="1.0" encoding="UTF-8"?>
    <rss version="2.0"><channel>
      <item>
        <title>Python Developer - Pune</title>
        <link>https://example.in/jobs/1</link>
        <description>&lt;p&gt;FastAPI &amp;amp; PostgreSQL&lt;/p&gt;</description>
        <pubDate>Tue, 01 Dec 2026 08:00:00 GMT</pubDate>
      </item>
    </channel></rss>"""
    parsed = parse_rss_jobs(xml, "IndiaRSS", "https://example.in")
    assert len(parsed) == 1
    assert parsed[0]["title"] == "Python Developer - Pune"
    assert parsed[0]["posted_at"] == datetime(2026, 12, 1, 8, 0, 0)


@pytest.mark.asyncio
async def test_provider_fetchers_filter_non_india_and_keep_posted_at():
    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if "adzuna.com" in url:
            return httpx.Response(
                200,
                json={
                    "results": [
                        {
                            "title": "Python Engineer",
                            "description": "FastAPI in Bengaluru",
                            "created": "2026-12-01T07:00:00Z",
                            "redirect_url": "https://adzuna.in/job/1",
                            "salary_min": 1800000,
                            "salary_max": 2500000,
                            "company": {"display_name": "Acme India"},
                            "location": {"display_name": "Bengaluru, Karnataka"},
                        },
                        {
                            "title": "US Engineer",
                            "description": "San Francisco role",
                            "created": "2026-12-01T07:00:00Z",
                            "redirect_url": "https://adzuna.com/job/2",
                            "company": {"display_name": "US Corp"},
                            "location": {"display_name": "San Francisco, USA"},
                        },
                    ]
                },
            )
        if "jooble.org" in url:
            if b'"page": "1"' not in request.content and b'"page":"1"' not in request.content:
                return httpx.Response(200, json={"jobs": []})
            return httpx.Response(
                200,
                json={
                    "jobs": [
                        {
                            "title": "React Developer",
                            "company": "Flipkart",
                            "location": "Hyderabad",
                            "snippet": "Next.js & TypeScript",
                            "updated": "2026-12-01T09:30:00+00:00",
                            "link": "https://in.jooble.org/job/1",
                            "source": "Naukri",
                        }
                    ]
                },
            )
        if "jsearch.p.rapidapi.com" in url:
            return httpx.Response(
                200,
                json={
                    "data": [
                        {
                            "employer_name": "Razorpay",
                            "job_publisher": "Naukri",
                            "job_title": "SDE 2",
                            "job_city": "Bengaluru",
                            "job_state": "KA",
                            "job_country": "IN",
                            "job_is_remote": False,
                            "job_apply_link": "https://www.naukri.com/job/123",
                            "job_description": "Python and Go backend",
                            "job_posted_at_datetime_utc": "2026-12-01T11:00:00.000Z",
                        }
                    ]
                },
            )
        return httpx.Response(404)

    transport = httpx.MockTransport(handler)
    async with httpx.AsyncClient(transport=transport) as client:
        adzuna_jobs = await fetch_adzuna_india(client, "Python", "id", "key")
        jooble_jobs = await fetch_jooble_india(client, "React", "key")
        jsearch_jobs = await fetch_jsearch_india(client, "SDE", "key")

    assert len(adzuna_jobs) == 1
    assert adzuna_jobs[0]["company"] == "Acme India"
    assert adzuna_jobs[0]["posted_at"] == datetime(2026, 12, 1, 7, 0, 0)

    assert len(jooble_jobs) == 1
    assert jooble_jobs[0]["source_name"] == "Naukri"
    assert jooble_jobs[0]["posted_at"] == datetime(2026, 12, 1, 9, 30, 0)

    assert len(jsearch_jobs) == 1
    assert jsearch_jobs[0]["source_name"] == "Naukri"
    assert jsearch_jobs[0]["posted_at"] == datetime(2026, 12, 1, 11, 0, 0)


@pytest.mark.asyncio
async def test_job_service_sync_and_search_india_only():
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    session_maker = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
    fake_collected = [
        {
            "company": "Zomato",
            "domain": "zomato.com",
            "source_name": "Naukri",
            "source_type": "API",
            "title": "Backend Engineer",
            "location": "Gurugram, India",
            "is_remote": False,
            "salary_min": 2000000,
            "salary_max": 3000000,
            "source_url": "https://www.naukri.com/zomato-backend",
            "description": "Python FastAPI PostgreSQL",
            "posted_at": datetime(2026, 12, 1, 12, 0, 0),
        },
        {
            "company": "ForeignCo",
            "domain": "foreign.com",
            "source_name": "Remote",
            "source_type": "API",
            "title": "US Backend",
            "location": "New York, USA",
            "is_remote": False,
            "source_url": "https://foreign.com/jobs/1",
            "description": "US only",
            "posted_at": datetime(2026, 12, 1, 12, 0, 0),
        },
    ]

    async with session_maker() as db:
        user = User(email="candidate@example.com", password_hash="hashed")
        db.add(user)
        await db.commit()
        await db.refresh(user)

        with patch(
            "app.modules.jobs.service.collect_all_usa_jobs",
            new=AsyncMock(return_value=fake_collected),
        ):
            # India job must be rejected, only USA job inserted (even if country="in" is passed)
            inserted = await JobService.sync_external_sources(db, query="Backend", country="in")
            assert inserted == 1

            # Running again deduplicates
            inserted_again = await JobService.sync_external_sources(db, query="Backend", country="us")
            assert inserted_again == 0

        jobs = await JobService.search_jobs(db, user=user, query="ForeignCo")
        assert len(jobs) == 1
        assert jobs[0]["location"] == "New York, USA"
        assert jobs[0]["posted_at"] == "2026-12-01T12:00:00"
        india_jobs = await JobService.search_jobs(db, user=user, query="Zomato", country="in")
        assert len(india_jobs) == 0

    await engine.dispose()


def test_matches_target_roles_filtering():
    roles = "Software Engineer, AI / ML Engineer"
    assert matches_target_roles("Software Engineer, Full-Stack", "", roles) is True
    assert matches_target_roles("Machine Learning & Backend Engineer", "", roles) is True
    assert matches_target_roles("Full-Stack AI Engineer", "", roles) is True
    assert matches_target_roles("Account Executive, Enterprise (Bengaluru, India)", "", roles) is False
    assert matches_target_roles("Accounts Payable Analyst", "", roles) is False
    assert matches_target_roles("Assistant Manager HR : HRBP", "", roles) is False


@pytest.mark.asyncio
async def test_tracker_create_applied_and_move_status():
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    session_maker = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
    async with session_maker() as db:
        user = User(email="manasi@example.in", password_hash="hashed")
        db.add(user)
        await db.commit()
        await db.refresh(user)

        # Seed jobs are disabled in Job360 USA; add two USA jobs directly for tracker verification
        await JobService.ensure_seed_jobs(db)
        assert len(await JobService.search_jobs(db, user=user)) == 0
        now_dt = datetime.utcnow()
        db.add_all([
            Job(
                title="Senior Backend Engineer",
                company_name="Acme US",
                description="FastAPI Python USA",
                location="Austin, TX, USA",
                source_url="https://acme.example.com/jobs/1",
                source_platform="Greenhouse ATS",
                deduplication_hash="trackhash11111111111111111111111",
                status="ACTIVE",
                posted_at=now_dt,
                synced_at=now_dt,
            ),
            Job(
                title="Full-Stack Engineer",
                company_name="Beta US",
                description="Next.js TypeScript USA",
                location="Seattle, WA, USA",
                source_url="https://beta.example.com/jobs/2",
                source_platform="Ashby ATS",
                deduplication_hash="trackhash22222222222222222222222",
                status="ACTIVE",
                posted_at=now_dt - timedelta(hours=1),
                synced_at=now_dt,
            ),
        ])
        await db.commit()
        jobs = await JobService.search_jobs(db, user=user)
        target_job_id = jobs[0]["job_id"]

        created = await TrackerService.create_application(db, user, target_job_id, "APPLIED", "Applied on portal")
        assert created["status"] == "APPLIED"

        kanban = await TrackerService.get_kanban(db, user)
        assert len(kanban["APPLIED"]) == 1
        assert kanban["APPLIED"][0]["job_id"] == target_job_id

        await TrackerService.update_status(db, user, created["app_id"], new_status="ARCHIVE")
        kanban_after = await TrackerService.get_kanban(db, user)
        assert len(kanban_after["APPLIED"]) == 0
        assert len(kanban_after["ARCHIVE"]) == 1

        await TrackerService.update_status(db, user, created["app_id"], new_status="OFFER_RECEIVED")
        kanban_offer = await TrackerService.get_kanban(db, user)
        assert len(kanban_offer["OFFERED"]) == 1

        second_job_id = jobs[1]["job_id"]
        viewed = await TrackerService.create_application(db, user, second_job_id, "VIEWED", "Visited portal")
        assert viewed["status"] == "VIEWED"
        kanban_viewed = await TrackerService.get_kanban(db, user)
        assert len(kanban_viewed["VIEWED"]) == 1
        assert len(kanban_viewed["WISHLIST"]) == 0

        wishlisted = await TrackerService.update_status(db, user, viewed["app_id"], new_status="WISHLISTED")
        assert wishlisted["status"] == "WISHLIST"
        kanban_wish = await TrackerService.get_kanban(db, user)
        assert len(kanban_wish["WISHLIST"]) == 1
        assert len(kanban_wish["VIEWED"]) == 0

        # Choosing "No" in confirmation popup moves even a previously applied/offered job to VIEWED
        await TrackerService.update_status(db, user, viewed["app_id"], new_status="APPLIED")
        moved_to_viewed = await TrackerService.create_application(db, user, second_job_id, "VIEWED", "Viewed on portal")
        assert moved_to_viewed["status"] == "VIEWED"
        kanban_after_no = await TrackerService.get_kanban(db, user)
        assert len(kanban_after_no["VIEWED"]) == 1
        assert kanban_after_no["VIEWED"][0]["job_id"] == second_job_id

    await engine.dispose()


@pytest.mark.asyncio
async def test_pagination_auto_expiry_and_throttled_sync():
    from app.modules.jobs.service import _RECENT_SYNC_CACHE

    _RECENT_SYNC_CACHE.clear()
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    session_maker = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
    async with session_maker() as db:
        user = User(email="scale@example.in", password_hash="hashed")
        db.add(user)
        await db.commit()
        await db.refresh(user)

        # Seed jobs disabled in USA app; add 6 fresh USA jobs + 1 stale (>90d) job
        now_dt = datetime.utcnow()
        for idx in range(6):
            db.add(
                Job(
                    title=f"Software Engineer {idx + 1}",
                    company_name=f"USCorp{idx + 1}",
                    description="Python FastAPI React",
                    location="Austin, TX, USA",
                    source_url=f"https://example.com/us/{idx + 1}",
                    source_platform="Greenhouse ATS",
                    deduplication_hash=f"freshhash{idx:023d}",
                    status="ACTIVE",
                    posted_at=now_dt - timedelta(hours=idx),
                    synced_at=now_dt,
                )
            )
        # Add an old stale job (>90 days)
        db.add(
            Job(
                title="Legacy Java Developer",
                company_name="OldCorp",
                description="Java",
                location="Dallas, TX, USA",
                source_url="https://example.com/old",
                source_platform="Greenhouse ATS",
                deduplication_hash="oldhash123456789012345678901234",
                status="ACTIVE",
                posted_at=now_dt - timedelta(days=100),
                synced_at=now_dt - timedelta(days=100),
            )
        )
        await db.commit()

        closed = await JobService.expire_stale_jobs(db, days=90)
        assert closed == 1

        page1 = await JobService.search_jobs_paginated(
            db, user=user, page=1, page_size=4, auto_sync_if_low=False
        )
        page2 = await JobService.search_jobs_paginated(
            db, user=user, page=2, page_size=4, auto_sync_if_low=False
        )

        assert page1["total"] == 6
        assert page1["total_pages"] == 2
        assert len(page1["jobs"]) == 4
        assert len(page2["jobs"]) == 2
        assert page1["jobs"][0]["job_id"] != page2["jobs"][0]["job_id"]

        # Test throttled on-demand sync cooldown
        with patch(
            "app.modules.jobs.service.JobService.sync_external_sources",
            new=AsyncMock(return_value=1),
        ) as mocked_sync:
            first_call = await JobService._maybe_sync_on_demand(db, "Rust Developer")
            second_call = await JobService._maybe_sync_on_demand(db, "Rust Developer")
            assert first_call == 1
            assert second_call == 0
            assert mocked_sync.await_count == 1

    await engine.dispose()


def test_is_usa_job_filters_strictly():
    from app.modules.jobs.aggregators import is_usa_job

    assert is_usa_job("San Francisco, CA") is True
    assert is_usa_job("Herndon, VA") is True
    assert is_usa_job("Washington DC") is True
    assert is_usa_job("Times Square, King County, USA") is True
    assert is_usa_job("Indianapolis, IN, USA") is True
    assert is_usa_job("Remote, Canada; Remote, India; Remote, United States") is True
    assert is_usa_job("Remote (US Only)") is True
    assert is_usa_job("Seattle, WA", country="US") is True

    assert is_usa_job("Bengaluru, India") is False
    assert is_usa_job("London, United Kingdom") is False
    assert is_usa_job("Toronto, Canada") is False
    assert is_usa_job("Toronto, CA", country="CA") is False
    assert is_usa_job("Berlin, Germany") is False
    assert is_usa_job("Remote") is False
    assert is_usa_job("") is False


@pytest.mark.asyncio
async def test_usa_fetchers_sync_and_country_search():
    from app.modules.jobs.aggregators import fetch_adzuna_usa, fetch_jooble_usa

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if "adzuna.com/v1/api/jobs/us/search/1" in url:
            return httpx.Response(
                200,
                json={
                    "results": [
                        {
                            "id": "adz-1",
                            "title": "Senior Python Engineer",
                            "description": "FastAPI in Austin",
                            "created": "2026-12-01T10:00:00Z",
                            "redirect_url": "https://www.adzuna.com/land/ad/1",
                            "salary_min": 140000,
                            "salary_max": 180000,
                            "company": {"display_name": "Acme US"},
                            "location": {"display_name": "Austin, Travis County"},
                        }
                    ]
                },
            )
        if "jooble.org" in url:
            if b'"page": 1' not in request.content and b'"page":1' not in request.content:
                return httpx.Response(200, json={"jobs": [], "totalCount": 1})
            return httpx.Response(
                200,
                json={
                    "totalCount": 2,
                    "jobs": [
                        {
                            "id": "jbl-1",
                            "title": "Full Stack Developer",
                            "company": "OpenUS Corp",
                            "location": "Herndon, VA",
                            "snippet": "React & Python",
                            "updated": "2026-12-01T11:00:00Z",
                            "link": "https://jooble.org/jdp/1",
                            "source": "myworkdayjobs.com",
                        },
                        {
                            "id": "jbl-2",
                            "title": "UK Engineer",
                            "company": "London Co",
                            "location": "London, United Kingdom",
                            "snippet": "UK role",
                            "updated": "2026-12-01T11:00:00Z",
                            "link": "https://jooble.org/jdp/2",
                            "source": "example.co.uk",
                        },
                    ],
                },
            )
        return httpx.Response(200, json={"results": [], "jobs": []})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        adz = await fetch_adzuna_usa(client, "Python", "id", "key", max_pages=1)
        jbl = await fetch_jooble_usa(client, "Full Stack", "key", max_pages=1)

    assert len(adz) == 1
    assert adz[0]["location"] == "Austin, Travis County, USA"
    assert adz[0]["source_name"] == "Adzuna USA"

    assert len(jbl) == 1
    assert jbl[0]["location"] == "Herndon, VA, USA"
    assert jbl[0]["source_name"] == "myworkdayjobs.com"

    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    session_maker = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)

    async with session_maker() as db:
        user = User(email="us_cand@example.com", password_hash="hashed")
        db.add(user)
        await db.commit()
        await db.refresh(user)

        with patch(
            "app.modules.jobs.service.collect_all_usa_jobs",
            new=AsyncMock(return_value=adz + jbl),
        ):
            inserted = await JobService.sync_external_sources(db, query="Python", country="us")
            assert inserted == 2
            dup = await JobService.sync_external_sources(db, query="Python", country="us")
            assert dup == 0

        us_res = await JobService.search_jobs_paginated(
            db, user=user, country="us", match_roles=False, auto_sync_if_low=False
        )
        in_res = await JobService.search_jobs_paginated(
            db, user=user, country="in", match_roles=False, auto_sync_if_low=False
        )
        assert us_res["total"] == 2
        assert all("USA" in j["location"] for j in us_res["jobs"])
        # Job360 USA forces USA-only even if country="in" is requested
        assert in_res["country"] == "us"
        assert in_res["total"] == 2
        assert all("USA" in j["location"] for j in in_res["jobs"])

    await engine.dispose()


@pytest.mark.asyncio
async def test_jsearch_usa_normalization_retry_remote_and_cross_provider_dedup():
    from app.modules.jobs.aggregators import (
        JSEARCH_NON_TECHNICAL_QUERIES,
        JSEARCH_TECHNICAL_QUERIES,
        fetch_jsearch_usa,
        is_usa_job,
    )

    assert len(JSEARCH_TECHNICAL_QUERIES) == 12
    assert len(JSEARCH_NON_TECHNICAL_QUERIES) == 12
    assert is_usa_job("Remote", country="US", is_remote=True) is True
    assert is_usa_job("Remote", title="Python Engineer (US Only)", is_remote=True) is True
    assert is_usa_job("Remote", country="IN", is_remote=True) is False
    assert is_usa_job("London, United Kingdom", country="GB", is_remote=False) is False

    attempts = {"count": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        assert "/search-v2" in str(request.url)
        assert request.url.params["country"] == "us"
        assert request.url.params["num_pages"] == "2"
        attempts["count"] += 1
        if attempts["count"] == 1:
            return httpx.Response(429, headers={"Retry-After": "0"}, text="Too many requests")
        return httpx.Response(
            200,
            headers={"x-ratelimit-requests-remaining": "180"},
            json={
                "status": "OK",
                "data": [
                    {
                        "job_id": "js-1",
                        "job_title": "  <b>Senior Python   Engineer</b> ",
                        "employer_name": "  Acme Corp  ",
                        "job_publisher": "LinkedIn",
                        "job_city": "San Francisco",
                        "job_state": "CA",
                        "job_country": "US",
                        "job_is_remote": False,
                        "job_min_salary": 60,
                        "job_max_salary": 80,
                        "job_salary_period": "HOUR",
                        "job_apply_link": "https://www.linkedin.com/jobs/view/123",
                        "job_description": "<p>Python FastAPI</p>",
                        "job_posted_at_datetime_utc": "2026-12-20T10:00:00Z",
                    },
                    {
                        "job_id": "js-2",
                        "job_title": "Remote HR Specialist",
                        "employer_name": "PeopleFirst Inc",
                        "job_publisher": "Indeed",
                        "job_city": "",
                        "job_state": "",
                        "job_country": "US",
                        "job_is_remote": True,
                        "job_apply_link": "https://www.indeed.com/viewjob?jk=abc",
                        "job_description": "Remote US HR role",
                        "job_posted_at_datetime_utc": "2026-12-21T10:00:00Z",
                    },
                    {
                        "job_id": "js-3",
                        "job_title": "Mumbai Developer",
                        "employer_name": "IndiaCo",
                        "job_publisher": "Naukri",
                        "job_city": "Mumbai",
                        "job_state": "MH",
                        "job_country": "IN",
                        "job_apply_link": "https://www.naukri.com/job/1",
                        "job_description": "India only",
                    },
                ],
            },
        )

    stats = {}
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        items = await fetch_jsearch_usa(
            client,
            "Python Developer",
            "dummy_test_key",
            num_pages=2,
            max_retries=2,
            stats=stats,
            category="Python",
        )

    assert attempts["count"] == 2
    assert stats["rate_limit_errors"] == 1
    assert stats["ratelimit_remaining"] == 180
    assert stats["skipped_non_usa"] == 1
    assert len(items) == 2
    assert items[0]["title"] == "Senior Python Engineer"
    assert items[0]["company"] == "Acme Corp"
    assert items[0]["location"] == "San Francisco, CA, USA"
    assert items[0]["salary_min"] == 60 * 2080
    assert items[0]["salary_max"] == 80 * 2080
    assert items[1]["location"] == "Remote, USA"
    assert items[1]["is_remote"] is True

    # Cross-provider deduplication: same job already saved from Adzuna/Jooble (with slight loc format diff)
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    sm = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
    async with sm() as db:
        first_ins = await JobService.persist_job_items(
            db,
            [
                {
                    "company": "Acme Corp",
                    "title": "Senior Python Engineer",
                    "location": "San Francisco, CA, United States",
                    "source_name": "Adzuna USA",
                    "source_type": "API",
                    "source_url": "https://www.adzuna.com/land/ad/999",
                    "description": "Python role",
                }
            ],
            country_code="us",
        )
        assert first_ins == 1
        dedup_stats = {}
        second_ins = await JobService.persist_job_items(db, items, country_code="us", stats=dedup_stats)
        assert second_ins == 1  # only Remote HR Specialist is new
        assert dedup_stats["duplicates_skipped"] == 1
    await engine.dispose()

    # Quota exhaustion stops immediately without retrying
    def quota_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(429, text='{"message":"You have exceeded the MONTHLY quota for Requests"}')

    q_stats = {}
    async with httpx.AsyncClient(transport=httpx.MockTransport(quota_handler)) as client:
        q_items = await fetch_jsearch_usa(client, "Cloud", "dummy_key", stats=q_stats)
    assert q_items == []
    assert q_stats["quota_exhausted"] is True
    assert q_stats["requests_made"] == 1


@pytest.mark.asyncio
async def test_jooble_usa_state_salary_pagination_dedup_and_quota():
    import json
    from unittest.mock import patch as mock_patch
    from app.modules.jobs.aggregators import (
        JOOBLE_USA_CATEGORY_QUERIES,
        JOOBLE_USA_LOCATIONS,
        _parse_jooble_salary,
        collect_jooble_usa_jobs,
        fetch_jooble_usa,
        is_usa_job,
    )

    assert len(JOOBLE_USA_CATEGORY_QUERIES) >= 10
    assert "United States" in JOOBLE_USA_LOCATIONS
    assert "New York, NY" in JOOBLE_USA_LOCATIONS

    # US state names & strict rejection
    assert is_usa_job("Texas") is True
    assert is_usa_job("California") is True
    assert is_usa_job("Remote", title="Python Engineer", description="Must reside in United States", is_remote=True) is True
    assert is_usa_job("London, Ontario") is False
    assert is_usa_job("Bengaluru, India") is False
    assert is_usa_job("Remote") is False

    # Salary parsing
    assert _parse_jooble_salary("$255k - $405k") == (255000.0, 405000.0)
    assert _parse_jooble_salary("$122.43k - $224.5k") == (122430.0, 224500.0)
    assert _parse_jooble_salary("$45 - $60 per hour") == (45 * 2080.0, 60 * 2080.0)
    assert _parse_jooble_salary("Up to $180k") == (None, 180000.0)
    assert _parse_jooble_salary("£50k - £70k") == (None, None)

    # Multi-page fetch with normalization, US filtering, and dedup
    seen_payloads = []

    def paged_handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        seen_payloads.append(body)
        if body["page"] == 1:
            return httpx.Response(
                200,
                json={
                    "totalCount": 3,
                    "jobs": [
                        {
                            "id": "101",
                            "title": "  <b>AI Engineer</b> ",
                            "company": " OpenAI  ",
                            "location": "Texas",
                            "salary": "$200k - $300k",
                            "snippet": "<p>Build LLM agents</p>",
                            "source": "jobsbylevel.com",
                            "link": "https://jooble.org/jdp/101?ref=a",
                            "updated": "2026-12-20T10:00:00Z",
                        },
                        {
                            "id": "102",
                            "title": "UK Backend Dev",
                            "company": "UKCo",
                            "location": "London, United Kingdom",
                            "snippet": "UK role",
                            "source": "uk.example",
                            "link": "https://jooble.org/jdp/102",
                        },
                    ],
                },
            )
        if body["page"] == 2:
            return httpx.Response(
                200,
                json={
                    "totalCount": 3,
                    "jobs": [
                        {
                            "id": "101",  # duplicate across pages
                            "title": "AI Engineer",
                            "company": "OpenAI",
                            "location": "Texas",
                            "snippet": "Dup",
                            "source": "jobsbylevel.com",
                            "link": "https://jooble.org/jdp/101?ref=b",
                        },
                        {
                            "id": "103",
                            "title": "Remote Cloud Engineer",
                            "company": "CloudInc",
                            "location": "Remote",
                            "snippet": "Remote position open to United States candidates",
                            "source": "boards.greenhouse.io",
                            "link": "https://jooble.org/jdp/103",
                        },
                    ],
                },
            )
        return httpx.Response(200, json={"totalCount": 3, "jobs": []})

    stats = {}
    async with httpx.AsyncClient(transport=httpx.MockTransport(paged_handler)) as client:
        items = await fetch_jooble_usa(
            client,
            "AI Engineer",
            "secret_jooble_key_123",
            max_pages=3,
            location="Texas",
            results_per_page=2,
            request_delay=0.0,
            stats=stats,
        )

    assert len(seen_payloads) == 2
    assert seen_payloads[0]["location"] == "Texas"
    assert len(items) == 2
    assert items[0]["title"] == "AI Engineer"
    assert items[0]["company"] == "OpenAI"
    assert items[0]["location"] == "Texas, USA"
    assert items[0]["salary_min"] == 200000.0
    assert items[0]["salary_max"] == 300000.0
    assert items[1]["location"] == "Remote, USA"
    assert items[1]["is_remote"] is True
    assert stats["skipped_non_usa"] == 1
    assert stats["skipped_duplicates"] == 1
    assert stats["raw_fetched"] == 4

    # Daily quota 429 stops immediately without retrying
    quota_calls = {"n": 0}

    def quota_handler(request: httpx.Request) -> httpx.Response:
        quota_calls["n"] += 1
        return httpx.Response(
            429,
            headers={"retry-after": "59976"},
            text='{"errorCode":5,"statusCode":429,"message":"Daily request limit exceeded"}',
        )

    q_stats = {}
    async with httpx.AsyncClient(transport=httpx.MockTransport(quota_handler)) as client:
        q_items = await fetch_jooble_usa(
            client, "Data Scientist", "secret_jooble_key_123", max_pages=3, request_delay=0.0, stats=q_stats
        )
    assert q_items == []
    assert quota_calls["n"] == 1
    assert q_stats["quota_exhausted"] is True
    assert q_stats["retry_after_seconds"] == 59976

    # Batch collector respects max_requests budget and deduplicates across queries
    with mock_patch(
        "app.modules.jobs.aggregators.fetch_jooble_usa",
        new=AsyncMock(return_value=[items[0]]),
    ) as mocked_fetch:
        batch_stats = {}
        batch = await collect_jooble_usa_jobs(
            api_key="dummy",
            queries=[("AI", "AI Engineer"), ("ML", "ML Engineer")],
            locations=["United States"],
            max_pages_per_query=1,
            request_delay=0.0,
            max_requests=2,
            stats=batch_stats,
        )
    assert len(batch) == 1
    assert mocked_fetch.await_count == 2
    assert batch_stats["query_results"][1]["skipped_duplicates"] == 1

    # skip_keys prevents re-fetching previously completed query/location pairs
    with mock_patch(
        "app.modules.jobs.aggregators.fetch_jooble_usa",
        new=AsyncMock(return_value=[items[0]]),
    ) as mocked_skip_fetch:
        skip_stats = {}
        skip_batch = await collect_jooble_usa_jobs(
            api_key="dummy",
            queries=[("AI", "AI Engineer"), ("ML", "ML Engineer")],
            locations=["United States"],
            max_pages_per_query=1,
            request_delay=0.0,
            max_requests=2,
            stats=skip_stats,
            skip_keys={"ai engineer|united states"},
        )
    assert len(skip_batch) == 1
    assert mocked_skip_fetch.await_count == 1
    assert skip_stats["skipped_checkpoint"] == 1

    # Full sync plan includes all 21 categories x 17 locations
    from sync_jooble_usa import build_jooble_plan

    full_plan_p1 = build_jooble_plan(max_pages=1)
    assert len(full_plan_p1) == len(JOOBLE_USA_CATEGORY_QUERIES) * len(JOOBLE_USA_LOCATIONS)
    assert {t["category"] for t in full_plan_p1} == {c for c, _ in JOOBLE_USA_CATEGORY_QUERIES}
    assert {t["location"] for t in full_plan_p1} == set(JOOBLE_USA_LOCATIONS)
    assert full_plan_p1[0]["location"] == "United States"
    assert len(build_jooble_plan(max_pages=2)) == len(full_plan_p1) * 2
