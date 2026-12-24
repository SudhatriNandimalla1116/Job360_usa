"""Unit & integration tests for Job360 USA Expansion Phase 1."""
from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.core.database import Base
from app.modules.jobs.aggregators import (
    LEVER_USA_BOARDS,
    _parse_retry_after_seconds,
    fetch_ashby_usa,
    fetch_greenhouse_usa,
    fetch_lever_usa,
    fetch_workday_usa,
)
from app.modules.jobs.models import Job
from app.modules.jobs.usa_sync_service import (
    UsaJobScheduler,
    _soft_city_key,
    is_sticky_closure,
    upsert_usa_jobs,
)


def _recent_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _mock_response(status_code: int, json_data=None, headers=None) -> httpx.Response:
    req = httpx.Request("GET", "https://example.test")
    return httpx.Response(status_code=status_code, json=json_data, headers=headers or {}, request=req)


def test_lever_dead_boards_pruned():
    dead_boards = {
        "netflix", "plaid", "atlassian", "nuro", "color", "hingehealth", "maven",
        "oscar", "clover", "branch", "tempus", "gong", "mixpanel", "retool",
        "zapier", "vanta", "drata", "sentinelone", "huntress", "turo",
        "eventbrite", "yelp", "etsy", "wayfair", "chewy", "shipt",
    }
    assert dead_boards.isdisjoint(set(LEVER_USA_BOARDS))
    assert "palantir" in LEVER_USA_BOARDS
    assert "zoox" in LEVER_USA_BOARDS


@pytest.mark.asyncio
async def test_greenhouse_unlimited_and_complete_boards():
    jobs_payload = [
        {
            "id": 1000 + i,
            "title": f"Software Engineer {i}",
            "location": {"name": "San Francisco, CA"},
            "absolute_url": f"https://boards.greenhouse.io/acme/jobs/{1000 + i}",
            "content": "Build scalable services in California, USA.",
            "updated_at": _recent_iso(),
        }
        for i in range(45)
    ]
    client = AsyncMock(spec=httpx.AsyncClient)
    client.get = AsyncMock(return_value=_mock_response(200, {"jobs": jobs_payload}))

    stats_full = {}
    items_full = await fetch_greenhouse_usa(client, boards=("acme",), max_per_board=None, stats=stats_full)
    assert len(items_full) == 45
    assert "boards.greenhouse.io/acme/" in stats_full["complete_boards"]
    assert "job-boards.greenhouse.io/acme/" in stats_full["complete_boards"]
    assert items_full[0]["provider_job_id"] == "gh:1000"

    # Capped fetch MUST NOT be marked complete
    stats_cap = {}
    items_cap = await fetch_greenhouse_usa(client, boards=("acme",), max_per_board=10, stats=stats_cap)
    assert len(items_cap) == 10
    assert stats_cap["complete_boards"] == []

    # HTTP 500 failure MUST NOT be marked complete
    client.get = AsyncMock(return_value=_mock_response(500, {"error": "down"}))
    stats_err = {}
    items_err = await fetch_greenhouse_usa(client, boards=("acme",), max_per_board=None, stats=stats_err)
    assert items_err == []
    assert stats_err["complete_boards"] == []
    assert stats_err["boards_failed"] == 1


@pytest.mark.asyncio
async def test_ashby_unlimited_and_complete_boards():
    jobs_payload = [
        {
            "id": f"ashby-uuid-{i:04d}",
            "title": f"ML Engineer {i}",
            "location": "New York, NY",
            "secondaryLocations": [],
            "address": {"postalAddress": {"addressCountry": "United States"}},
            "isListed": True,
            "isRemote": False,
            "jobUrl": f"https://jobs.ashbyhq.com/acmecorp/ashby-uuid-{i:04d}",
            "descriptionPlain": "Develop ML pipelines in New York, USA.",
            "publishedAt": _recent_iso(),
        }
        for i in range(42)
    ]
    client = AsyncMock(spec=httpx.AsyncClient)
    client.get = AsyncMock(return_value=_mock_response(200, {"jobs": jobs_payload}))

    stats = {}
    items = await fetch_ashby_usa(client, boards=("acmecorp",), max_per_board=None, stats=stats)
    assert len(items) == 42
    assert stats["complete_boards"] == ["jobs.ashbyhq.com/acmecorp/"]
    assert items[0]["provider_job_id"] == "ab:ashby-uuid-0000"

    stats_cap = {}
    items_cap = await fetch_ashby_usa(client, boards=("acmecorp",), max_per_board=5, stats=stats_cap)
    assert len(items_cap) == 5
    assert stats_cap["complete_boards"] == []


@pytest.mark.asyncio
async def test_lever_pagination_and_partial_failure_safety():
    def _make_posting(idx: int):
        return {
            "id": f"00000000-0000-0000-0000-{idx:012d}",
            "text": f"Backend Engineer {idx}",
            "categories": {"location": "Austin, TX", "allLocations": ["Austin, TX"]},
            "country": "US",
            "hostedUrl": f"https://jobs.lever.co/testco/00000000-0000-0000-0000-{idx:012d}",
            "descriptionPlain": "Austin Texas USA role.",
            "createdAt": int(datetime.now(timezone.utc).timestamp() * 1000),
        }

    page1 = [_make_posting(i) for i in range(100)]
    page2 = [_make_posting(100 + i) for i in range(15)]

    client = AsyncMock(spec=httpx.AsyncClient)
    client.get = AsyncMock(side_effect=[_mock_response(200, page1), _mock_response(200, page2)])
    stats = {}
    items = await fetch_lever_usa(client, boards=("testco",), max_per_board=None, stats=stats)
    assert len(items) == 115
    assert stats["requests_made"] == 2
    assert stats["complete_boards"] == ["jobs.lever.co/testco/"]

    # Mid-pagination HTTP 500 -> complete_boards MUST stay empty
    client.get = AsyncMock(side_effect=[_mock_response(200, page1), _mock_response(500, {"error": "boom"})])
    stats_partial = {}
    items_partial = await fetch_lever_usa(client, boards=("testco",), max_per_board=None, stats=stats_partial)
    assert len(items_partial) == 100
    assert stats_partial["complete_boards"] == []
    assert stats_partial["api_failures"] == 1


@pytest.mark.asyncio
async def test_workday_deep_pagination_known_total_and_429_safety():
    # Page 0 includes total=25; page 1 omits total (0) -> known_total still confirms completion
    p0 = {
        "total": 25,
        "jobPostings": [
            {
                "title": f"Cloud Engineer {i}",
                "externalPath": f"/job/Austin-TX/Cloud-Engineer-{i}_R{i:04d}",
                "locationsText": "Austin, TX",
                "postedOn": "Posted Today",
                "bulletFields": [f"R{i:04d}"],
            }
            for i in range(20)
        ],
    }
    p1 = {
        "total": 0,
        "jobPostings": [
            {
                "title": f"Cloud Engineer {20 + i}",
                "externalPath": f"/job/Austin-TX/Cloud-Engineer-{20 + i}_R{20 + i:04d}",
                "locationsText": "Austin, TX",
                "postedOn": "Posted Today",
                "bulletFields": [f"R{20 + i:04d}"],
            }
            for i in range(5)
        ],
    }
    client = AsyncMock(spec=httpx.AsyncClient)
    client.post = AsyncMock(side_effect=[_mock_response(200, p0), _mock_response(200, p1)])
    stats = {}
    items = await fetch_workday_usa(
        client,
        boards=(("TestCorp", "testcorp.wd12.myworkdayjobs.com", "testcorp", "Careers"),),
        max_pages_per_board=10,
        page_size=20,
        request_delay=0.0,
        stats=stats,
    )
    assert len(items) == 25
    assert stats["complete_boards"] == ["testcorp.wd12.myworkdayjobs.com/careers/job/"]

    # Persistent HTTP 429 must NEVER add board to complete_boards
    client.post = AsyncMock(
        return_value=_mock_response(429, {"error": "rate limit"}, headers={"retry-after": "60"})
    )
    stats_429 = {}
    items_429 = await fetch_workday_usa(
        client,
        boards=(("RateLimitedCo", "rl.wd1.myworkdayjobs.com", "rl", "External"),),
        max_pages_per_board=5,
        page_size=20,
        request_delay=0.0,
        stats=stats_429,
    )
    assert items_429 == []
    assert stats_429["rate_limit_errors"] >= 1
    assert stats_429["complete_boards"] == []


def test_soft_city_key_multiword_safety():
    assert _soft_city_key("Acme", "Software Engineer", "Austin, TX, USA") == _soft_city_key(
        "Acme", "Software Engineer", "Austin, Travis County, USA"
    )
    assert _soft_city_key("Acme", "Software Engineer", "San Francisco, CA") != _soft_city_key(
        "Acme", "Software Engineer", "San Jose, CA"
    )
    assert _soft_city_key("Acme", "Software Engineer", "New York, NY") != _soft_city_key(
        "Acme", "Software Engineer", "New Orleans, LA"
    )
    assert _soft_city_key("Acme", "Software Engineer", "Remote, USA") is None


@pytest.mark.asyncio
async def test_soft_city_dedup_respects_state_conflict_and_same_provider_reqs():
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    sm = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)

    async with sm() as db:
        gh_items = [
            {
                "company": "Acme",
                "source_name": "Greenhouse ATS",
                "source_type": "FEED",
                "provider_job_id": "gh:101",
                "title": "Data Engineer",
                "location": "Austin, TX, USA",
                "source_url": "https://boards.greenhouse.io/acme/jobs/101",
                "description": "Data pipelines in Austin, TX, USA.",
                "posted_at": datetime(2026, 12, 15, 0, 0, 0),
            },
            {
                "company": "Acme",
                "source_name": "Greenhouse ATS",
                "source_type": "FEED",
                "provider_job_id": "gh:102",
                "title": "Data Engineer",
                "location": "Austin, Travis County, TX, USA",
                "source_url": "https://boards.greenhouse.io/acme/jobs/102",
                "description": "Separate requisition in Austin, TX, USA.",
                "posted_at": datetime(2026, 12, 15, 0, 0, 0),
            },
            {
                "company": "Acme",
                "source_name": "Greenhouse ATS",
                "source_type": "FEED",
                "provider_job_id": "gh:201",
                "title": "Platform Engineer",
                "location": "Portland, OR, USA",
                "source_url": "https://boards.greenhouse.io/acme/jobs/201",
                "description": "Portland Oregon role.",
                "posted_at": datetime(2026, 12, 15, 0, 0, 0),
            },
        ]
        r1 = await upsert_usa_jobs(db, gh_items, provider_key="greenhouse")
        assert r1["inserted"] == 3  # distinct same-provider requisitions preserved

        # Cross-provider county variant MUST deduplicate into existing Austin job
        az_dup = {
            "company": "Acme",
            "source_name": "Adzuna USA",
            "source_type": "API",
            "provider_job_id": "az:9991",
            "title": "Data Engineer",
            "location": "Austin, Travis County, USA",
            "source_url": "https://www.adzuna.com/land/ad/9991",
            "description": "Data pipelines in Austin, TX, USA.",
        }
        # Cross-provider conflicting state MUST NOT deduplicate (Portland ME != Portland OR)
        az_diff_state = {
            "company": "Acme",
            "source_name": "Adzuna USA",
            "source_type": "API",
            "provider_job_id": "az:9992",
            "title": "Platform Engineer",
            "location": "Portland, ME, USA",
            "source_url": "https://www.adzuna.com/land/ad/9992",
            "description": "Portland Maine role.",
        }
        r2 = await upsert_usa_jobs(db, [az_dup, az_diff_state], provider_key="adzuna")
        assert r2["inserted"] == 1  # only Portland, ME inserted

    await engine.dispose()


@pytest.mark.asyncio
async def test_scheduler_passes_complete_boards_for_two_sweep_closure():
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    sm = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)

    job_a = {
        "company": "Stripe",
        "source_name": "Greenhouse ATS",
        "source_type": "FEED",
        "provider_job_id": "gh:1",
        "title": "Backend Engineer",
        "location": "San Francisco, CA, USA",
        "source_url": "https://boards.greenhouse.io/stripe/jobs/1",
        "description": "Stripe backend role in San Francisco, CA.",
        "posted_at": datetime(2026, 12, 15, 0, 0, 0),
    }
    job_b = {
        **job_a,
        "provider_job_id": "gh:2",
        "title": "Frontend Engineer",
        "source_url": "https://boards.greenhouse.io/stripe/jobs/2",
    }

    sched = UsaJobScheduler()
    # Initial insert of both jobs
    with patch.object(
        sched,
        "_fetch_provider",
        new=AsyncMock(return_value=([job_a, job_b], {"complete_boards": ["boards.greenhouse.io/stripe/"], "requests_made": 1, "raw_fetched": 2})),
    ):
        r0 = await sched.run_provider_sync("greenhouse", trigger="MANUAL", session_factory=sm)
        assert r0["inserted"] == 2
        assert r0["closed"] == 0

    # Partial/failed sweep WITHOUT complete_boards -> MUST NOT increment missing_checks or close job_b
    with patch.object(
        sched,
        "_fetch_provider",
        new=AsyncMock(return_value=([job_a], {"complete_boards": [], "requests_made": 1, "raw_fetched": 1, "api_failures": 1})),
    ):
        r_partial = await sched.run_provider_sync("greenhouse", trigger="MANUAL", session_factory=sm)
        assert r_partial["closed"] == 0
    async with sm() as db:
        jb = (await db.execute(select(Job).where(Job.provider_job_id == "gh:2"))).scalar_one()
        assert jb.missing_checks == 0
        assert jb.status == "ACTIVE"

    # Complete sweep 1 missing job_b -> missing_checks == 1, still ACTIVE
    with patch.object(
        sched,
        "_fetch_provider",
        new=AsyncMock(return_value=([job_a], {"complete_boards": ["boards.greenhouse.io/stripe/"], "requests_made": 1, "raw_fetched": 1})),
    ):
        r1 = await sched.run_provider_sync("greenhouse", trigger="MANUAL", session_factory=sm)
        assert r1["closed"] == 0
    async with sm() as db:
        jb = (await db.execute(select(Job).where(Job.provider_job_id == "gh:2"))).scalar_one()
        assert jb.missing_checks == 1
        assert jb.status == "ACTIVE"

    # Complete sweep 2 missing job_b -> closed == 1, status == CLOSED
    with patch.object(
        sched,
        "_fetch_provider",
        new=AsyncMock(return_value=([job_a], {"complete_boards": ["boards.greenhouse.io/stripe/"], "requests_made": 1, "raw_fetched": 1})),
    ):
        r2 = await sched.run_provider_sync("greenhouse", trigger="MANUAL", session_factory=sm)
        assert r2["closed"] == 1
    async with sm() as db:
        jb = (await db.execute(select(Job).where(Job.provider_job_id == "gh:2"))).scalar_one()
        assert jb.status == "CLOSED"
        assert jb.availability_status == "CLOSED"

    await engine.dispose()


def test_parse_retry_after_and_sticky_closure_helper():
    from email.utils import format_datetime
    from datetime import timedelta

    assert _parse_retry_after_seconds("5") == 5.0
    assert _parse_retry_after_seconds("0") == 0.0
    future_http_date = format_datetime(datetime.now(timezone.utc) + timedelta(seconds=10), usegmt=True)
    parsed = _parse_retry_after_seconds(future_http_date)
    assert parsed is not None and 5.0 <= parsed <= 12.0
    assert _parse_retry_after_seconds("not-a-date") is None
    assert _parse_retry_after_seconds(None) is None

    assert is_sticky_closure("employer_text:APPLICATIONS CLOSED") is True
    assert is_sticky_closure("page_confirmed_closed") is True
    assert is_sticky_closure("http_404") is True
    assert is_sticky_closure("removed_from_active_ats_2x") is False
    assert is_sticky_closure(None) is False


@pytest.mark.asyncio
async def test_workday_exponential_backoff_retry_after_and_recovery():
    sleeps = []

    async def _fake_sleep(sec):
        sleeps.append(sec)

    ok_page = {
        "total": 1,
        "jobPostings": [
            {
                "title": "Security Engineer",
                "externalPath": "/job/Austin-TX/Security-Engineer_R100",
                "locationsText": "Austin, TX",
                "postedOn": "Posted Today",
                "bulletFields": ["R100"],
            }
        ],
    }
    client = AsyncMock(spec=httpx.AsyncClient)
    client.post = AsyncMock(
        side_effect=[
            _mock_response(429, {"err": "rl"}, headers={"retry-after": "2"}),
            _mock_response(429, {"err": "rl"}),
            _mock_response(200, ok_page),
        ]
    )
    stats = {}
    with patch("app.modules.jobs.aggregators.asyncio.sleep", side_effect=_fake_sleep):
        items = await fetch_workday_usa(
            client,
            boards=(("BackoffCo", "bc.wd12.myworkdayjobs.com", "bc", "Careers"),),
            max_pages_per_board=5,
            page_size=20,
            concurrency=1,
            request_delay=0.0,
            inter_board_delay=0.0,
            max_retries=3,
            base_backoff_seconds=1.5,
            max_backoff_seconds=15.0,
            stats=stats,
        )
    assert len(items) == 1
    assert stats["rate_limit_errors"] == 2
    assert stats["boards_complete"] == 1
    assert stats["boards_rate_limited"] == 0
    assert stats["complete_boards"] == ["bc.wd12.myworkdayjobs.com/careers/job/"]
    assert stats["board_results"][0]["status"] == "COMPLETE"
    # Attempt 0: max(retry_after=2, base=1.5)=2.0; Attempt 1: exp_backoff=3.0
    assert sleeps == [2.0, 3.0]


@pytest.mark.asyncio
async def test_workday_long_retry_after_and_partial_empty_never_complete():
    # Case 1: Retry-After > max_backoff_seconds -> abort immediately, RATE_LIMITED, not complete
    client = AsyncMock(spec=httpx.AsyncClient)
    client.post = AsyncMock(
        return_value=_mock_response(429, {"err": "rl"}, headers={"retry-after": "120"})
    )
    stats_long = {}
    items_long = await fetch_workday_usa(
        client,
        boards=(("LongRL", "lrl.wd5.myworkdayjobs.com", "lrl", "Jobs"),),
        max_pages_per_board=5,
        page_size=20,
        concurrency=1,
        request_delay=0.0,
        inter_board_delay=0.0,
        max_retries=3,
        max_backoff_seconds=15.0,
        stats=stats_long,
    )
    assert items_long == []
    assert stats_long["requests_made"] == 1  # aborted immediately without hammering
    assert stats_long["boards_rate_limited"] == 1
    assert stats_long["complete_boards"] == []
    assert stats_long["board_results"][0]["status"] == "RATE_LIMITED"

    # Case 2: Empty postings returned before known_total -> PARTIAL, never complete
    p0 = {
        "total": 40,
        "jobPostings": [
            {
                "title": f"Engineer {i}",
                "externalPath": f"/job/Austin-TX/Engineer-{i}_R{i}",
                "locationsText": "Austin, TX",
                "postedOn": "Posted Today",
                "bulletFields": [f"R{i}"],
            }
            for i in range(20)
        ],
    }
    client.post = AsyncMock(side_effect=[_mock_response(200, p0), _mock_response(200, {"total": 40, "jobPostings": []})])
    stats_partial = {}
    items_partial = await fetch_workday_usa(
        client,
        boards=(("PartialCo", "pc.wd12.myworkdayjobs.com", "pc", "Jobs"),),
        max_pages_per_board=5,
        page_size=20,
        concurrency=1,
        request_delay=0.0,
        inter_board_delay=0.0,
        stats=stats_partial,
    )
    assert len(items_partial) == 20
    assert stats_partial["boards_partial"] == 1
    assert stats_partial["complete_boards"] == []
    assert stats_partial["board_results"][0]["status"] == "PARTIAL"


@pytest.mark.asyncio
async def test_workday_sequential_pacing_order():
    order = []

    async def _fake_post(url, **kwargs):
        order.append(url)
        await asyncio.sleep(0.01)
        return _mock_response(200, {"total": 0, "jobPostings": []})

    import asyncio

    client = AsyncMock(spec=httpx.AsyncClient)
    client.post = AsyncMock(side_effect=_fake_post)
    stats = {}
    sleeps = []

    async def _fake_sleep(sec):
        sleeps.append(sec)

    with patch("app.modules.jobs.aggregators.asyncio.sleep", side_effect=_fake_sleep):
        await fetch_workday_usa(
            client,
            boards=(
                ("First", "first.wd12.myworkdayjobs.com", "first", "S1"),
                ("Second", "second.wd12.myworkdayjobs.com", "second", "S2"),
            ),
            concurrency=1,
            request_delay=0.0,
            inter_board_delay=0.5,
            stats=stats,
        )
    assert order == [
        "https://first.wd12.myworkdayjobs.com/wday/cxs/first/S1/jobs",
        "https://second.wd12.myworkdayjobs.com/wday/cxs/second/S2/jobs",
    ]
    assert 0.5 in sleeps


@pytest.mark.asyncio
async def test_sticky_closure_not_reopened_without_explicit_signal():
    from datetime import timedelta

    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    sm = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)

    async with sm() as db:
        ashby_item = {
            "company": "Openai",
            "source_name": "Ashby ATS",
            "source_type": "FEED",
            "provider_job_id": "ab:sticky-1",
            "title": "Member of Technical Staff (New Grad)",
            "location": "San Francisco, CA, USA",
            "source_url": "https://jobs.ashbyhq.com/openai/sticky-1",
            "description": "Research engineering role in San Francisco, CA.",
            "posted_at": datetime(2026, 12, 10, 0, 0, 0),
        }
        r1 = await upsert_usa_jobs(db, [ashby_item], provider_key="ashby")
        assert r1["inserted"] == 1

        # Simulate employer-confirmed closure
        job = (await db.execute(select(Job).where(Job.provider_job_id == "ab:sticky-1"))).scalar_one()
        job.status = "CLOSED"
        job.availability_status = "CLOSED"
        job.closure_reason = "employer_text:APPLICATIONS CLOSED"
        await db.commit()

        # Reappearance in Ashby feed alone MUST NOT reopen sticky closure
        r2 = await upsert_usa_jobs(db, [ashby_item], provider_key="ashby")
        assert r2["reopened"] == 0
        assert r2["closures_preserved"] == 1
        await db.refresh(job)
        assert job.status == "CLOSED"
        assert job.availability_status == "CLOSED"
        assert job.closure_reason == "employer_text:APPLICATIONS CLOSED"

        # Explicit reopening signal DOES reopen with recorded evidence
        reopen_item = {
            **ashby_item,
            "explicitly_reopened": True,
            "reopen_evidence": "employer_page_verified_open:2026-12-23",
        }
        r3 = await upsert_usa_jobs(db, [reopen_item], provider_key="ashby")
        assert r3["reopened"] == 1
        assert r3["reopened_details"][0]["evidence"] == "employer_page_verified_open:2026-12-23"
        await db.refresh(job)
        assert job.status == "ACTIVE"
        assert job.closure_reason is None

        # Non-sticky closure (removed_from_active_ats_2x) CAN reopen on authoritative feed reappearance
        job.status = "CLOSED"
        job.availability_status = "CLOSED"
        job.closure_reason = "removed_from_active_ats_2x"
        await db.commit()
        r4 = await upsert_usa_jobs(db, [ashby_item], provider_key="ashby")
        assert r4["reopened"] == 1
        assert r4["reopened_details"][0]["evidence"] == "reappeared_in_authoritative_feed:ashby"

        # EXPIRED job must NOT reopen unless a future deadline or explicit signal is provided
        job.status = "CLOSED"
        job.availability_status = "EXPIRED"
        job.application_deadline = datetime(2026, 12, 1, 23, 59, 59)
        job.closure_reason = "deadline_passed:2026-12-01T23:59:59Z"
        await db.commit()
        r5 = await upsert_usa_jobs(db, [ashby_item], provider_key="ashby")
        assert r5["reopened"] == 0
        assert r5["closures_preserved"] == 1

        future_dl = (datetime.now(timezone.utc) + timedelta(days=30)).isoformat()
        r6 = await upsert_usa_jobs(db, [{**ashby_item, "application_deadline": future_dl}], provider_key="ashby")
        assert r6["reopened"] == 1
        assert r6["reopened_details"][0]["evidence"].startswith("updated_future_deadline:")

    await engine.dispose()
