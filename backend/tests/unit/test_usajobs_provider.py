"""Unit & integration tests for the dedicated USAJOBS federal vacancies provider."""
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, patch

import httpx
import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.core.database import Base
from app.modules.jobs.models import Job
from app.modules.jobs.service import matches_source_filter
from app.modules.jobs.usa_sync_service import PROVIDER_MAP, UsaJobScheduler, upsert_usa_jobs
from app.modules.jobs.usajobs_provider import (
    USAJOBS_ENDPOINT,
    build_usajobs_headers,
    fetch_usajobs_usa,
    normalize_usajobs_item,
)


def _mock_resp(status_code: int, json_data=None, text: str = "", headers=None) -> httpx.Response:
    req = httpx.Request("GET", USAJOBS_ENDPOINT)
    if json_data is not None:
        return httpx.Response(status_code=status_code, json=json_data, headers=headers or {}, request=req)
    return httpx.Response(status_code=status_code, text=text, headers=headers or {}, request=req)


def _sample_raw_item(
    matched_id: str = "812345600",
    title: str = "IT Specialist (SYSANALYSIS)",
    agency: str = "Department of Defense",
    location_display: str = "Washington, District of Columbia",
    country_code: str = "United States",
    min_sal: str = "95000.0",
    max_sal: str = "135000.0",
    rate_code: str = "Per Year",
    remote: bool = False,
    telework: bool = True,
    close_date: str | None = None,
) -> dict:
    if close_date is None:
        close_date = (datetime.now(timezone.utc) + timedelta(days=30)).isoformat()
    pub_date = (datetime.now(timezone.utc) - timedelta(days=2)).isoformat()
    return {
        "MatchedObjectId": matched_id,
        "MatchedObjectDescriptor": {
            "PositionID": f"POS-{matched_id}",
            "PositionTitle": title,
            "PositionURI": f"https://www.usajobs.gov/job/{matched_id}",
            "ApplyURI": [f"https://www.usajobs.gov/job/{matched_id}"],
            "PositionLocationDisplay": location_display,
            "PositionLocation": [
                {
                    "LocationName": location_display,
                    "CountryCode": country_code,
                }
            ],
            "OrganizationName": agency,
            "DepartmentName": "Department of the Air Force",
            "PositionRemuneration": [
                {"MinimumRange": min_sal, "MaximumRange": max_sal, "RateIntervalCode": rate_code}
            ],
            "PublicationStartDate": pub_date,
            "ApplicationCloseDate": close_date,
            "PositionSchedule": [{"Name": "Full-time"}],
            "PositionOfferingType": [{"Name": "Permanent"}],
            "QualificationSummary": "One year of specialized experience in distributed systems.",
            "UserArea": {
                "Details": {
                    "JobSummary": "Lead modernization of federal cloud applications.",
                    "MajorDuties": ["Design secure APIs.", "Monitor cloud reliability."],
                    "Requirements": "U.S. Citizenship required.",
                    "Education": "Bachelor's degree in Computer Science or equivalent.",
                    "TeleworkEligible": telework,
                    "RemoteIndicator": remote,
                }
            },
        },
    }


def test_build_usajobs_headers():
    headers = build_usajobs_headers("test-key-123", "dev@example.org")
    assert headers["Host"] == "data.usajobs.gov"
    assert headers["Authorization-Key"] == "test-key-123"
    assert headers["User-Agent"] == "dev@example.org"
    assert headers["Accept"] == "application/json"


def test_normalize_usajobs_fields_salary_remote_and_overseas_filter():
    # Annual US federal role with telework -> Hybrid
    item = normalize_usajobs_item(_sample_raw_item(), category="IT & Software")
    assert item is not None
    assert item["company"] == "Department of Defense"
    assert item["source_name"] == "USAJOBS"
    assert item["provider_job_id"] == "usajobs:812345600"
    assert item["salary_min"] == 95000.0
    assert item["salary_max"] == 135000.0
    assert item["work_mode"] == "Hybrid"
    assert item["employment_type"] == "Full-time"
    assert "Lead modernization" in item["description"]
    assert "Major Duties:" in item["description"]
    assert "Qualifications:" in item["description"]
    assert item["posted_at"] is not None
    assert item["application_deadline"] is not None
    assert item["source_url"] == "https://www.usajobs.gov/job/812345600"

    # Hourly rate normalized to annual USD
    hourly = normalize_usajobs_item(
        _sample_raw_item(matched_id="812345601", min_sal="50", max_sal="60", rate_code="Per Hour")
    )
    assert hourly is not None
    assert hourly["salary_min"] == 104000.0
    assert hourly["salary_max"] == 124800.0

    # Without Compensation -> None
    unpaid = normalize_usajobs_item(
        _sample_raw_item(matched_id="812345602", min_sal="0", max_sal="0", rate_code="Without Compensation")
    )
    assert unpaid is not None
    assert unpaid["salary_min"] is None and unpaid["salary_max"] is None

    # Anywhere in the U.S. remote job
    rem = normalize_usajobs_item(
        _sample_raw_item(matched_id="812345603", location_display="Anywhere in the U.S. (remote job)", remote=True)
    )
    assert rem is not None
    assert rem["location"] == "Remote, USA"
    assert rem["is_remote"] is True
    assert rem["work_mode"] == "Remote"

    # Pure overseas posting excluded
    overseas = normalize_usajobs_item(
        _sample_raw_item(matched_id="812345604", location_display="Ramstein, Germany", country_code="Germany", remote=False)
    )
    assert overseas is None


@pytest.mark.asyncio
async def test_fetch_usajobs_pagination_auth_headers_and_clamping():
    calls = []

    async def _fake_get(url, params=None, headers=None, timeout=None):
        calls.append({"url": url, "params": dict(params or {}), "headers": dict(headers or {})})
        page = params["Page"]
        if page == 1:
            return _mock_resp(
                200,
                {
                    "SearchResult": {
                        "SearchResultCountAll": 502,
                        "SearchResultItems": [
                            _sample_raw_item(matched_id=str(1000 + i)) for i in range(500)
                        ],
                    }
                },
            )
        return _mock_resp(
            200,
            {
                "SearchResult": {
                    "SearchResultCountAll": 502,
                    "SearchResultItems": [
                        _sample_raw_item(matched_id="2001"),
                        _sample_raw_item(matched_id="2002"),
                        _sample_raw_item(matched_id="2002"),  # duplicate within page
                    ],
                }
            },
        )

    client = AsyncMock(spec=httpx.AsyncClient)
    client.get = AsyncMock(side_effect=_fake_get)
    stats = {}
    items = await fetch_usajobs_usa(
        client,
        keyword="Software Engineer",
        api_key="secret-api-key",
        user_agent_email="user@example.org",
        results_per_page=999,  # must clamp to 500
        max_pages=5,
        request_delay=0.0,
        stats=stats,
    )
    assert len(calls) == 2
    assert calls[0]["url"] == USAJOBS_ENDPOINT
    assert calls[0]["params"]["ResultsPerPage"] == 500
    assert calls[0]["params"]["Page"] == 1
    assert calls[1]["params"]["Page"] == 2
    assert calls[0]["headers"]["Authorization-Key"] == "secret-api-key"
    assert calls[0]["headers"]["User-Agent"] == "user@example.org"
    assert len(items) == 502
    assert stats["raw_fetched"] == 503
    assert stats["skipped_duplicates"] == 1
    assert stats["total_available"] == 502


@pytest.mark.asyncio
async def test_fetch_usajobs_auth_error_and_rate_limit_backoff():
    # Auth error 401 -> no retry, api_failures incremented
    client = AsyncMock(spec=httpx.AsyncClient)
    client.get = AsyncMock(return_value=_mock_resp(401, text="Unauthorized secret-api-key"))
    stats_auth = {}
    res_auth = await fetch_usajobs_usa(
        client, "Cybersecurity", "secret-api-key", "user@example.org", request_delay=0.0, stats=stats_auth
    )
    assert res_auth == []
    assert stats_auth["requests_made"] == 1
    assert stats_auth["api_failures"] == 1

    # 429 retry recovery
    sleeps = []

    async def _fake_sleep(sec):
        sleeps.append(sec)

    client.get = AsyncMock(
        side_effect=[
            _mock_resp(429, text="Too many requests", headers={"retry-after": "2"}),
            _mock_resp(
                200,
                {
                    "SearchResult": {
                        "SearchResultCountAll": 1,
                        "SearchResultItems": [_sample_raw_item(matched_id="9001")],
                    }
                },
            ),
        ]
    )
    stats_rl = {}
    with patch("app.modules.jobs.usajobs_provider.asyncio.sleep", side_effect=_fake_sleep):
        res_rl = await fetch_usajobs_usa(
            client, "Nurse", "secret-api-key", "user@example.org", request_delay=0.0, stats=stats_rl
        )
    assert len(res_rl) == 1
    assert stats_rl["rate_limit_errors"] == 1
    assert stats_rl["retries_used"] == 1
    assert len(sleeps) == 1 and 2.0 <= sleeps[0] <= 2.5


@pytest.mark.asyncio
async def test_usajobs_db_insert_dedup_deadline_and_scheduler_registration():
    assert "usajobs" in PROVIDER_MAP
    assert matches_source_filter("usajobs", "USAJOBS", "https://www.usajobs.gov/job/123", "us") is True
    assert matches_source_filter("jsearch", "USAJOBS", "https://www.usajobs.gov/job/123", "us") is False

    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    sm = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)

    open_item = normalize_usajobs_item(_sample_raw_item(matched_id="700001"))
    past_close = (datetime.now(timezone.utc) - timedelta(days=5)).isoformat()
    expired_item = normalize_usajobs_item(
        _sample_raw_item(matched_id="700002", title="Budget Analyst", close_date=past_close)
    )
    assert open_item is not None and expired_item is not None

    async with sm() as db:
        r1 = await upsert_usa_jobs(db, [open_item, expired_item], provider_key="usajobs")
        assert r1["inserted"] == 2

        # Duplicate insert must be skipped
        r2 = await upsert_usa_jobs(db, [open_item], provider_key="usajobs")
        assert r2["inserted"] == 0
        assert r2["duplicates_skipped"] == 1

        j_open = (await db.execute(select(Job).where(Job.provider_job_id == "usajobs:700001"))).scalar_one()
        j_exp = (await db.execute(select(Job).where(Job.provider_job_id == "usajobs:700002"))).scalar_one()
        assert j_open.status == "ACTIVE"
        assert j_open.availability_status == "ACTIVE"
        assert j_open.provider_name == "USAJOBS"
        assert j_open.application_deadline is not None
        assert j_exp.status == "CLOSED"
        assert j_exp.availability_status == "EXPIRED"

        # Verify monitor snapshot counts USAJOBS separately
        sched = UsaJobScheduler()
        snap = await sched.get_monitor_snapshot(db)
        uj_row = next(p for p in snap["providers"] if p["provider"] == "usajobs")
        assert uj_row["total_stored_usa"] == 1

    await engine.dispose()


def test_usajobs_bounded_exponential_backoff():
    from app.modules.jobs.usajobs_provider import _compute_backoff_seconds

    assert _compute_backoff_seconds(0, 1.5, 20.0, jitter=False) == 1.5
    assert _compute_backoff_seconds(1, 1.5, 20.0, jitter=False) == 3.0
    assert _compute_backoff_seconds(2, 1.5, 20.0, jitter=False) == 6.0
    assert _compute_backoff_seconds(5, 1.5, 20.0, jitter=False) == 20.0  # bounded cap
    assert _compute_backoff_seconds(0, 1.5, 20.0, retry_after=12.0, jitter=False) == 12.0
    assert _compute_backoff_seconds(0, 1.5, 10.0, retry_after=30.0, jitter=False) == 10.0  # clamped to cap
    jittered = _compute_backoff_seconds(1, 1.5, 20.0, jitter=True)
    assert 3.0 <= jittered <= 3.5


@pytest.mark.asyncio
async def test_usajobs_failed_queries_telemetry_and_configurable_pages():
    sleeps = []

    async def _fake_sleep(sec):
        sleeps.append(sec)

    client = AsyncMock(spec=httpx.AsyncClient)
    client.get = AsyncMock(return_value=_mock_resp(503, text="upstream down secret-api-key"))
    stats = {}
    with patch("app.modules.jobs.usajobs_provider.asyncio.sleep", side_effect=_fake_sleep):
        res = await fetch_usajobs_usa(
            client,
            keyword="Logistics",
            api_key="secret-api-key",
            user_agent_email="user@example.org",
            max_pages=2,
            max_retries=2,
            base_backoff_seconds=1.5,
            max_backoff_seconds=10.0,
            jitter=False,
            category="Logistics & Supply Chain",
            stats=stats,
        )
    assert res == []
    assert stats["requests_made"] == 3  # 1 initial + 2 retries
    assert stats["retries_used"] == 2
    assert stats["api_failures"] == 1
    assert sleeps == [1.5, 3.0]
    assert len(stats["failed_queries"]) == 1
    assert stats["failed_queries"][0]["keyword"] == "Logistics"
    assert stats["failed_queries"][0]["page"] == 1
    assert stats["failed_queries"][0]["reason"] == "http_503"
    assert "secret-api-key" not in (stats["error_summary"] or "")
    assert stats["query_results"][0]["status"] == "FAILED"


@pytest.mark.asyncio
async def test_batched_upsert_preserves_dedup_and_company_cache():
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    sm = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)

    items = [
        normalize_usajobs_item(_sample_raw_item(matched_id=f"9900{i}", agency="Veterans Health Administration"))
        for i in range(5)
    ]
    # Add an intra-batch duplicate
    items.append(items[0])
    assert all(x is not None for x in items)

    async with sm() as db:
        r1 = await upsert_usa_jobs(db, items, provider_key="usajobs", batch_size=2)
        assert r1["inserted"] == 5
        assert r1["duplicates_skipped"] == 1
        rows = (await db.execute(select(Job).where(Job.provider_name == "USAJOBS"))).scalars().all()
        assert len(rows) == 5
        assert len({r.company_id for r in rows}) == 1  # shared cached Company row!
        assert len({r.source_id for r in rows}) == 1   # shared cached JobSource row!

    await engine.dispose()
