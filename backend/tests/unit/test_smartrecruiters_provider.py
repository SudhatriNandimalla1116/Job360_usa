"""Unit & integration tests for the dedicated SmartRecruiters USA public posting provider."""
from unittest.mock import AsyncMock, patch

import httpx
import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.core.database import Base
from app.modules.jobs.models import Job
from app.modules.jobs.service import matches_source_filter
from app.modules.jobs.smartrecruiters_provider import (
    SMARTRECRUITERS_USA_BOARDS,
    fetch_smartrecruiters_employer,
    is_smartrecruiters_enabled,
    normalize_smartrecruiters_posting,
)
from app.modules.jobs.usa_sync_service import PROVIDER_MAP, UsaJobScheduler, upsert_usa_jobs


def _mock_json(status_code: int, data=None, headers=None) -> httpx.Response:
    req = httpx.Request("GET", "https://api.smartrecruiters.com/v1/companies/boschgroup/postings")
    return httpx.Response(status_code=status_code, json=data, headers=headers or {}, request=req)


def _sample_listing(
    pid: str = "744000168633770",
    name: str = "Senior Software Architect",
    country: str = "us",
    full_loc: str = "Plymouth, MI, United States",
    remote: bool = False,
    hybrid: bool = True,
    visibility: str = "PUBLIC",
) -> dict:
    return {
        "id": pid,
        "name": name,
        "company": {"identifier": "boschgroup", "name": "Bosch Group"},
        "releasedDate": "2026-12-18T10:00:00.000Z",
        "visibility": visibility,
        "location": {
            "city": "Plymouth",
            "region": "MI",
            "country": country,
            "remote": remote,
            "hybrid": hybrid,
            "fullLocation": full_loc,
        },
        "typeOfEmployment": {"id": "permanent", "label": "Full-time"},
    }


def _sample_detail(pid: str = "744000168633770", name: str = "Senior Software Architect", active: bool = True, comp=None) -> dict:
    return {
        **_sample_listing(pid=pid, name=name),
        "active": active,
        "postingUrl": f"https://jobs.smartrecruiters.com/BoschGroup/{pid}-senior-software-architect",
        "applyUrl": f"https://jobs.smartrecruiters.com/BoschGroup/{pid}-senior-software-architect?oga=true",
        "compensation": comp,
        "jobAd": {
            "sections": {
                "jobDescription": {"title": "Job Description", "text": "<p>Architect automotive ADAS software.</p>"},
                "qualifications": {"title": "Qualifications", "text": "<p>5+ years C++ or Python.</p>"},
            }
        },
    }


def test_disabled_by_default_and_verified_boards_present():
    slugs = [s for s, _ in SMARTRECRUITERS_USA_BOARDS]
    assert "boschgroup" in slugs
    assert is_smartrecruiters_enabled() is False
    assert "smartrecruiters" in PROVIDER_MAP
    assert matches_source_filter("smartrecruiters", "SmartRecruiters", "https://jobs.smartrecruiters.com/BoschGroup/1", "us") is True
    assert matches_source_filter("jsearch", "SmartRecruiters", "https://jobs.smartrecruiters.com/BoschGroup/1", "us") is False


def test_normalize_smartrecruiters_active_usa_salary_and_rejections():
    # Valid active hybrid posting with hourly compensation converted to annual USD
    item, reason = normalize_smartrecruiters_posting(
        _sample_listing(),
        "boschgroup",
        detail=_sample_detail(comp={"min": 60, "max": 75, "currency": "USD", "period": "hour"}),
        industry="Manufacturing & Automotive",
    )
    assert reason is None and item is not None
    assert item["provider_job_id"] == "sr:744000168633770"
    assert item["company"] == "Bosch Group"
    assert item["source_name"] == "SmartRecruiters"
    assert item["work_mode"] == "Hybrid"
    assert item["employment_type"] == "Full-time"
    assert item["salary_min"] == 124800.0
    assert item["salary_max"] == 156000.0
    assert "<p>" not in item["description"]
    assert "Qualifications:" in item["description"]

    # Inactive posting rejected
    bad_inact, r_inact = normalize_smartrecruiters_posting(
        _sample_listing(), "boschgroup", detail=_sample_detail(active=False)
    )
    assert bad_inact is None and r_inact == "inactive"

    # Non-USA posting rejected
    bad_nonus, r_nonus = normalize_smartrecruiters_posting(
        _sample_listing(country="de", full_loc="Stuttgart, Germany"), "boschgroup"
    )
    assert bad_nonus is None and r_nonus == "non_usa"

    # Internal visibility rejected
    bad_int, r_int = normalize_smartrecruiters_posting(
        _sample_listing(visibility="INTERNAL"), "boschgroup"
    )
    assert bad_int is None and r_int == "inactive"


@pytest.mark.asyncio
async def test_fetch_smartrecruiters_pagination_and_429_backoff():
    page0 = {"totalFound": 102, "content": [_sample_listing(pid=str(100000000 + i)) for i in range(100)]}
    page1 = {"totalFound": 102, "content": [_sample_listing(pid="200000001"), _sample_listing(pid="200000002")]}

    sleeps = []

    async def _fake_sleep(sec):
        sleeps.append(sec)

    client = AsyncMock(spec=httpx.AsyncClient)
    client.get = AsyncMock(
        side_effect=[
            _mock_json(429, {"err": "rl"}, headers={"retry-after": "1"}),
            _mock_json(200, page0),
            _mock_json(200, page1),
        ]
    )
    with patch("app.modules.jobs.smartrecruiters_provider.asyncio.sleep", side_effect=_fake_sleep):
        items, emp_stats = await fetch_smartrecruiters_employer(
            client,
            "boschgroup",
            fetch_details=False,
            request_delay=0.0,
            jitter=False,
        )
    assert len(items) == 102
    assert emp_stats["status"] == "COMPLETE"
    assert emp_stats["total_found"] == 102
    assert emp_stats["rate_limit_errors"] == 1
    assert emp_stats["complete_prefix"] == "jobs.smartrecruiters.com/boschgroup/"
    assert sleeps == [1.0]


@pytest.mark.asyncio
async def test_smartrecruiters_dedup_and_disabled_monitor_state():
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    sm = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)

    sr_item, _ = normalize_smartrecruiters_posting(
        _sample_listing(pid="744000168633770"), "boschgroup", detail=_sample_detail()
    )
    assert sr_item is not None

    # Same job already inserted via Adzuna should deduplicate cleanly across providers!
    az_existing = {
        "company": "Bosch Group",
        "source_name": "Adzuna USA",
        "source_type": "API",
        "provider_job_id": "az:99887766",
        "title": "Senior Software Architect",
        "location": "Plymouth, MI, United States",
        "source_url": "https://www.adzuna.com/land/ad/99887766",
        "description": "Architect automotive ADAS software.",
    }

    async with sm() as db:
        r_az = await upsert_usa_jobs(db, [az_existing], provider_key="adzuna")
        assert r_az["inserted"] == 1

        # Cross-provider dedup merges onto existing row instead of duplicating!
        r_sr = await upsert_usa_jobs(db, [sr_item], provider_key="smartrecruiters")
        assert r_sr["inserted"] == 0

        # Separate posting ID inserts cleanly
        sr_new, _ = normalize_smartrecruiters_posting(
            _sample_listing(pid="744000168633771", name="Manufacturing Controls Engineer"),
            "boschgroup",
            detail=_sample_detail(pid="744000168633771", name="Manufacturing Controls Engineer"),
        )
        r_sr2 = await upsert_usa_jobs(db, [sr_new], provider_key="smartrecruiters")
        assert r_sr2["inserted"] == 1

        # Monitor reports SmartRecruiters as DISABLED while USA_SMARTRECRUITERS_ENABLED=False
        sched = UsaJobScheduler()
        snap = await sched.get_monitor_snapshot(db)
        row = next(p for p in snap["providers"] if p["provider"] == "smartrecruiters")
        assert row["status"] == "DISABLED"
        assert row["configured"] is False
        assert row["total_stored_usa"] == 1

    await engine.dispose()


def test_delhi_india_classification_preserved():
    from app.modules.jobs.aggregators import is_india_job, is_usa_job

    # Genuine India Delhi & mixed-location India strings remain True
    assert is_india_job("Delhi, India") is True
    assert is_india_job("New Delhi, India") is True
    assert is_india_job("New Delhi") is True
    assert is_india_job("Delhi") is True
    assert is_india_job("Bengaluru, India") is True
    assert is_india_job("San Francisco, CA / Bengaluru, India") is True
    assert is_india_job("Remote, Canada; Remote, India; Remote, United States") is True
    assert is_india_job("Remote (India)") is True
    assert is_india_job("Remote", title="Backend Engineer - India") is True

    # Delhi, Louisiana is properly recognized as a USA job
    assert is_usa_job("Delhi, LA, United States") is True


def test_delhi_louisiana_not_classified_as_india():
    from app.modules.jobs.aggregators import is_india_job

    assert is_india_job("Delhi, LA, United States") is False
    assert is_india_job("Delhi, US") is False
    assert is_india_job("Delhi, USA") is False
    assert is_india_job("Delhi, India") is True


@pytest.mark.asyncio
async def test_smartrecruiters_url_upgrade_reopen_and_sticky_closure():
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    sm = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)

    sr_item, _ = normalize_smartrecruiters_posting(
        _sample_listing(pid="744000168633770"), "boschgroup", detail=_sample_detail()
    )
    assert sr_item is not None
    direct_url = sr_item["source_url"]

    sr_sticky, _ = normalize_smartrecruiters_posting(
        _sample_listing(pid="744000168633888", name="Sticky Closed Role"),
        "boschgroup",
        detail=_sample_detail(pid="744000168633888", name="Sticky Closed Role"),
    )
    assert sr_sticky is not None

    async with sm() as db:
        # 1. Legacy Jooble row (neutral platform) upgrades URL + backfills attribution
        jooble_row = Job(
            title="Senior Software Architect",
            company_name="Bosch Group",
            description="Architect automotive ADAS software.",
            location="Plymouth, MI, United States",
            source_url="https://jooble.org/jdp/-5471387265352703403",
            source_platform="smartrecruiters.com",
            provider_name=None,
            provider_job_id=None,
            deduplication_hash="hash_jooble_upgrade_0001",
            status="CLOSED",
            availability_status="CLOSED",
            closure_reason="missing_from_source:2_checks",
        )
        # 2. Sticky employer-confirmed closure MUST stay closed
        sticky_row = Job(
            title="Sticky Closed Role",
            company_name="Bosch Group",
            description="Closed by employer.",
            location="Plymouth, MI, United States",
            source_url="https://jobs.smartrecruiters.com/BoschGroup/744000168633888-old",
            source_platform="SmartRecruiters",
            provider_name="SmartRecruiters",
            provider_job_id="sr:744000168633888",
            deduplication_hash="hash_sr_sticky_0002",
            status="CLOSED",
            availability_status="CLOSED",
            closure_reason="employer_text:APPLICATIONS CLOSED",
        )
        db.add_all([jooble_row, sticky_row])
        await db.commit()

        res = await upsert_usa_jobs(db, [sr_item, sr_sticky], provider_key="smartrecruiters")
        assert res["inserted"] == 0
        assert res["reopened"] == 1
        assert res["closures_preserved"] == 1
        assert res["reopened_details"][0]["evidence"] == "reappeared_in_authoritative_feed:smartrecruiters"

        await db.refresh(jooble_row)
        await db.refresh(sticky_row)
        assert jooble_row.status == "ACTIVE"
        assert jooble_row.source_url == direct_url
        assert jooble_row.provider_name == "SmartRecruiters"
        assert jooble_row.provider_job_id == "sr:744000168633770"

        assert sticky_row.status == "CLOSED"
        assert sticky_row.closure_reason == "employer_text:APPLICATIONS CLOSED"

    await engine.dispose()


@pytest.mark.asyncio
async def test_provider_job_id_backfill_attribution_guards():
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    sm = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)

    sr_conflict, _ = normalize_smartrecruiters_posting(
        _sample_listing(pid="744000100000001", name="Conflict Adzuna Role"),
        "boschgroup",
        detail=_sample_detail(pid="744000100000001", name="Conflict Adzuna Role"),
    )
    sr_conflict_id, _ = normalize_smartrecruiters_posting(
        _sample_listing(pid="744000100000002", name="Preserve Adzuna ID Role"),
        "boschgroup",
        detail=_sample_detail(pid="744000100000002", name="Preserve Adzuna ID Role"),
    )
    sr_null_legacy_adzuna, _ = normalize_smartrecruiters_posting(
        _sample_listing(pid="744000100000003", name="Null Prov Adzuna Platform Role"),
        "boschgroup",
        detail=_sample_detail(pid="744000100000003", name="Null Prov Adzuna Platform Role"),
    )
    sr_null_ok, _ = normalize_smartrecruiters_posting(
        _sample_listing(pid="744000100000004", name="Null Prov SmartRecruiters Role"),
        "boschgroup",
        detail=_sample_detail(pid="744000100000004", name="Null Prov SmartRecruiters Role"),
    )
    sr_match_ok, _ = normalize_smartrecruiters_posting(
        _sample_listing(pid="744000100000005", name="Matching Prov Missing ID Role"),
        "boschgroup",
        detail=_sample_detail(pid="744000100000005", name="Matching Prov Missing ID Role"),
    )

    async with sm() as db:
        r_conflict = Job(
            title="Conflict Adzuna Role",
            company_name="Bosch Group",
            description="Existing Adzuna row with NULL provider_job_id.",
            location="Plymouth, MI, United States",
            source_url="https://www.adzuna.com/details/111",
            source_platform="Adzuna USA",
            provider_name="Adzuna USA",
            provider_job_id=None,
            deduplication_hash="hash_attr_001",
            status="ACTIVE",
        )
        r_preserve = Job(
            title="Preserve Adzuna ID Role",
            company_name="Bosch Group",
            description="Existing Adzuna row with az: ID.",
            location="Plymouth, MI, United States",
            source_url="https://www.adzuna.com/land/ad/222",
            source_platform="Adzuna USA",
            provider_name="Adzuna USA",
            provider_job_id="az:222",
            deduplication_hash="hash_attr_002",
            status="ACTIVE",
        )
        r_null_az = Job(
            title="Null Prov Adzuna Platform Role",
            company_name="Bosch Group",
            description="Legacy Adzuna row where provider_name is NULL.",
            location="Plymouth, MI, United States",
            source_url="https://www.adzuna.com/details/333",
            source_platform="Adzuna USA",
            provider_name=None,
            provider_job_id=None,
            deduplication_hash="hash_attr_003",
            status="ACTIVE",
        )
        r_null_ok = Job(
            title="Null Prov SmartRecruiters Role",
            company_name="Bosch Group",
            description="Legacy Jooble row pointing at smartrecruiters.com.",
            location="Plymouth, MI, United States",
            source_url="https://jooble.org/jdp/444",
            source_platform="smartrecruiters.com",
            provider_name=None,
            provider_job_id=None,
            deduplication_hash="hash_attr_004",
            status="ACTIVE",
        )
        r_match_ok = Job(
            title="Matching Prov Missing ID Role",
            company_name="Bosch Group",
            description="SmartRecruiters row missing provider_job_id.",
            location="Plymouth, MI, United States",
            source_url="https://jooble.org/jdp/555",
            source_platform="SmartRecruiters",
            provider_name="SmartRecruiters",
            provider_job_id=None,
            deduplication_hash="hash_attr_005",
            status="ACTIVE",
        )
        db.add_all([r_conflict, r_preserve, r_null_az, r_null_ok, r_match_ok])
        await db.commit()

        await upsert_usa_jobs(
            db,
            [sr_conflict, sr_conflict_id, sr_null_legacy_adzuna, sr_null_ok, sr_match_ok],
            provider_key="smartrecruiters",
        )

        for row in (r_conflict, r_preserve, r_null_az, r_null_ok, r_match_ok):
            await db.refresh(row)

        # Conflicting provider_name: keep Adzuna attribution, DO NOT stamp sr: ID, DO upgrade URL
        assert r_conflict.provider_name == "Adzuna USA"
        assert r_conflict.provider_job_id is None
        assert r_conflict.source_url == sr_conflict["source_url"]

        # Existing az: ID preserved, direct SmartRecruiters URL upgraded
        assert r_preserve.provider_name == "Adzuna USA"
        assert r_preserve.provider_job_id == "az:222"
        assert r_preserve.source_url == sr_conflict_id["source_url"]

        # NULL provider_name with Adzuna USA source_platform: DO NOT hijack attribution or stamp sr: ID
        assert r_null_az.provider_name is None
        assert r_null_az.provider_job_id is None
        assert r_null_az.source_url == sr_null_legacy_adzuna["source_url"]

        # NULL provider_name with smartrecruiters.com platform: legitimate backfill + URL upgrade
        assert r_null_ok.provider_name == "SmartRecruiters"
        assert r_null_ok.provider_job_id == "sr:744000100000004"
        assert r_null_ok.source_url == sr_null_ok["source_url"]

        # Matching provider_name with NULL provider_job_id: backfill sr: ID + URL upgrade
        assert r_match_ok.provider_name == "SmartRecruiters"
        assert r_match_ok.provider_job_id == "sr:744000100000005"
        assert r_match_ok.source_url == sr_match_ok["source_url"]

    await engine.dispose()


