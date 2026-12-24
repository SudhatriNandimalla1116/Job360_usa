"""Unit tests for the config-gated Sulekha Jobs XML API adapter (synthetic XML fixtures only)."""
from unittest.mock import AsyncMock, patch

import httpx
import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.core.database import Base
from app.modules.jobs.models import Job
from app.modules.jobs.service import matches_source_filter
from app.modules.jobs.sulekha_provider import (
    SULEKHA_USA_CATEGORY_QUERIES,
    fetch_sulekha_usa,
    is_sulekha_configured,
    parse_sulekha_xml,
)
from app.modules.jobs.usa_sync_service import PROVIDER_MAP, UsaJobScheduler, upsert_usa_jobs

_SYNTHETIC_XML = """<?xml version="1.0" encoding="UTF-8"?>
<jobs>
  <job>
    <id>sk-1001</id>
    <title>Java Developer</title>
    <company>Acme Federal IT</company>
    <city>Dallas</city>
    <state>TX</state>
    <country>US</country>
    <url>https://localjobs.sulekha.com/jobs/sk-1001</url>
    <salary>$110,000 - $135,000</salary>
    <jobtype>Full-time</jobtype>
    <date>2026-12-20T10:00:00Z</date>
    <description><![CDATA[<p>Build enterprise Java microservices in Dallas, TX.</p>]]></description>
  </job>
  <job>
    <id>sk-1002</id>
    <title>Registered Nurse - Remote Triage</title>
    <company>CareNet USA</company>
    <location>Remote, USA</location>
    <remote>true</remote>
    <url>https://localjobs.sulekha.com/jobs/sk-1002</url>
    <description>Provide telehealth triage support across the United States.</description>
  </job>
  <job>
    <id>sk-1003</id>
    <title>Python Developer</title>
    <company>India Tech</company>
    <location>Bengaluru, India</location>
    <country>India</country>
    <url>https://localjobs.sulekha.com/jobs/sk-1003</url>
    <description>India-only listing must be rejected by USA validator.</description>
  </job>
  <job>
    <id>sk-1001</id>
    <title>Java Developer Duplicate</title>
    <company>Acme Federal IT</company>
    <location>Dallas, TX, USA</location>
    <url>https://localjobs.sulekha.com/jobs/sk-1001</url>
    <description>Duplicate ID inside same XML payload.</description>
  </job>
</jobs>
"""


def test_sulekha_categories_cover_all_8_tech_and_10_nontech():
    tech = [q for cat, q in SULEKHA_USA_CATEGORY_QUERIES if cat == "Technical"]
    nontech = [q for cat, q in SULEKHA_USA_CATEGORY_QUERIES if cat == "Non-Technical"]
    assert set(tech) == {
        "Java Developer",
        "Python Developer",
        "Software Engineer",
        "Web Developer",
        ".NET Developer",
        "Data Analyst",
        "DevOps Engineer",
        "QA Engineer",
    }
    assert set(nontech) == {
        "Sales",
        "Marketing",
        "Accounting",
        "Finance",
        "Healthcare",
        "Hospitality",
        "Administration",
        "Customer Support",
        "Education",
        "Logistics",
    }


def test_sulekha_disabled_without_credentials():
    with patch("app.modules.jobs.sulekha_provider.get_sulekha_config", return_value={
        "api_key": "", "api_url": "", "publisher_id": "", "api_key_param": "apikey", "api_key_header": ""
    }):
        assert is_sulekha_configured() is False


def test_parse_sulekha_xml_normalizes_filters_non_usa_and_dedups():
    stats = {}
    items = parse_sulekha_xml(_SYNTHETIC_XML, category="Technical", stats=stats)
    assert len(items) == 2
    assert stats["raw_fetched"] == 4
    assert stats["skipped_non_usa"] == 1
    assert stats["skipped_duplicates"] == 1

    j1, j2 = items
    assert j1["provider_job_id"] == "sulekha:sk-1001"
    assert j1["source_name"] == "Sulekha Jobs"
    assert j1["company"] == "Acme Federal IT"
    assert j1["salary_min"] == 110000.0
    assert j1["salary_max"] == 135000.0
    assert j1["source_url"] == "https://localjobs.sulekha.com/jobs/sk-1001"
    assert "<p>" not in j1["description"]
    assert j2["is_remote"] is True
    assert j2["work_mode"] == "Remote"
    assert j2["posted_at"] is None  # never invents missing posted_at


@pytest.mark.asyncio
async def test_fetch_sulekha_usa_config_gate_and_mock_http():
    client = AsyncMock(spec=httpx.AsyncClient)
    # Without credentials -> makes zero HTTP requests (no scraping)
    empty = await fetch_sulekha_usa(client, "Java Developer", api_key="", api_url="")
    assert empty == []
    client.get.assert_not_called()

    # With synthetic approved credentials -> sends auth param & parses XML
    req = httpx.Request("GET", "https://api.sulekha.example/xml/jobs")
    client.get = AsyncMock(return_value=httpx.Response(200, text=_SYNTHETIC_XML, request=req))
    stats = {}
    items = await fetch_sulekha_usa(
        client,
        "Java Developer",
        api_key="dummy-key",
        api_url="https://api.sulekha.example/xml/jobs",
        publisher_id="pub-42",
        stats=stats,
    )
    assert len(items) == 2
    call_kwargs = client.get.call_args.kwargs
    assert call_kwargs["params"]["apikey"] == "dummy-key"
    assert call_kwargs["params"]["publisher"] == "pub-42"
    assert call_kwargs["params"]["country"] == "US"
    assert stats["requests_made"] == 1


@pytest.mark.asyncio
async def test_sulekha_registration_dedup_and_monitor_disabled_state():
    assert "sulekha" in PROVIDER_MAP
    assert matches_source_filter("sulekha", "Sulekha Jobs", "https://localjobs.sulekha.com/jobs/1", "us") is True
    assert matches_source_filter("jsearch", "Sulekha Jobs", "https://localjobs.sulekha.com/jobs/1", "us") is False

    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    sm = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)

    items = parse_sulekha_xml(_SYNTHETIC_XML, category="Technical")
    async with sm() as db:
        r1 = await upsert_usa_jobs(db, items, provider_key="sulekha")
        assert r1["inserted"] == 2
        r2 = await upsert_usa_jobs(db, items, provider_key="sulekha")
        assert r2["inserted"] == 0
        assert r2["duplicates_skipped"] == 2

        sched = UsaJobScheduler()
        snap = await sched.get_monitor_snapshot(db)
        sk_row = next(p for p in snap["providers"] if p["provider"] == "sulekha")
        assert sk_row["total_stored_usa"] == 2
        assert sk_row["configured"] is False
        assert sk_row["status"] == "DISABLED"

    await engine.dispose()
