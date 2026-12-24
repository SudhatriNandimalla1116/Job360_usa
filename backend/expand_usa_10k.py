r"""Expand Job360 USA job coverage past 10,000+ genuine, unique active roles.

Preserves all existing USA and India records, uses upsert_usa_jobs() for strict
cross-provider deduplication and requisition preservation, respects Jooble cooldowns,
and budgets JSearch requests carefully.
"""
from __future__ import annotations

import asyncio
import json
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Tuple

import httpx
from dotenv import dotenv_values
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

BACKEND_DIR = Path(__file__).resolve().parent
if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))

from app.core.config import settings
from app.modules.jobs.aggregators import (
    ASHBY_USA_BOARDS,
    GREENHOUSE_USA_BOARDS,
    LEVER_USA_BOARDS,
    WORKDAY_USA_BOARDS,
    fetch_adzuna_usa,
    fetch_ashby_usa,
    fetch_greenhouse_usa,
    fetch_jsearch_usa,
    fetch_lever_usa,
    fetch_workday_usa,
)
from app.modules.jobs.usa_sync_service import _read_jooble_cooldown, upsert_usa_jobs

DB_FILE = BACKEND_DIR / "job360_local.db"

# All 13 requested industries + experience levels + missing states (South Dakota, Wyoming)
ADZUNA_EXPANSION_PLAN: List[Tuple[str, str, int]] = [
    # Healthcare & Medical
    ("Registered Nurse", "United States", 2),
    ("Medical Assistant", "United States", 2),
    ("Pharmacist", "United States", 1),
    ("Physical Therapist", "United States", 1),
    # Finance & Accounting
    ("Accountant CPA", "United States", 2),
    ("Financial Advisor", "United States", 1),
    ("Auditor", "United States", 1),
    # Marketing & Advertising
    ("Digital Marketing Manager", "United States", 2),
    ("SEO Content Strategist", "United States", 1),
    ("Brand Manager", "United States", 1),
    # Human Resources & Recruitment
    ("Human Resources Manager", "United States", 2),
    ("Talent Acquisition Specialist", "United States", 1),
    # Sales & Business Development
    ("Business Development Manager", "United States", 2),
    ("Account Executive", "United States", 2),
    # Education
    ("Teacher", "United States", 2),
    ("Instructional Designer", "United States", 1),
    ("Academic Advisor", "United States", 1),
    # Logistics & Supply Chain
    ("Warehouse Operations Manager", "United States", 2),
    ("Logistics Coordinator", "United States", 2),
    ("Supply Chain Manager", "United States", 1),
    # Hospitality & Tourism
    ("Hotel Manager", "United States", 2),
    ("Event Coordinator", "United States", 1),
    ("Restaurant General Manager", "United States", 1),
    # Administration & Operations
    ("Executive Assistant", "United States", 2),
    ("Office Manager", "United States", 1),
    ("Operations Manager", "United States", 2),
    # Engineering & Construction
    ("Civil Engineer", "United States", 2),
    ("Construction Project Manager", "United States", 2),
    ("Mechanical Engineer", "United States", 2),
    ("Electrical Engineer", "United States", 1),
    # Legal & Professional Services
    ("Paralegal", "United States", 2),
    ("Corporate Attorney", "United States", 1),
    ("Compliance Officer", "United States", 1),
    # Customer Support
    ("Customer Support Specialist", "United States", 2),
    ("Customer Success Manager", "United States", 2),
    # IT & Software + experience levels (internship, entry-level, senior)
    ("Software Engineering Intern", "United States", 1),
    ("Entry Level Software Developer", "United States", 1),
    ("Senior Software Architect", "United States", 1),
    ("Data Engineering Intern", "United States", 1),
    ("Hybrid Software Engineer", "United States", 1),
    ("Remote Data Analyst", "United States", 1),
    # Missing US states for 51/51 (50 states + DC) coverage
    ("Software Engineer", "South Dakota", 1),
    ("Registered Nurse", "South Dakota", 1),
    ("Software Engineer", "Wyoming", 1),
    ("Registered Nurse", "Wyoming", 1),
]

JSEARCH_EXPANSION_QUERIES: List[str] = [
    "Teacher Education Coordinator",
    "Hotel Hospitality Manager",
    "Paralegal Legal Specialist",
    "Construction Project Manager",
    "Registered Nurse Healthcare",
    "Logistics Supply Chain Coordinator",
]


async def main() -> None:
    env = dotenv_values(BACKEND_DIR / ".env")
    adz_id = (settings.ADZUNA_APP_ID or env.get("ADZUNA_APP_ID") or "").strip()
    adz_key = (settings.ADZUNA_APP_KEY or env.get("ADZUNA_APP_KEY") or "").strip()
    js_key = (settings.JSEARCH_RAPIDAPI_KEY or env.get("JSEARCH_RAPIDAPI_KEY") or "").strip()

    engine = create_async_engine(f"sqlite+aiosqlite:///{DB_FILE.as_posix()}")
    sm = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)

    summary: List[Dict[str, Any]] = []

    try:
        async with httpx.AsyncClient(timeout=httpx.Timeout(40.0, connect=12.0), follow_redirects=True) as client:
            # 1. Greenhouse USA (expanded verified boards, higher cap)
            print("\n[1/7] Greenhouse USA (81 verified boards, max 200/board)...", flush=True)
            gh_s: Dict[str, Any] = {}
            gh_items = await fetch_greenhouse_usa(client, boards=GREENHOUSE_USA_BOARDS, max_per_board=200, concurrency=8, stats=gh_s)
            async with sm() as db:
                gh_p = await upsert_usa_jobs(db, gh_items, "greenhouse")
            summary.append({"provider": "Greenhouse ATS", "requests": gh_s["requests_made"], "raw": gh_s["raw_fetched"], "valid_usa": len(gh_items), **gh_p, "errors": gh_s["api_failures"], "boards_active": f"{gh_s['boards_active']}/{gh_s['boards_checked']}"})
            print("  GH:", summary[-1], flush=True)

            # 2. Ashby USA (expanded verified boards, higher cap)
            print("\n[2/7] Ashby USA (65 verified boards, max 160/board)...", flush=True)
            ab_s: Dict[str, Any] = {}
            ab_items = await fetch_ashby_usa(client, boards=ASHBY_USA_BOARDS, max_per_board=160, concurrency=8, stats=ab_s)
            async with sm() as db:
                ab_p = await upsert_usa_jobs(db, ab_items, "ashby")
            summary.append({"provider": "Ashby ATS", "requests": ab_s["requests_made"], "raw": ab_s["raw_fetched"], "valid_usa": len(ab_items), **ab_p, "errors": ab_s["api_failures"], "boards_active": f"{ab_s['boards_active']}/{ab_s['boards_checked']}"})
            print("  AB:", summary[-1], flush=True)

            # 3. Lever USA (expanded verified boards, higher cap)
            print("\n[3/7] Lever USA (35 boards, max 200/board)...", flush=True)
            lv_s: Dict[str, Any] = {}
            lv_items = await fetch_lever_usa(client, boards=LEVER_USA_BOARDS, max_per_board=200, concurrency=8, stats=lv_s)
            async with sm() as db:
                lv_p = await upsert_usa_jobs(db, lv_items, "lever")
            summary.append({"provider": "Lever ATS", "requests": lv_s["requests_made"], "raw": lv_s["raw_fetched"], "valid_usa": len(lv_items), **lv_p, "errors": lv_s["api_failures"], "boards_active": f"{lv_s['boards_active']}/{lv_s['boards_checked']}"})
            print("  LV:", summary[-1], flush=True)

            # 4. Workday USA (17 boards including Bank of America, Verizon, HP, Cigna, Humana; 12 pages = 240/board)
            print("\n[4/7] Workday USA (17 boards, max 240/board)...", flush=True)
            wd_s: Dict[str, Any] = {}
            wd_items = await fetch_workday_usa(client, boards=WORKDAY_USA_BOARDS, max_pages_per_board=12, page_size=20, concurrency=5, stats=wd_s)
            async with sm() as db:
                wd_p = await upsert_usa_jobs(db, wd_items, "workday")
            summary.append({"provider": "Workday ATS", "requests": wd_s["requests_made"], "raw": wd_s["raw_fetched"], "valid_usa": len(wd_items), **wd_p, "errors": wd_s["api_failures"], "boards_active": f"{wd_s['boards_active']}/{wd_s['boards_checked']}"})
            print("  WD:", summary[-1], flush=True)

            # 5. Adzuna USA (all 13 categories + levels + SD/WY)
            print("\n[5/7] Adzuna USA (45 queries, multi-page, SD/WY included)...", flush=True)
            az_items: List[Dict[str, Any]] = []
            az_tot = {"requests": 0, "raw": 0, "errors": 0, "rate_limits": 0, "quota": False}
            if adz_id and adz_key:
                for q, loc, mp in ADZUNA_EXPANSION_PLAN:
                    if az_tot["quota"]:
                        break
                    qs: Dict[str, Any] = {}
                    batch = await fetch_adzuna_usa(client, q, adz_id, adz_key, max_pages=mp, location=loc, results_per_page=50, request_delay=0.2, stats=qs)
                    az_items.extend(batch)
                    az_tot["requests"] += qs.get("requests_made", 0)
                    az_tot["raw"] += qs.get("raw_fetched", 0)
                    az_tot["errors"] += qs.get("api_failures", 0)
                    az_tot["rate_limits"] += qs.get("rate_limit_errors", 0)
                    if qs.get("quota_exhausted"):
                        az_tot["quota"] = True
                        break
                    await asyncio.sleep(0.15)
            async with sm() as db:
                az_p = await upsert_usa_jobs(db, az_items, "adzuna")
            summary.append({"provider": "Adzuna USA", **az_tot, "valid_usa": len(az_items), **az_p})
            print("  AZ:", summary[-1], flush=True)

            # 6. JSearch USA (6 targeted non-tech queries, leaves ~120+ monthly credits intact)
            print("\n[6/7] JSearch USA (6 targeted non-tech queries)...", flush=True)
            js_items: List[Dict[str, Any]] = []
            js_tot: Dict[str, Any] = {"requests": 0, "raw": 0, "errors": 0, "rate_limits": 0, "remaining": None, "quota": False}
            if js_key:
                for q in JSEARCH_EXPANSION_QUERIES:
                    if js_tot["quota"]:
                        break
                    qs = {}
                    batch = await fetch_jsearch_usa(client, q, js_key, num_pages=2, page=1, request_timeout=45.0, stats=qs)
                    js_items.extend(batch)
                    js_tot["requests"] += qs.get("requests_made", 0)
                    js_tot["raw"] += qs.get("raw_fetched", 0)
                    js_tot["errors"] += qs.get("api_failures", 0)
                    js_tot["rate_limits"] += qs.get("rate_limit_errors", 0)
                    if qs.get("ratelimit_remaining") is not None:
                        js_tot["remaining"] = qs["ratelimit_remaining"]
                    if qs.get("quota_exhausted"):
                        js_tot["quota"] = True
                        break
                    await asyncio.sleep(0.4)
            async with sm() as db:
                js_p = await upsert_usa_jobs(db, js_items, "jsearch")
            summary.append({"provider": "JSearch USA", **js_tot, "valid_usa": len(js_items), **js_p})
            print("  JS:", summary[-1], flush=True)

            # 7. Jooble USA (strict cooldown check)
            cd = _read_jooble_cooldown()
            now_naive = datetime.now(timezone.utc).replace(tzinfo=None)
            summary.append({
                "provider": "Jooble USA",
                "requests": 0,
                "status": "COOLDOWN" if (cd and cd > now_naive) else "READY",
                "cooldown_until": cd.isoformat() if cd else None,
            })
            print("  JB:", summary[-1], flush=True)
    finally:
        await engine.dispose()

    (BACKEND_DIR / ".usa_10k_expansion_report.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print("\n=== EXPANSION SUMMARY ===")
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    asyncio.run(main())
