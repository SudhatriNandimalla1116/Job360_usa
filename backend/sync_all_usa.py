r"""Independent & combined USA job sync across all configured Job360 providers.

Providers:
  - Greenhouse USA (public ATS API, no key required)
  - Lever USA (public ATS API, no key required, paginated)
  - Ashby USA (public job board API, no key required, secondaryLocations + comp)
  - Workday USA (public CXS API, no key required, offset pagination)
  - Adzuna USA (requires ADZUNA_APP_ID + ADZUNA_APP_KEY)
  - JSearch USA (requires JSEARCH_RAPIDAPI_KEY; strictly budgeted)
  - Jooble USA (requires JOOBLE_API_KEY; respects .jooble_usa_sync_state.json cooldown)

Usage:
  .\venv\Scripts\python.exe sync_all_usa.py
"""
from __future__ import annotations

import argparse
import asyncio
import json
import sqlite3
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
    is_india_job,
    is_usa_job,
)
from app.modules.jobs.service import JobService

DB_FILE = BACKEND_DIR / "job360_local.db"
JOOBLE_STATE_FILE = BACKEND_DIR / ".jooble_usa_sync_state.json"
REPORT_FILE = BACKEND_DIR / ".usa_sync_last_report.json"

USA_EXPANDED_QUERIES: Tuple[Tuple[str, str], ...] = (
    ("Software Engineering", "Software Engineer"),
    ("Full Stack Development", "Full Stack Developer"),
    ("Frontend", "Frontend Engineer"),
    ("Backend", "Backend Engineer"),
    ("Python", "Python Developer"),
    ("Java", "Java Developer"),
    ("AI & ML", "Machine Learning Engineer"),
    ("Data Science", "Data Scientist"),
    ("Data Analytics", "Data Analyst"),
    ("Cloud Computing", "Cloud Engineer"),
    ("DevOps & SRE", "DevOps SRE Engineer"),
    ("Cybersecurity", "Cybersecurity Engineer"),
    ("QA & Automation", "QA Automation Engineer"),
    ("Database Engineering", "Database Engineer"),
    ("Business Analyst", "Business Analyst"),
    ("Product Management", "Product Manager"),
    ("UI/UX Design", "UX UI Designer"),
    ("Finance & Accounting", "Financial Analyst Accountant"),
    ("Marketing & Sales", "Marketing Manager Sales"),
    ("HR & Operations", "Human Resources Operations"),
    ("Healthcare", "Healthcare Analyst"),
    ("Supply Chain & Logistics", "Supply Chain Logistics"),
)

ADZUNA_CITY_SWEEP: Tuple[Tuple[str, str], ...] = (
    ("Software Engineering", "New York, NY"),
    ("AI & ML", "San Francisco, CA"),
    ("Cloud Computing", "Seattle, WA"),
    ("Full Stack Development", "Austin, TX"),
    ("Data Science", "Chicago, IL"),
    ("Cybersecurity", "Washington, DC"),
    ("Product Management", "Boston, MA"),
    ("Healthcare", "Atlanta, GA"),
    ("Finance & Accounting", "Dallas, TX"),
    ("DevOps & SRE", "Denver, CO"),
)


def snapshot_db(db_path: Path = DB_FILE) -> Dict[str, int]:
    conn = sqlite3.connect(db_path)
    cur = conn.cursor()
    total_all = cur.execute("SELECT COUNT(*) FROM jobs").fetchone()[0]
    rows = cur.execute(
        "SELECT title, location, source_platform, source_url, deduplication_hash FROM jobs WHERE status='ACTIVE'"
    ).fetchall()
    conn.close()
    usa = [r for r in rows if is_usa_job(r[1] or "", title=r[0] or "")]
    ind = [r for r in rows if is_india_job(r[1] or "", title=r[0] or "")]
    jooble_usa = [r for r in usa if "jooble.org" in (r[3] or "").lower()]
    adzuna_usa = [r for r in usa if (r[2] or "").lower() == "adzuna usa" or "adzuna.com/land/ad/" in (r[3] or "").lower()]
    return {
        "total_all": total_all,
        "total_active": len(rows),
        "usa_active": len(usa),
        "india_active": len(ind),
        "jooble_usa_active": len(jooble_usa),
        "adzuna_usa_active": len(adzuna_usa),
        "unique_hashes": len(set(r[4] for r in rows)),
    }


def _jooble_cooldown_info() -> Tuple[bool, str]:
    if not JOOBLE_STATE_FILE.exists():
        return False, ""
    try:
        state = json.loads(JOOBLE_STATE_FILE.read_text(encoding="utf-8"))
        nxt = state.get("next_allowed_at_utc")
        if not nxt:
            return False, ""
        dt = datetime.fromisoformat(nxt.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        now = datetime.now(timezone.utc)
        if dt > now:
            return True, f"cooldown active until {dt.isoformat()} ({int((dt - now).total_seconds())}s left)"
        return False, ""
    except Exception:
        return False, ""


async def _persist(sm: async_sessionmaker[AsyncSession], items: List[Dict[str, Any]]) -> Dict[str, int]:
    p_stats: Dict[str, int] = {}
    if not items:
        return {"inserted": 0, "duplicates_skipped": 0, "country_skipped": 0}
    async with sm() as db:
        await JobService.persist_job_items(db, items, country_code="us", stats=p_stats)
    return {
        "inserted": p_stats.get("inserted", 0),
        "duplicates_skipped": p_stats.get("duplicates_skipped", 0),
        "country_skipped": p_stats.get("country_skipped", 0),
    }


async def run_all(
    adzuna_max_requests: int = 36,
    jsearch_max_requests: int = 10,
    jsearch_num_pages: int = 2,
    skip_jsearch: bool = False,
) -> Dict[str, Any]:
    env = dotenv_values(BACKEND_DIR / ".env")
    adzuna_id = (settings.ADZUNA_APP_ID or env.get("ADZUNA_APP_ID") or "").strip()
    adzuna_key = (settings.ADZUNA_APP_KEY or env.get("ADZUNA_APP_KEY") or "").strip()
    jooble_key = (settings.JOOBLE_API_KEY or env.get("JOOBLE_API_KEY") or "").strip()
    jsearch_key = (settings.JSEARCH_RAPIDAPI_KEY or env.get("JSEARCH_RAPIDAPI_KEY") or "").strip()

    before = snapshot_db(DB_FILE)
    print(f"DB BEFORE: {before}")

    engine = create_async_engine(f"sqlite+aiosqlite:///{DB_FILE.as_posix()}")
    sm = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)

    report_rows: List[Dict[str, Any]] = []

    try:
        async with httpx.AsyncClient(
            timeout=httpx.Timeout(30.0, connect=10.0),
            follow_redirects=True,
        ) as client:
            # 1. Greenhouse USA (public)
            print("\n[1/7] Fetching Greenhouse USA...")
            gh_stats: Dict[str, Any] = {}
            gh_items = await fetch_greenhouse_usa(client, boards=GREENHOUSE_USA_BOARDS, max_per_board=60, concurrency=6, stats=gh_stats)
            gh_p = await _persist(sm, gh_items)
            report_rows.append({
                "provider": "Greenhouse ATS",
                "configured": True,
                "requests": gh_stats["requests_made"],
                "remaining": "Unlimited (public)",
                "raw_returned": gh_stats["raw_fetched"],
                "valid_usa": len(gh_items),
                "inserted": gh_p["inserted"],
                "duplicates": gh_stats["skipped_duplicates"] + gh_p["duplicates_skipped"],
                "rejected": gh_stats["skipped_non_usa"] + gh_stats["skipped_expired"] + gh_stats["skipped_invalid"] + gh_p["country_skipped"],
                "errors": gh_stats["api_failures"],
                "boards_active": f"{gh_stats['boards_active']}/{gh_stats['boards_checked']}",
            })
            print(f"  Greenhouse done: {report_rows[-1]}")

            # 2. Lever USA (public)
            print("\n[2/7] Fetching Lever USA...")
            lv_stats: Dict[str, Any] = {}
            lv_items = await fetch_lever_usa(client, boards=LEVER_USA_BOARDS, max_per_board=80, concurrency=6, stats=lv_stats)
            lv_p = await _persist(sm, lv_items)
            report_rows.append({
                "provider": "Lever ATS",
                "configured": True,
                "requests": lv_stats["requests_made"],
                "remaining": "Unlimited (public)",
                "raw_returned": lv_stats["raw_fetched"],
                "valid_usa": len(lv_items),
                "inserted": lv_p["inserted"],
                "duplicates": lv_stats["skipped_duplicates"] + lv_p["duplicates_skipped"],
                "rejected": lv_stats["skipped_non_usa"] + lv_stats["skipped_expired"] + lv_stats["skipped_invalid"] + lv_p["country_skipped"],
                "errors": lv_stats["api_failures"],
                "boards_active": f"{lv_stats['boards_active']}/{lv_stats['boards_checked']}",
            })
            print(f"  Lever done: {report_rows[-1]}")

            # 3. Ashby USA (public)
            print("\n[3/7] Fetching Ashby USA...")
            ab_stats: Dict[str, Any] = {}
            ab_items = await fetch_ashby_usa(client, boards=ASHBY_USA_BOARDS, max_per_board=80, concurrency=6, stats=ab_stats)
            ab_p = await _persist(sm, ab_items)
            report_rows.append({
                "provider": "Ashby ATS",
                "configured": True,
                "requests": ab_stats["requests_made"],
                "remaining": "Unlimited (public)",
                "raw_returned": ab_stats["raw_fetched"],
                "valid_usa": len(ab_items),
                "inserted": ab_p["inserted"],
                "duplicates": ab_stats["skipped_duplicates"] + ab_p["duplicates_skipped"],
                "rejected": ab_stats["skipped_non_usa"] + ab_stats["skipped_expired"] + ab_stats["skipped_invalid"] + ab_p["country_skipped"],
                "errors": ab_stats["api_failures"],
                "boards_active": f"{ab_stats['boards_active']}/{ab_stats['boards_checked']}",
            })
            print(f"  Ashby done: {report_rows[-1]}")

            # 4. Workday USA (public CXS)
            print("\n[4/7] Fetching Workday USA...")
            wd_stats: Dict[str, Any] = {}
            wd_items = await fetch_workday_usa(client, boards=WORKDAY_USA_BOARDS, max_pages_per_board=3, page_size=20, concurrency=4, stats=wd_stats)
            wd_p = await _persist(sm, wd_items)
            report_rows.append({
                "provider": "Workday ATS",
                "configured": True,
                "requests": wd_stats["requests_made"],
                "remaining": "Unlimited (public)",
                "raw_returned": wd_stats["raw_fetched"],
                "valid_usa": len(wd_items),
                "inserted": wd_p["inserted"],
                "duplicates": wd_stats["skipped_duplicates"] + wd_p["duplicates_skipped"],
                "rejected": wd_stats["skipped_non_usa"] + wd_stats["skipped_expired"] + wd_stats["skipped_invalid"] + wd_p["country_skipped"],
                "errors": wd_stats["api_failures"],
                "boards_active": f"{wd_stats['boards_active']}/{wd_stats['boards_checked']}",
            })
            print(f"  Workday done: {report_rows[-1]}")

            # 5. Adzuna USA (configured API)
            print("\n[5/7] Fetching Adzuna USA...")
            adz_tot = {"requests": 0, "raw": 0, "valid": 0, "dup_api": 0, "non_usa": 0, "invalid": 0, "errors": 0, "quota": False}
            adz_collected: List[Dict[str, Any]] = []
            if adzuna_id and adzuna_key:
                adz_plan: List[Tuple[str, str, str, int]] = [
                    (cat, q, "United States", 1) for cat, q in USA_EXPANDED_QUERIES
                ] + [
                    (cat, cat, city, 1) for cat, city in ADZUNA_CITY_SWEEP
                ]
                for cat, q, loc, mp in adz_plan:
                    if adz_tot["requests"] >= adzuna_max_requests or adz_tot["quota"]:
                        break
                    q_stats: Dict[str, Any] = {}
                    batch = await fetch_adzuna_usa(
                        client,
                        query=q,
                        app_id=adzuna_id,
                        app_key=adzuna_key,
                        max_pages=mp,
                        location=loc,
                        results_per_page=50,
                        request_delay=0.25,
                        stats=q_stats,
                        category=cat,
                    )
                    adz_collected.extend(batch)
                    adz_tot["requests"] += q_stats.get("requests_made", 0)
                    adz_tot["raw"] += q_stats.get("raw_fetched", 0)
                    adz_tot["valid"] += len(batch)
                    adz_tot["dup_api"] += q_stats.get("skipped_duplicates", 0)
                    adz_tot["non_usa"] += q_stats.get("skipped_non_usa", 0)
                    adz_tot["invalid"] += q_stats.get("skipped_invalid", 0)
                    adz_tot["errors"] += q_stats.get("api_failures", 0)
                    if q_stats.get("quota_exhausted"):
                        adz_tot["quota"] = True
                        break
                    await asyncio.sleep(0.25)
            adz_p = await _persist(sm, adz_collected)
            report_rows.append({
                "provider": "Adzuna USA",
                "configured": bool(adzuna_id and adzuna_key),
                "requests": adz_tot["requests"],
                "remaining": "N/A (no header)",
                "raw_returned": adz_tot["raw"],
                "valid_usa": adz_tot["valid"],
                "inserted": adz_p["inserted"],
                "duplicates": adz_tot["dup_api"] + adz_p["duplicates_skipped"],
                "rejected": adz_tot["non_usa"] + adz_tot["invalid"] + adz_p["country_skipped"],
                "errors": adz_tot["errors"],
                "quota_exhausted": adz_tot["quota"],
            })
            print(f"  Adzuna done: {report_rows[-1]}")

            # 6. JSearch USA (configured RapidAPI, budgeted)
            print("\n[6/7] Fetching JSearch USA...")
            js_tot = {"requests": 0, "raw": 0, "valid": 0, "dup": 0, "non_usa": 0, "invalid": 0, "errors": 0, "rate_limits": 0, "quota": False, "remaining": None}
            js_collected: List[Dict[str, Any]] = []
            if jsearch_key and not skip_jsearch and jsearch_max_requests > 0:
                js_plan = [
                    ("Full Stack", "Full Stack Developer"),
                    ("Frontend", "Frontend Engineer"),
                    ("Backend", "Backend Engineer"),
                    ("Data Analytics", "Data Analyst"),
                    ("SRE", "Site Reliability Engineer"),
                    ("Business Analyst", "Business Analyst"),
                    ("Product Management", "Product Manager"),
                    ("Project Management", "Project Manager"),
                    ("Supply Chain", "Supply Chain Analyst"),
                    ("QA Automation", "QA Automation Engineer"),
                ]
                for cat, q in js_plan[:jsearch_max_requests]:
                    if js_tot["quota"]:
                        break
                    q_stats = {}
                    batch = await fetch_jsearch_usa(
                        client,
                        query=q,
                        api_key=jsearch_key,
                        num_pages=jsearch_num_pages,
                        page=1,
                        request_timeout=45.0,
                        stats=q_stats,
                        category=cat,
                    )
                    js_collected.extend(batch)
                    js_tot["requests"] += q_stats.get("requests_made", 0)
                    js_tot["raw"] += q_stats.get("raw_fetched", 0)
                    js_tot["valid"] += len(batch)
                    js_tot["non_usa"] += q_stats.get("skipped_non_usa", 0)
                    js_tot["invalid"] += q_stats.get("skipped_invalid", 0)
                    js_tot["errors"] += q_stats.get("api_failures", 0)
                    js_tot["rate_limits"] += q_stats.get("rate_limit_errors", 0)
                    if q_stats.get("ratelimit_remaining") is not None:
                        js_tot["remaining"] = q_stats["ratelimit_remaining"]
                    if q_stats.get("quota_exhausted"):
                        js_tot["quota"] = True
                        break
                    await asyncio.sleep(0.4)
            js_p = await _persist(sm, js_collected)
            report_rows.append({
                "provider": "JSearch USA",
                "configured": bool(jsearch_key),
                "requests": js_tot["requests"],
                "remaining": js_tot["remaining"] if js_tot["remaining"] is not None else "Skipped/Unchanged",
                "raw_returned": js_tot["raw"],
                "valid_usa": js_tot["valid"],
                "inserted": js_p["inserted"],
                "duplicates": js_p["duplicates_skipped"],
                "rejected": js_tot["non_usa"] + js_tot["invalid"] + js_p["country_skipped"],
                "errors": js_tot["errors"] + js_tot["rate_limits"],
                "quota_exhausted": js_tot["quota"],
            })
            print(f"  JSearch done: {report_rows[-1]}")

            # 7. Jooble USA (respect cooldown - NEVER call while cooldown active!)
            cooldown_active, note = _jooble_cooldown_info()
            report_rows.append({
                "provider": "Jooble USA",
                "configured": bool(jooble_key),
                "requests": 0,
                "remaining": "0 (daily quota)",
                "raw_returned": 0,
                "valid_usa": 0,
                "inserted": 0,
                "duplicates": 0,
                "rejected": 0,
                "errors": 0,
                "note": note if cooldown_active else "Ready (run sync_jooble_usa.py)",
            })
            print(f"\n[7/7] Jooble USA skipped: {report_rows[-1]['note']}")
    finally:
        await engine.dispose()

    after = snapshot_db(DB_FILE)
    summary = {
        "finished_at_utc": datetime.now(timezone.utc).isoformat(),
        "before": before,
        "after": after,
        "delta_usa": after["usa_active"] - before["usa_active"],
        "delta_india": after["india_active"] - before["india_active"],
        "delta_total_all": after["total_all"] - before["total_all"],
        "records_deleted": 0,
        "providers": report_rows,
    }
    REPORT_FILE.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print("\n=== FINAL SUMMARY ===")
    print(json.dumps(summary, indent=2))
    return summary


def main() -> None:
    parser = argparse.ArgumentParser(description="Maximize USA job fetching across all configured providers")
    parser.add_argument("--adzuna-max-requests", type=int, default=36)
    parser.add_argument("--jsearch-max-requests", type=int, default=10)
    parser.add_argument("--jsearch-num-pages", type=int, default=2)
    parser.add_argument("--skip-jsearch", action="store_true")
    args = parser.parse_args()

    asyncio.run(
        run_all(
            adzuna_max_requests=args.adzuna_max_requests,
            jsearch_max_requests=args.jsearch_max_requests,
            jsearch_num_pages=args.jsearch_num_pages,
            skip_jsearch=args.skip_jsearch,
        )
    )


if __name__ == "__main__":
    main()
