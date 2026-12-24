r"""Checkpointed, quota-safe Jooble USA job sync across all 21 categories and 17 US locations.

Usage:
    # Preview plan, DB baseline, and cooldown status without making API calls:
    .\venv\Scripts\python.exe sync_jooble_usa.py --dry-run

    # After daily quota resets, run a budgeted sync (safe to re-run; skips completed pairs):
    .\venv\Scripts\python.exe sync_jooble_usa.py --max-requests 500 --max-pages 2
"""
from __future__ import annotations

import argparse
import asyncio
import json
import sqlite3
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Tuple

import httpx
from dotenv import dotenv_values
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

BACKEND_DIR = Path(__file__).resolve().parent
if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))

from app.core.config import settings
from app.core.logging import logger
from app.modules.jobs.aggregators import (
    JOOBLE_USA_CATEGORY_QUERIES,
    JOOBLE_USA_LOCATIONS,
    fetch_jooble_usa,
    is_india_job,
    is_usa_job,
)
from app.modules.jobs.service import JobService

STATE_FILE = BACKEND_DIR / ".jooble_usa_sync_state.json"
DB_FILE = BACKEND_DIR / "job360_local.db"


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _parse_iso(raw: str | None) -> datetime | None:
    if not raw:
        return None
    try:
        dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    except ValueError:
        return None


def load_state(state_path: Path = STATE_FILE) -> Dict[str, Any]:
    if not state_path.exists():
        return {
            "next_allowed_at_utc": None,
            "completed": {},
            "query_totals": {},
            "history": [],
        }
    try:
        data = json.loads(state_path.read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            raise ValueError("State must be a JSON object")
        data.setdefault("next_allowed_at_utc", None)
        data.setdefault("completed", {})
        data.setdefault("query_totals", {})
        data.setdefault("history", [])
        return data
    except Exception as exc:
        logger.warning(f"Failed to read Jooble sync state ({exc}); starting fresh state.")
        return {
            "next_allowed_at_utc": None,
            "completed": {},
            "query_totals": {},
            "history": [],
        }


def save_state(state: Dict[str, Any], state_path: Path = STATE_FILE) -> None:
    state_path.write_text(json.dumps(state, indent=2), encoding="utf-8")


def build_jooble_plan(
    categories: List[Tuple[str, str]] | None = None,
    locations: List[str] | None = None,
    max_pages: int = 2,
) -> List[Dict[str, Any]]:
    """Build a breadth-first plan covering all 21 categories x 17 US locations.

    Order maximizes unique jobs per API request:
    1. Nationwide ('United States') page 1 across all 21 categories.
    2. Nationwide ('United States') page 2+ across all 21 categories.
    3. City/state hubs page 1 interleaved across all 21 categories.
    4. City/state hubs page 2+ interleaved across all 21 categories.
    """
    cats = list(categories or JOOBLE_USA_CATEGORY_QUERIES)
    locs = list(locations or JOOBLE_USA_LOCATIONS)
    safe_pages = max(1, int(max_pages))
    plan: List[Dict[str, Any]] = []

    national_locs = [loc for loc in locs if loc.strip().lower() == "united states"]
    regional_locs = [loc for loc in locs if loc.strip().lower() != "united states"]

    for page in range(1, safe_pages + 1):
        for loc in national_locs:
            for category, query in cats:
                plan.append(
                    {
                        "key": f"{query.strip().lower()}|{loc.strip().lower()}|p{page}",
                        "pair_key": f"{query.strip().lower()}|{loc.strip().lower()}",
                        "category": category,
                        "query": query,
                        "location": loc,
                        "page": page,
                    }
                )

    for page in range(1, safe_pages + 1):
        for category, query in cats:
            for loc in regional_locs:
                plan.append(
                    {
                        "key": f"{query.strip().lower()}|{loc.strip().lower()}|p{page}",
                        "pair_key": f"{query.strip().lower()}|{loc.strip().lower()}",
                        "category": category,
                        "query": query,
                        "location": loc,
                        "page": page,
                    }
                )

    return plan


def snapshot_db(db_path: Path = DB_FILE) -> Dict[str, int]:
    conn = sqlite3.connect(db_path)
    cur = conn.cursor()
    rows = cur.execute(
        "SELECT title, location, source_platform, source_url, deduplication_hash FROM jobs WHERE status='ACTIVE'"
    ).fetchall()
    conn.close()
    usa = [r for r in rows if is_usa_job(r[1] or "", title=r[0] or "")]
    ind = [r for r in rows if is_india_job(r[1] or "", title=r[0] or "")]
    jooble_usa = [
        r for r in usa if "jooble.org" in (r[3] or "").lower() or "jooble" in (r[2] or "").lower()
    ]
    return {
        "total_active": len(rows),
        "usa_active": len(usa),
        "india_active": len(ind),
        "jooble_usa_active": len(jooble_usa),
        "unique_hashes": len(set(r[4] for r in rows)),
    }


def _is_task_fresh(entry: Dict[str, Any] | None, refresh_days: int, now: datetime) -> bool:
    if not entry:
        return False
    ts = _parse_iso(entry.get("completed_at_utc"))
    if ts is None:
        return False
    return (now - ts) < timedelta(days=refresh_days)


async def run_sync(
    max_requests: int = 500,
    max_pages: int = 2,
    results_per_page: int = 100,
    request_delay: float = 0.5,
    refresh_days: int = 7,
    dry_run: bool = False,
    ignore_cooldown: bool = False,
    db_path: Path = DB_FILE,
    state_path: Path = STATE_FILE,
) -> Dict[str, Any]:
    now = _utc_now()
    state = load_state(state_path)
    plan = build_jooble_plan(max_pages=max_pages)

    pending: List[Dict[str, Any]] = []
    skipped_completed = 0
    skipped_exhausted_pages = 0
    for task in plan:
        if _is_task_fresh(state["completed"].get(task["key"]), refresh_days, now):
            skipped_completed += 1
            continue
        known_total = state["query_totals"].get(task["pair_key"])
        if task["page"] > 1 and isinstance(known_total, int) and known_total > 0:
            if (task["page"] - 1) * results_per_page >= known_total:
                skipped_exhausted_pages += 1
                continue
        pending.append(task)

    cooldown_dt = _parse_iso(state.get("next_allowed_at_utc"))
    cooldown_active = bool(cooldown_dt and cooldown_dt > now and not ignore_cooldown)
    before = snapshot_db(db_path)

    print("=== Jooble USA Sync Plan ===")
    print(f"Categories: {len(JOOBLE_USA_CATEGORY_QUERIES)} | Locations: {len(JOOBLE_USA_LOCATIONS)}")
    print(f"Total planned requests (max_pages={max_pages}): {len(plan)}")
    print(f"Skipped (fresh < {refresh_days}d): {skipped_completed} | Skipped (past totalCount): {skipped_exhausted_pages}")
    print(f"Pending requests: {len(pending)} | Request budget cap: {max_requests}")
    print(f"Next allowed UTC: {state.get('next_allowed_at_utc') or 'Now'} | Cooldown active: {cooldown_active}")
    print(f"DB BEFORE: {before}")

    if dry_run:
        print("\nNext 10 planned tasks:")
        for t in pending[:10]:
            print(f"  - [{t['category']}] '{t['query']}' @ '{t['location']}' (page {t['page']})")
        return {"dry_run": True, "pending": len(pending), "cooldown_active": cooldown_active, "before": before}

    if cooldown_active and cooldown_dt is not None:
        wait_sec = int((cooldown_dt - now).total_seconds())
        print(f"\nABORTED: Jooble daily quota cooldown is active ({wait_sec}s remaining until {cooldown_dt.isoformat()}).")
        return {"aborted_cooldown": True, "retry_after_seconds": wait_sec, "before": before}

    env = dotenv_values(BACKEND_DIR / ".env")
    api_key = (settings.JOOBLE_API_KEY or env.get("JOOBLE_API_KEY") or "").strip()
    if not api_key:
        raise RuntimeError("JOOBLE_API_KEY is missing in backend/.env")

    totals = {
        "requested": 0,
        "returned": 0,
        "valid_usa": 0,
        "filtered_non_usa": 0,
        "invalid": 0,
        "duplicates_api": 0,
        "duplicates_db": 0,
        "country_skipped_db": 0,
        "inserted": 0,
        "api_failures": 0,
        "rate_limit_errors": 0,
        "quota_exhausted": False,
        "stop_reason": "completed",
    }

    engine = create_async_engine(f"sqlite+aiosqlite:///{db_path.as_posix()}")
    sm = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)

    try:
        async with httpx.AsyncClient(
            timeout=httpx.Timeout(30.0, connect=10.0),
            follow_redirects=True,
        ) as client:
            for task in pending:
                if totals["requested"] >= max_requests:
                    totals["stop_reason"] = "budget_reached"
                    break

                q_stats: Dict[str, Any] = {}
                # Call fetch_jooble_usa with explicit single page so checkpointing is exact per request
                # Note: fetch_jooble_usa accepts max_pages; for page>1 we call page directly via small helper
                if task["page"] == 1:
                    items = await fetch_jooble_usa(
                        client,
                        query=task["query"],
                        api_key=api_key,
                        max_pages=1,
                        location=task["location"],
                        results_per_page=results_per_page,
                        request_delay=0.0,
                        stats=q_stats,
                        category=task["category"],
                    )
                else:
                    # Use fetch_jooble_usa up to page N? No—send exact single page request to avoid re-fetching page 1!
                    items = await _fetch_exact_page(
                        client,
                        api_key=api_key,
                        query=task["query"],
                        location=task["location"],
                        page=task["page"],
                        results_per_page=results_per_page,
                        category=task["category"],
                        stats=q_stats,
                    )

                totals["requested"] += q_stats.get("requests_made", 0)
                totals["returned"] += q_stats.get("raw_fetched", 0)
                totals["valid_usa"] += len(items)
                totals["filtered_non_usa"] += q_stats.get("skipped_non_usa", 0)
                totals["invalid"] += q_stats.get("skipped_invalid", 0)
                totals["duplicates_api"] += q_stats.get("skipped_duplicates", 0)
                totals["api_failures"] += q_stats.get("api_failures", 0)
                totals["rate_limit_errors"] += q_stats.get("rate_limit_errors", 0)

                persist_stats: Dict[str, Any] = {}
                if items:
                    async with sm() as db:
                        await JobService.persist_job_items(db, items, country_code="us", stats=persist_stats)
                    totals["inserted"] += persist_stats.get("inserted", 0)
                    totals["duplicates_db"] += persist_stats.get("duplicates_skipped", 0)
                    totals["country_skipped_db"] += persist_stats.get("country_skipped", 0)

                if q_stats.get("total_count", 0) > 0:
                    state["query_totals"][task["pair_key"]] = int(q_stats["total_count"])

                logger.info(
                    f"[JoobleSync] [{task['category']}] {task['query']} @ {task['location']} p{task['page']} | "
                    f"requested={q_stats.get('requests_made', 0)} returned={q_stats.get('raw_fetched', 0)} "
                    f"filtered={q_stats.get('skipped_non_usa', 0) + q_stats.get('skipped_invalid', 0)} "
                    f"dup_api={q_stats.get('skipped_duplicates', 0)} "
                    f"dup_db={persist_stats.get('duplicates_skipped', 0)} "
                    f"inserted={persist_stats.get('inserted', 0)} "
                    f"totalCount={q_stats.get('total_count', 0)}"
                )

                if q_stats.get("quota_exhausted"):
                    totals["quota_exhausted"] = True
                    totals["stop_reason"] = "quota_exhausted"
                    retry_sec = int(q_stats.get("retry_after_seconds") or 3600)
                    state["next_allowed_at_utc"] = (_utc_now() + timedelta(seconds=retry_sec)).isoformat()
                    save_state(state, state_path)
                    break

                if q_stats.get("api_failures", 0) == 0 and q_stats.get("rate_limit_errors", 0) == 0:
                    state["completed"][task["key"]] = {
                        "category": task["category"],
                        "query": task["query"],
                        "location": task["location"],
                        "page": task["page"],
                        "completed_at_utc": _utc_now().isoformat(),
                        "raw_fetched": q_stats.get("raw_fetched", 0),
                        "total_count": q_stats.get("total_count", 0),
                        "valid_usa": len(items),
                        "filtered_non_usa": q_stats.get("skipped_non_usa", 0),
                        "invalid": q_stats.get("skipped_invalid", 0),
                        "duplicates_api": q_stats.get("skipped_duplicates", 0),
                        "duplicates_db": persist_stats.get("duplicates_skipped", 0),
                        "inserted": persist_stats.get("inserted", 0),
                    }
                    save_state(state, state_path)

                if request_delay > 0:
                    await asyncio.sleep(request_delay)
    finally:
        await engine.dispose()

    after = snapshot_db(db_path)
    run_summary = {
        "finished_at_utc": _utc_now().isoformat(),
        "before": before,
        "after": after,
        "delta_usa": after["usa_active"] - before["usa_active"],
        "delta_jooble_usa": after["jooble_usa_active"] - before["jooble_usa_active"],
        **totals,
    }
    state["history"].append(run_summary)
    state["history"] = state["history"][-20:]
    save_state(state, state_path)

    print("\n=== Jooble USA Sync Summary ===")
    print(json.dumps(run_summary, indent=2))
    return run_summary


async def _fetch_exact_page(
    client: httpx.AsyncClient,
    api_key: str,
    query: str,
    location: str,
    page: int,
    results_per_page: int,
    category: str,
    stats: Dict[str, Any],
) -> List[Dict[str, Any]]:
    """Fetch a single Jooble USA page (>1) directly with full normalization, validation, and quota checks."""
    import re
    from app.modules.jobs.aggregators import (
        _normalize_apply_url,
        _normalize_usa_location,
        _normalize_whitespace,
        _parse_jooble_salary,
        _redact_secret,
        parse_posted_at,
        strip_html,
    )

    stats.setdefault("requests_made", 0)
    stats.setdefault("raw_fetched", 0)
    stats.setdefault("valid_usa", 0)
    stats.setdefault("skipped_non_usa", 0)
    stats.setdefault("skipped_duplicates", 0)
    stats.setdefault("skipped_invalid", 0)
    stats.setdefault("api_failures", 0)
    stats.setdefault("rate_limit_errors", 0)
    stats.setdefault("quota_exhausted", False)
    stats.setdefault("retry_after_seconds", None)
    stats.setdefault("total_count", 0)

    endpoint = f"https://jooble.org/api/{api_key}"
    try:
        stats["requests_made"] += 1
        resp = await client.post(
            endpoint,
            json={
                "keywords": query,
                "location": location,
                "page": page,
                "ResultOnPage": max(1, min(100, results_per_page)),
                "companysearch": False,
            },
            timeout=httpx.Timeout(30.0, connect=10.0),
        )
        if resp.status_code == 429:
            stats["rate_limit_errors"] += 1
            retry_raw = (resp.headers.get("retry-after") or "").strip()
            retry_sec = int(retry_raw) if retry_raw.isdigit() else None
            stats["quota_exhausted"] = True
            stats["retry_after_seconds"] = retry_sec
            logger.warning(f"Jooble USA quota exhausted ({query} @ {location}, p{page}): retry_after={retry_sec}s")
            return []
        if resp.status_code != 200:
            stats["api_failures"] += 1
            logger.warning(f"Jooble USA HTTP {resp.status_code} ({query} @ {location}, p{page})")
            return []
        data = resp.json()
    except Exception as exc:
        stats["api_failures"] += 1
        logger.warning(f"Jooble USA request error ({query} @ {location}, p{page}): {_redact_secret(repr(exc), api_key)}")
        return []

    jobs = data.get("jobs") or []
    try:
        stats["total_count"] = int(data.get("totalCount") or 0)
    except (TypeError, ValueError):
        stats["total_count"] = 0
    stats["raw_fetched"] += len(jobs)

    items: List[Dict[str, Any]] = []
    seen_ids: set[str] = set()
    seen_urls: set[str] = set()
    seen_keys: set[str] = set()
    for job in jobs:
        if not isinstance(job, dict):
            continue
        raw_id = str(job.get("id") or "").strip()
        source_url = _normalize_apply_url(job.get("link"))
        title = _normalize_whitespace(strip_html(job.get("title") or ""))
        if (not source_url and not raw_id) or not title:
            stats["skipped_invalid"] += 1
            continue
        company = _normalize_whitespace(strip_html(job.get("company") or "")) or "Company"
        raw_location = _normalize_whitespace(strip_html(job.get("location") or ""))
        description = strip_html(job.get("snippet") or title)
        is_remote = "remote" in f"{title} {raw_location}".lower()
        if not is_usa_job(raw_location, "", title, is_remote=is_remote, description=description):
            stats["skipped_non_usa"] += 1
            continue
        location_norm = _normalize_usa_location(raw_location)
        norm_url = source_url.lower().split("?", 1)[0].rstrip("/") if source_url else ""
        canon_key = (
            f"{re.sub(r'[^a-z0-9]+', ' ', company.lower()).strip()}|"
            f"{re.sub(r'[^a-z0-9]+', ' ', title.lower()).strip()}|"
            f"{re.sub(r'[^a-z0-9]+', ' ', location_norm.lower()).strip()}"
        )
        if (raw_id and raw_id in seen_ids) or (norm_url and norm_url in seen_urls) or canon_key in seen_keys:
            stats["skipped_duplicates"] += 1
            continue
        if raw_id:
            seen_ids.add(raw_id)
        if norm_url:
            seen_urls.add(norm_url)
        seen_keys.add(canon_key)
        s_min, s_max = _parse_jooble_salary(job.get("salary"))
        items.append(
            {
                "company": company,
                "domain": "",
                "source_name": _normalize_whitespace(strip_html(job.get("source") or "")) or "Jooble USA",
                "source_type": "API",
                "title": title,
                "location": location_norm,
                "is_remote": is_remote,
                "salary_min": s_min,
                "salary_max": s_max,
                "source_url": source_url or "https://jooble.org",
                "description": description[:3500],
                "posted_at": parse_posted_at(job.get("updated")),
                "category": category,
            }
        )

    stats["valid_usa"] += len(items)
    return items


def main() -> None:
    parser = argparse.ArgumentParser(description="Checkpointed Jooble USA sync")
    parser.add_argument("--max-requests", type=int, default=500)
    parser.add_argument("--max-pages", type=int, default=2)
    parser.add_argument("--results-per-page", type=int, default=100)
    parser.add_argument("--delay", type=float, default=0.5)
    parser.add_argument("--refresh-days", type=int, default=7)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--ignore-cooldown", action="store_true")
    args = parser.parse_args()

    asyncio.run(
        run_sync(
            max_requests=args.max_requests,
            max_pages=args.max_pages,
            results_per_page=args.results_per_page,
            request_delay=args.delay,
            refresh_days=args.refresh_days,
            dry_run=args.dry_run,
            ignore_cooldown=args.ignore_cooldown,
        )
    )


if __name__ == "__main__":
    main()
