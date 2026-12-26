"""Deadline Parsing, Employer Availability Validation & Soft-Expiration Logic."""
from __future__ import annotations

import asyncio
import re
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from typing import Any, Dict, List, Optional, Tuple

import httpx
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.logging import logger
from app.modules.jobs.aggregators import is_india_job, is_usa_job
from app.modules.jobs.models import Job

# Unambiguous closed/expired markers (explicitly excludes boilerplate like "open until filled")
_CONFIRMED_CLOSED_RE = re.compile(
    r"(?<!until\s)(?<!until the\s)\b("
    r"no longer accepting applications|"
    r"this job (?:is|has) (?:expired|closed|been filled|no longer available)|"
    r"this position (?:is|has been) (?:filled(?!\s+by\b)|closed|no longer available)|"
    r"this role (?:is|has been) (?:filled(?!\s+by\b)|closed)|"
    r"applications? (?:are |is )?(?:now )?closed|"
    r"job posting (?:has )?expired|"
    r"posting is (?:now )?closed|"
    r"requisition (?:is )?closed|"
    r"job is no longer open"
    r")\b",
    re.IGNORECASE,
)

# Phrases that mean "still open until someone is hired" (never treat as closed!)
_STILL_OPEN_UNTIL_FILLED_RE = re.compile(
    r"\b(?:open|accepting(?:\s+applications)?|posted|active|remains?\s+open)\s+until(?:\s+the)?\s+(?:position|role|job|vacancy)\s+is\s+filled\b",
    re.IGNORECASE,
)

_DEADLINE_TEXT_RE = re.compile(
    r"\b(?:application\s+deadline|apply\s+by|closing\s+date|deadline\s+to\s+apply|applications?\s+close(?:s|d)?(?:\s+on)?)\s*[:\-]?\s*"
    r"([A-Za-z]+\s+\d{1,2},?\s+20\d{2}|20\d{2}-\d{2}-\d{2}|\d{1,2}/\d{1,2}/20\d{2})",
    re.IGNORECASE,
)

_PAGE_CLOSED_RE = re.compile(
    r"\b(no longer accepting applications|this job (?:is no longer available|has expired|has been filled|is closed)|"
    r"the job you are looking for is no longer open|job posting has expired|"
    r"sorry,\s*we couldn'?t find that page|position has been filled|applications are closed)\b",
    re.IGNORECASE,
)

_DATE_FORMATS = (
    "%B %d, %Y",
    "%b %d, %Y",
    "%B %d %Y",
    "%b %d %Y",
    "%Y-%m-%d",
    "%m/%d/%Y",
)


def utcnow_naive() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def parse_deadline_utc(raw_value: Any) -> Optional[datetime]:
    """Normalize provider deadline timestamps to UTC naive datetime. Never invents a date."""
    if raw_value is None or raw_value == "" or isinstance(raw_value, bool):
        return None
    if isinstance(raw_value, datetime):
        if raw_value.tzinfo is not None:
            return raw_value.astimezone(timezone.utc).replace(tzinfo=None)
        return raw_value
    if isinstance(raw_value, (int, float)):
        ts = float(raw_value)
        if ts > 1e12:
            ts /= 1000.0
        try:
            return datetime.fromtimestamp(ts, tz=timezone.utc).replace(tzinfo=None)
        except (OSError, OverflowError, ValueError):
            return None

    text = str(raw_value).strip()
    if not text:
        return None
    if text.isdigit():
        return parse_deadline_utc(int(text))

    # ISO-8601
    try:
        dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
        if dt.tzinfo is not None:
            dt = dt.astimezone(timezone.utc).replace(tzinfo=None)
        # Date-only ISO string defaults to end of day UTC so jobs remain open on their deadline day
        if len(text) == 10 and re.match(r"^\d{4}-\d{2}-\d{2}$", text):
            dt = dt.replace(hour=23, minute=59, second=59)
        return dt
    except ValueError:
        pass

    # RFC-2822
    try:
        dt = parsedate_to_datetime(text)
        if dt.tzinfo is not None:
            dt = dt.astimezone(timezone.utc).replace(tzinfo=None)
        return dt
    except (TypeError, ValueError):
        pass

    cleaned = re.sub(r"\s+", " ", text).strip().rstrip(".")
    for fmt in _DATE_FORMATS:
        try:
            dt = datetime.strptime(cleaned, fmt)
            return dt.replace(hour=23, minute=59, second=59)
        except ValueError:
            continue
    return None


def extract_deadline_from_text(description: str) -> Optional[datetime]:
    """Extract an unambiguous explicit application deadline date from JD text (never from posted_at)."""
    if not description:
        return None
    match = _DEADLINE_TEXT_RE.search(description)
    if not match:
        return None
    return parse_deadline_utc(match.group(1))


def has_confirmed_closed_text(title: str, description: str) -> Optional[str]:
    """Return matched closure phrase only when unambiguously closed (ignores 'open until filled')."""
    blob = f"{title or ''}\n{description or ''}"
    # Mask 'open until position is filled' boilerplate before checking
    masked = _STILL_OPEN_UNTIL_FILLED_RE.sub(" ", blob)
    m = _CONFIRMED_CLOSED_RE.search(masked)
    if m:
        return m.group(0).strip()[:120]
    return None


def evaluate_deadline_and_text(
    *,
    title: str,
    description: str,
    deadline: Optional[datetime],
    now: Optional[datetime] = None,
) -> Tuple[str, Optional[str]]:
    """Determine (availability_status, closure_reason) from explicit deadline & text evidence."""
    current = now or utcnow_naive()
    if deadline is not None and deadline < current:
        return "EXPIRED", f"deadline_passed:{deadline.isoformat()}Z"
    closed_phrase = has_confirmed_closed_text(title, description)
    if closed_phrase:
        return "CLOSED", f"employer_text:{closed_phrase}"
    return "ACTIVE", None


async def revalidate_usa_deadlines(
    db: AsyncSession,
    *,
    include_india: bool = False,
    batch_size: int = 500,
) -> Dict[str, int]:
    """Soft-update USA job statuses in safe keyset-paginated batches (zero deletes, low RAM)."""
    now = utcnow_naive()
    eff_batch = max(1, int(batch_size))
    last_id = None

    checked = 0
    expired = 0
    closed = 0
    deadlines_extracted = 0
    missing_deadlines = 0
    india_skipped = 0

    while True:
        stmt = select(Job).order_by(Job.job_id.asc()).limit(eff_batch)
        if last_id is not None:
            stmt = stmt.where(Job.job_id > last_id)
        batch = (await db.execute(stmt)).scalars().all()
        if not batch:
            break
        last_id = batch[-1].job_id

        for job in batch:
            if not include_india and not is_usa_job(job.location or "", title=job.title or ""):
                if is_india_job(job.location or "", title=job.title or ""):
                    india_skipped += 1
                continue
            checked += 1
            job.last_validated_at = now

            if job.application_deadline is None:
                parsed_dl = extract_deadline_from_text(job.description or "")
                if parsed_dl is not None:
                    job.application_deadline = parsed_dl
                    deadlines_extracted += 1
                else:
                    missing_deadlines += 1

            # Don't reopen previously confirmed closed jobs automatically here
            if job.availability_status == "CLOSED":
                continue

            new_status, reason = evaluate_deadline_and_text(
                title=job.title or "",
                description=job.description or "",
                deadline=job.application_deadline,
                now=now,
            )
            if new_status == "EXPIRED":
                job.availability_status = "EXPIRED"
                job.status = "CLOSED"
                job.closure_reason = reason
                expired += 1
            elif new_status == "CLOSED":
                job.availability_status = "CLOSED"
                job.status = "CLOSED"
                job.closure_reason = reason
                closed += 1
            elif job.availability_status in (None, ""):
                job.availability_status = "ACTIVE"

        await db.commit()
        db.expunge_all()
        await asyncio.sleep(0)

    stats = {
        "checked": checked,
        "expired": expired,
        "closed": closed,
        "deadlines_extracted": deadlines_extracted,
        "missing_deadlines": missing_deadlines,
        "india_skipped": india_skipped,
    }
    logger.info(f"revalidate_usa_deadlines | {stats}")
    return stats


async def check_url_availability(
    client: httpx.AsyncClient,
    url: str,
    timeout_s: float = 12.0,
    *,
    max_retries: int = 2,
    previous_failures: int = 0,
    min_consecutive_failures: int = 2,
) -> Tuple[str, Optional[str]]:
    """Probe an application URL with retries and consecutive-failure protection.

    Never closes a listing on a single temporary error or a single HTTP 404/410:
    returns ('UNKNOWN', 'http_404_pending_recheck') until previous_failures + 1 >= min_consecutive_failures.
    """
    if not url or not url.lower().startswith(("http://", "https://")):
        return "CLOSED", "invalid_url"
    last_reason = "probe_error"
    for attempt in range(max(0, max_retries) + 1):
        try:
            resp = await client.get(
                url,
                timeout=httpx.Timeout(timeout_s, connect=6.0),
                headers={"User-Agent": "Mozilla/5.0 (compatible; Job360Validator/1.0)"},
            )
            if resp.status_code in (404, 410):
                if (previous_failures + 1) >= max(1, min_consecutive_failures):
                    return "CLOSED", f"http_{resp.status_code}"
                return "UNKNOWN", f"http_{resp.status_code}_pending_recheck"
            if resp.status_code in (429, 500, 502, 503, 504):
                last_reason = f"http_{resp.status_code}"
                if attempt < max_retries:
                    await asyncio.sleep(min(4.0, 0.5 * (2 ** attempt)))
                    continue
                return "UNKNOWN", last_reason
            if resp.status_code in (401, 403):
                return "UNKNOWN", f"http_{resp.status_code}"
            if resp.status_code == 200:
                body_head = (resp.text or "")[:15000]
                if _PAGE_CLOSED_RE.search(body_head):
                    if (previous_failures + 1) >= max(1, min_consecutive_failures):
                        return "CLOSED", "page_confirmed_closed"
                    return "UNKNOWN", "page_closed_pending_recheck"
                return "ACTIVE", None
            return "UNKNOWN", f"http_{resp.status_code}"
        except (httpx.ReadTimeout, httpx.ConnectTimeout, httpx.ConnectError, httpx.RemoteProtocolError):
            last_reason = "network_timeout"
            if attempt < max_retries:
                await asyncio.sleep(min(4.0, 0.5 * (2 ** attempt)))
                continue
            return "UNKNOWN", last_reason
        except Exception:
            return "UNKNOWN", "probe_error"
    return "UNKNOWN", last_reason
