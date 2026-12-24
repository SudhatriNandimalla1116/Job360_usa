"""India-Only Multi-Portal Job Aggregators & Timestamp Parsers."""
import asyncio
import html
import re
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from typing import Any, Dict, List, Optional, Tuple

import httpx
import pybreaker

from app.core.logging import logger

# Circuit breakers prevent one failing external portal from blocking the sync pipeline
_aggregator_breaker = pybreaker.CircuitBreaker(fail_max=5, reset_timeout=60)

INDIA_LOCATIONS = (
    "india",
    "bengaluru",
    "bangalore",
    "hyderabad",
    "pune",
    "mumbai",
    "navi mumbai",
    "thane",
    "delhi",
    "new delhi",
    "ncr",
    "noida",
    "greater noida",
    "gurgaon",
    "gurugram",
    "chennai",
    "kolkata",
    "ahmedabad",
    "jaipur",
    "chandigarh",
    "kochi",
    "cochin",
    "thiruvananthapuram",
    "trivandrum",
    "indore",
    "bhopal",
    "nagpur",
    "surat",
    "vadodara",
    "coimbatore",
    "lucknow",
    "bhubaneswar",
    "visakhapatnam",
    "vizag",
    "mysuru",
    "mysore",
    "mohali",
    "patna",
    "guwahati",
    "pan india",
    "karnataka",
    "maharashtra",
    "tamil nadu",
    "telangana",
    "uttar pradesh",
    "haryana",
    "west bengal",
    "gujarat",
    "kerala",
    "rajasthan",
)

NON_INDIA_MARKERS = (
    "united states",
    "usa",
    "u.s.",
    "us-remote",
    "us remote",
    "remote-us",
    "us",
    "uk-remote",
    "eu-remote",
    "apac",
    "latam",
    "san francisco",
    "new york",
    "seattle",
    "austin",
    "boston",
    "los angeles",
    "chicago",
    "united kingdom",
    "london",
    "manchester",
    "canada",
    "toronto",
    "vancouver",
    "germany",
    "berlin",
    "munich",
    "france",
    "paris",
    "netherlands",
    "amsterdam",
    "australia",
    "sydney",
    "melbourne",
    "singapore",
    "dubai",
    "united arab emirates",
    "uae",
    "europe",
    "emea",
    "north america",
    "latin america",
    "us only",
    "uk only",
    "eu only",
    "canada only",
    "remote - us",
    "remote (us)",
)

GREENHOUSE_INDIA_BOARDS = (
    "razorpay",
    "browserstack",
    "postman",
    "chargebee",
    "databricks",
    "stripe",
    "phonepe",
    "groww",
    "urbancompany",
    "gitlab",
    "coinbase",
    "notion",
)

LEVER_INDIA_BOARDS = (
    "meesho",
    "cred",
    "hevodata",
)

_HTML_TAG_RE = re.compile(r"<[^>]+>")
_WHITESPACE_RE = re.compile(r"[ \t]+")
_NEWLINE_RE = re.compile(r"\n{3,}")
_RELATIVE_TIME_RE = re.compile(
    r"(\d+)\+?\s*(minute|min|hour|hr|day|week|month)s?\s*ago",
    re.IGNORECASE,
)


def strip_html(raw: Optional[str]) -> str:
    """Convert HTML (including double-escaped ATS entities) to clean plain text."""
    if not raw:
        return ""
    text = html.unescape(html.unescape(raw))
    text = re.sub(r"<(br|p|div|li|tr|h[1-6])[^>]*>", "\n", text, flags=re.IGNORECASE)
    text = _HTML_TAG_RE.sub(" ", text)
    text = html.unescape(text)
    text = _WHITESPACE_RE.sub(" ", text)
    text = "\n".join(line.strip() for line in text.splitlines())
    text = _NEWLINE_RE.sub("\n\n", text)
    return text.strip()


def _contains_word_or_phrase(haystack: str, phrases: Tuple[str, ...]) -> bool:
    for phrase in phrases:
        if re.search(rf"(?<![a-z0-9]){re.escape(phrase)}(?![a-z0-9])", haystack):
            return True
    return False


def is_india_job(location: str, title: str = "", description: str = "") -> bool:
    """Return True only when the job is located in India or explicitly hiring in India."""
    loc_low = (location or "").strip().lower()
    if not loc_low:
        return False

    has_explicit_india = _contains_word_or_phrase(loc_low, ("india", "bharat"))
    has_non_india = _contains_word_or_phrase(loc_low, NON_INDIA_MARKERS)

    # Explicit non-India country/region markers take precedence over ambiguous bare city names
    # (e.g., "Delhi, LA, United States" must not match "delhi" in INDIA_LOCATIONS).
    if has_non_india and not has_explicit_india:
        return False

    if _contains_word_or_phrase(loc_low, INDIA_LOCATIONS):
        return True

    # For generic remote strings ("Remote", "Work from home"), check title (not footer boilerplate)
    if "remote" in loc_low or "work from home" in loc_low or "anywhere" in loc_low:
        title_low = (title or "").lower()
        return _contains_word_or_phrase(title_low, INDIA_LOCATIONS)

    return False

USA_COUNTRY_CODES = ("US", "USA")

JSEARCH_TECHNICAL_QUERIES: Tuple[Tuple[str, str], ...] = (
    ("Software", "Software Engineer"),
    ("Python", "Python Developer"),
    ("Java", "Java Developer"),
    ("AI/ML", "AI ML Engineer"),
    ("Data Science", "Data Scientist"),
    ("Cloud", "Cloud Engineer"),
    ("DevOps", "DevOps Engineer"),
    ("Cybersecurity", "Cybersecurity Analyst"),
    ("Frontend", "Frontend Developer"),
    ("Backend", "Backend Developer"),
    ("QA", "QA Engineer"),
    ("Database", "Database Administrator"),
)

JSEARCH_NON_TECHNICAL_QUERIES: Tuple[Tuple[str, str], ...] = (
    ("HR", "Human Resources Specialist"),
    ("Marketing", "Marketing Specialist"),
    ("Sales", "Sales Representative"),
    ("Accounting", "Accountant"),
    ("Finance", "Financial Analyst"),
    ("Customer Support", "Customer Support Specialist"),
    ("Operations", "Operations Coordinator"),
    ("Administration", "Administrative Assistant"),
    ("Recruitment", "Recruiter"),
    ("Design", "UX UI Designer"),
    ("Healthcare", "Healthcare Administrator"),
    ("Logistics", "Logistics Coordinator"),
)

JSEARCH_USA_DEFAULT_QUERIES: Tuple[str, ...] = tuple(
    q for _, q in (*JSEARCH_TECHNICAL_QUERIES, *JSEARCH_NON_TECHNICAL_QUERIES)
)

_SALARY_PERIOD_MULTIPLIERS = {
    "hour": 2080.0,
    "hourly": 2080.0,
    "day": 260.0,
    "daily": 260.0,
    "week": 52.0,
    "weekly": 52.0,
    "month": 12.0,
    "monthly": 12.0,
    "year": 1.0,
    "yearly": 1.0,
    "annual": 1.0,
}


def _normalize_whitespace(value: Optional[str]) -> str:
    return re.sub(r"\s+", " ", (value or "")).strip()


def _normalize_salary_annual(value: Any, period: Optional[str] = None) -> Optional[float]:
    """Normalize numeric salary values to annualized USD amounts when a period is provided."""
    if value is None or value == "" or isinstance(value, bool):
        return None
    try:
        amount = float(value)
    except (TypeError, ValueError):
        return None
    if amount <= 0 or amount != amount:  # reject non-positive and NaN
        return None
    period_key = (period or "").strip().lower()
    multiplier = _SALARY_PERIOD_MULTIPLIERS.get(period_key, 1.0)
    annual = amount * multiplier
    if annual <= 0 or annual > 10_000_000:
        return None
    return round(annual, 2)


def _normalize_apply_url(raw_url: Any, fallback: str = "") -> str:
    """Return a clean http(s) application URL or fallback."""
    for candidate in (raw_url, fallback):
        url = _normalize_whitespace(str(candidate or ""))
        if url.lower().startswith(("http://", "https://")):
            return url
    return ""


def _redact_secret(text: str, secret: str) -> str:
    if not secret:
        return text
    return text.replace(secret, "[REDACTED]")

US_STATE_CODES = (
    "al", "ak", "az", "ar", "ca", "co", "ct", "de", "fl", "ga",
    "hi", "id", "il", "in", "ia", "ks", "ky", "la", "me", "md",
    "ma", "mi", "mn", "ms", "mo", "mt", "ne", "nv", "nh", "nj",
    "nm", "ny", "nc", "nd", "oh", "ok", "or", "pa", "ri", "sc",
    "sd", "tn", "tx", "ut", "vt", "va", "wa", "wv", "wi", "wy",
    "dc",
)

US_STATE_NAMES = (
    "alabama", "alaska", "arizona", "arkansas", "california", "colorado",
    "connecticut", "delaware", "florida", "georgia", "hawaii", "idaho",
    "illinois", "indiana", "iowa", "kansas", "kentucky", "louisiana",
    "maine", "maryland", "massachusetts", "michigan", "minnesota",
    "mississippi", "missouri", "montana", "nebraska", "nevada",
    "new hampshire", "new jersey", "new mexico", "new york",
    "north carolina", "north dakota", "ohio", "oklahoma", "oregon",
    "pennsylvania", "rhode island", "south carolina", "south dakota",
    "tennessee", "texas", "utah", "vermont", "virginia", "washington",
    "west virginia", "wisconsin", "wyoming", "district of columbia",
)

JOOBLE_USA_CATEGORY_QUERIES: Tuple[Tuple[str, str], ...] = (
    ("Software Engineering", "Software Engineer"),
    ("Full Stack Development", "Full Stack Developer"),
    ("AI & Machine Learning", "AI Machine Learning Engineer"),
    ("Data Science", "Data Scientist"),
    ("Cloud & DevOps", "Cloud DevOps Engineer"),
    ("Cybersecurity", "Cybersecurity Engineer"),
    ("QA & Testing", "QA Automation Engineer"),
    ("Business Analyst", "Business Analyst"),
    ("Product Management", "Product Manager"),
    ("Frontend Engineering", "Frontend Developer"),
    ("Backend Engineering", "Backend Engineer"),
    ("Project Management", "Project Manager"),
    ("UI/UX Design", "UX UI Designer"),
    ("Finance", "Financial Analyst"),
    ("Accounting", "Accountant"),
    ("Marketing", "Marketing Manager"),
    ("Sales", "Account Executive"),
    ("HR & Recruitment", "Technical Recruiter"),
    ("Operations", "Operations Manager"),
    ("Healthcare", "Healthcare Analyst"),
    ("Supply Chain & Logistics", "Supply Chain Analyst"),
)

JOOBLE_USA_LOCATIONS: Tuple[str, ...] = (
    "United States",
    "New York, NY",
    "San Francisco, CA",
    "Seattle, WA",
    "Austin, TX",
    "Chicago, IL",
    "Boston, MA",
    "Los Angeles, CA",
    "Denver, CO",
    "Atlanta, GA",
    "Dallas, TX",
    "Washington, DC",
    "Raleigh, NC",
    "California",
    "Texas",
    "Florida",
    "Virginia",
)

_JOOBLE_SALARY_RE = re.compile(
    r"(?P<low>\$?\s*\d[\d,]*(?:\.\d+)?)\s*(?P<low_k>[kK])?"
    r"(?:\s*(?:-|–|—|to)\s*(?P<high>\$?\s*\d[\d,]*(?:\.\d+)?)\s*(?P<high_k>[kK])?)?",
)


def _parse_jooble_salary(raw_salary: Any) -> Tuple[Optional[float], Optional[float]]:
    """Parse Jooble USD salary strings like '$150k - $220k' or '$45 - $60 per hour'."""
    text = _normalize_whitespace(str(raw_salary or ""))
    if not text or any(sym in text for sym in ("£", "€", "₹", "CA$", "A$", "CHF")):
        return None, None
    low_text = text.lower()
    period: Optional[str] = None
    if any(tok in low_text for tok in ("/hr", "per hour", "an hour", "hourly")):
        period = "hour"
    elif any(tok in low_text for tok in ("/day", "per day", "daily")):
        period = "day"
    elif any(tok in low_text for tok in ("/wk", "per week", "weekly")):
        period = "week"
    elif any(tok in low_text for tok in ("/mo", "per month", "monthly")):
        period = "month"
    else:
        period = "year"

    match = _JOOBLE_SALARY_RE.search(text)
    if not match:
        return None, None

    def _to_num(raw_num: Optional[str], suffix_k: Optional[str]) -> Optional[float]:
        if not raw_num:
            return None
        cleaned = raw_num.replace("$", "").replace(",", "").strip()
        try:
            val = float(cleaned)
        except ValueError:
            return None
        if suffix_k:
            val *= 1000.0
        return _normalize_salary_annual(val, period)

    high_k = match.group("high_k")
    low_k = match.group("low_k") or (
        high_k if match.group("high") and float(match.group("low").replace("$", "").replace(",", "").strip() or 0) < 1000 else None
    )
    low_val = _to_num(match.group("low"), low_k)
    high_val = _to_num(match.group("high"), high_k)

    if "up to" in low_text and high_val is None and low_val is not None:
        return None, low_val
    if low_val and high_val and low_val > high_val:
        low_val, high_val = high_val, low_val
    return low_val, high_val


_US_STATE_RE = re.compile(
    rf"(?:,\s*|;\s*|\bwashington\s+)({'|'.join(US_STATE_CODES)})(?:\s+\d{{5}}(?:-\d{{4}})?)?(?:\s*[;,(/]|$)",
    re.IGNORECASE,
)

USA_CITY_MARKERS = (
    "new york",
    "san francisco",
    "los angeles",
    "chicago",
    "seattle",
    "austin",
    "boston",
    "denver",
    "atlanta",
    "dallas",
    "houston",
    "miami",
    "san jose",
    "san diego",
    "phoenix",
    "philadelphia",
    "raleigh",
    "portland",
    "minneapolis",
    "detroit",
    "charlotte",
    "nashville",
    "salt lake city",
    "redmond",
    "mountain view",
    "sunnyvale",
    "palo alto",
    "cupertino",
    "menlo park",
    "washington dc",
    "washington, d.c.",
    "district of columbia",
    "puerto rico",
    "us-remote",
    "us remote",
    "remote-us",
    "remote - us",
    "remote (us)",
    "remote, us",
    "us only",
    "u.s.",
    "u.s.a.",
)

NON_USA_MARKERS = (
    "india",
    "united kingdom",
    "uk",
    "england",
    "scotland",
    "london",
    "manchester",
    "canada",
    "toronto",
    "vancouver",
    "montreal",
    "ontario",
    "british columbia",
    "alberta",
    "quebec",
    "germany",
    "deutschland",
    "berlin",
    "munich",
    "france",
    "paris",
    "netherlands",
    "amsterdam",
    "australia",
    "sydney",
    "melbourne",
    "singapore",
    "dubai",
    "united arab emirates",
    "uae",
    "ireland",
    "dublin",
    "poland",
    "spain",
    "italy",
    "brazil",
    "mexico",
    "colombia",
    "philippines",
    "pakistan",
    "japan",
    "china",
) + INDIA_LOCATIONS


def _normalize_usa_location(location: str) -> str:
    clean = (location or "").strip()
    if not clean:
        return "United States"
    low = clean.lower()
    if "united states" not in low and not re.search(r"(?<![a-z0-9])usa(?![a-z0-9])", low):
        return f"{clean}, USA"
    return clean


def is_usa_job(
    location: str,
    country: str = "",
    title: str = "",
    is_remote: bool = False,
    description: str = "",
) -> bool:
    """Accept jobs explicitly identified as US-based (including eligible remote-USA roles)."""
    country_value = (country or "").strip().upper()

    if country_value in USA_COUNTRY_CODES or country_value == "UNITED STATES":
        return True
    if country_value and country_value not in USA_COUNTRY_CODES:
        return False

    loc = (location or "").strip().lower()
    title_low = (title or "").strip().lower()
    desc_head = (description or "")[:600].lower()

    if loc:
        # Explicit country mentions (handles multi-region strings like "Remote, Canada; Remote, India; Remote, United States")
        if re.search(r"(^|[,;\s(/])(usa|u\.s\.a?\.?|united states)([,;\s)/]|$)", loc):
            return True

        # Reject explicit non-US locations when no explicit US country mention is present
        if _contains_word_or_phrase(loc, NON_USA_MARKERS):
            return False

        if _contains_word_or_phrase(loc, USA_CITY_MARKERS) or _contains_word_or_phrase(loc, US_STATE_NAMES):
            return True

        # Check standard US 2-letter state abbreviations (e.g. "Herndon, VA", "Lakewood, NJ", "Denver, CO")
        if _US_STATE_RE.search(loc):
            return True

    # Remote-USA eligibility when location is generic ("Remote", "Anywhere", empty)
    if is_remote or loc in ("remote", "anywhere", "work from home"):
        combined = f"{title_low} {desc_head}"
        if re.search(
            r"(^|[,;\s(/])(usa|u\.s\.a?\.?|united states|us only|us remote|remote\s*[-–(]\s*us)([,;\s)/]|$)",
            combined,
        ):
            return True

    return False


def parse_posted_at_optional(raw_value: Any) -> Optional[datetime]:
    """Parse publication date into UTC naive datetime, returning None when missing or unparseable.

    Never fabricates a posting date.
    """
    if raw_value is None or raw_value == "" or isinstance(raw_value, bool):
        return None
    if isinstance(raw_value, (int, float)):
        ts = float(raw_value)
        if ts > 1e12:
            ts /= 1000.0
        try:
            return datetime.fromtimestamp(ts, tz=timezone.utc).replace(tzinfo=None)
        except (OSError, OverflowError, ValueError):
            return None
    raw_str = str(raw_value).strip()
    if not raw_str:
        return None
    if raw_str.isdigit():
        return parse_posted_at_optional(int(raw_str))
    try:
        dt = datetime.fromisoformat(raw_str.replace("Z", "+00:00"))
        if dt.tzinfo is not None:
            dt = dt.astimezone(timezone.utc).replace(tzinfo=None)
        return dt
    except ValueError:
        pass
    try:
        dt = parsedate_to_datetime(raw_str)
        if dt.tzinfo is not None:
            dt = dt.astimezone(timezone.utc).replace(tzinfo=None)
        return dt
    except (TypeError, ValueError):
        pass
    now = datetime.utcnow()
    low = raw_str.lower()
    if "just now" in low or "today" in low:
        return now
    if "yesterday" in low:
        return now - timedelta(days=1)
    match = _RELATIVE_TIME_RE.search(low)
    if match:
        qty = int(match.group(1))
        unit = match.group(2)
        if unit.startswith("min"):
            return now - timedelta(minutes=qty)
        if unit.startswith(("hour", "hr")):
            return now - timedelta(hours=qty)
        if unit == "day":
            return now - timedelta(days=qty)
        if unit == "week":
            return now - timedelta(weeks=qty)
        if unit == "month":
            return now - timedelta(days=qty * 30)
    return None


def parse_posted_at(raw_value: Any) -> datetime:
    """Parse ISO-8601, RFC-2822, Unix epoch, or relative strings into UTC naive datetime."""
    now = datetime.utcnow()
    if raw_value is None or raw_value == "":
        return now

    # Numeric Unix timestamp (seconds or milliseconds)
    if isinstance(raw_value, (int, float)):
        ts = float(raw_value)
        if ts > 1e12:
            ts /= 1000.0
        try:
            return datetime.fromtimestamp(ts, tz=timezone.utc).replace(tzinfo=None)
        except (OSError, OverflowError, ValueError):
            return now

    raw_str = str(raw_value).strip()
    if not raw_str:
        return now

    if raw_str.isdigit():
        return parse_posted_at(int(raw_str))

    # ISO-8601 (handles trailing Z or timezone offsets)
    iso_candidate = raw_str.replace("Z", "+00:00")
    try:
        dt = datetime.fromisoformat(iso_candidate)
        if dt.tzinfo is not None:
            dt = dt.astimezone(timezone.utc).replace(tzinfo=None)
        return dt
    except ValueError:
        pass

    # RFC-2822 (RSS pubDate)
    try:
        dt = parsedate_to_datetime(raw_str)
        if dt.tzinfo is not None:
            dt = dt.astimezone(timezone.utc).replace(tzinfo=None)
        return dt
    except (TypeError, ValueError):
        pass

    # Relative time strings ("3 hours ago", "2 days ago", "today", "yesterday")
    low = raw_str.lower()
    if "just now" in low or "today" in low:
        return now
    if "yesterday" in low:
        return now - timedelta(days=1)

    match = _RELATIVE_TIME_RE.search(low)
    if match:
        qty = int(match.group(1))
        unit = match.group(2)
        if unit.startswith("min"):
            return now - timedelta(minutes=qty)
        if unit.startswith(("hour", "hr")):
            return now - timedelta(hours=qty)
        if unit == "day":
            return now - timedelta(days=qty)
        if unit == "week":
            return now - timedelta(weeks=qty)
        if unit == "month":
            return now - timedelta(days=qty * 30)

    return now


def _normalize_location(location: str) -> str:
    clean = (location or "").strip()
    if not clean:
        return "India"
    if "india" not in clean.lower() and _contains_word_or_phrase(clean.lower(), INDIA_LOCATIONS):
        return f"{clean}, India"
    return clean


async def fetch_jsearch_india(
    client: httpx.AsyncClient,
    query: str,
    api_key: str,
) -> List[Dict[str, Any]]:
    """Fetch India jobs via JSearch (aggregates Naukri, LinkedIn, Indeed, Glassdoor, Foundit, etc.)."""
    if not api_key:
        return []
    items: List[Dict[str, Any]] = []
    try:
        resp = await client.get(
            "https://jsearch.p.rapidapi.com/search-v2",
            params={
                "query": f"{query} in India",
                "num_pages": "3",
                "country": "in",
                "date_posted": "all",
            },
            headers={
                "X-RapidAPI-Key": api_key,
                "X-RapidAPI-Host": "jsearch.p.rapidapi.com",
            },
        )
        if resp.status_code != 200:
            logger.warning(
                f"JSearch India returned {resp.status_code}: {resp.text[:200]}"
            )
            return []
        raw_data = resp.json().get("data")
        jobs_list = (
            raw_data.get("jobs", [])
            if isinstance(raw_data, dict)
            else (raw_data if isinstance(raw_data, list) else [])
        )
        for j in jobs_list[:50]:
            city = j.get("job_city") or ""
            state = j.get("job_state") or ""
            raw_country = (j.get("job_country") or "India").strip()
            country = "India" if raw_country.upper() == "IN" else raw_country
            loc = ", ".join(part for part in (city, state, country) if part) or "India"
            title = j.get("job_title") or "Software Engineer"
            desc = strip_html(j.get("job_description") or title)
            if not is_india_job(loc, title, desc):
                continue

            posted_raw = j.get("job_posted_at_datetime_utc") or j.get("job_posted_at_timestamp")
            publisher = (j.get("job_publisher") or "Google Jobs India").strip()
            items.append(
                {
                    "company": j.get("employer_name") or "Company",
                    "domain": "",
                    "source_name": publisher,
                    "source_type": "API",
                    "title": title,
                    "location": _normalize_location(loc),
                    "is_remote": bool(j.get("job_is_remote")),
                    "salary_min": j.get("job_min_salary"),
                    "salary_max": j.get("job_max_salary"),
                    "source_url": j.get("job_apply_link") or j.get("job_google_link") or "https://www.linkedin.com/jobs",
                    "description": desc[:3500],
                    "posted_at": parse_posted_at(posted_raw),
                }
            )
    except Exception as exc:
        logger.warning(f"JSearch India fetch error: {exc}")
    return items


async def fetch_jsearch_usa(
    client: httpx.AsyncClient,
    query: str,
    api_key: str,
    num_pages: int = 1,
    page: int = 1,
    max_retries: int = 3,
    request_timeout: float = 45.0,
    stats: Optional[Dict[str, Any]] = None,
    category: str = "",
) -> List[Dict[str, Any]]:
    """Fetch, normalize, and validate USA jobs (technical & non-technical) through JSearch search-v2."""
    clean_key = (api_key or "").strip()
    if not clean_key:
        logger.warning("JSearch USA skipped: API key missing")
        return []

    if stats is not None:
        stats.setdefault("raw_fetched", 0)
        stats.setdefault("valid_usa", 0)
        stats.setdefault("skipped_non_usa", 0)
        stats.setdefault("skipped_invalid", 0)
        stats.setdefault("api_failures", 0)
        stats.setdefault("rate_limit_errors", 0)
        stats.setdefault("requests_made", 0)
        stats.setdefault("quota_exhausted", False)
        stats.setdefault("ratelimit_remaining", None)

    safe_num_pages = max(1, min(5, int(num_pages or 1)))
    safe_page = max(1, int(page or 1))
    timeout_cfg = httpx.Timeout(request_timeout, connect=15.0)
    search_query = f"{_normalize_whitespace(query)} jobs in United States"

    resp: Optional[httpx.Response] = None
    for attempt in range(max_retries):
        try:
            if stats is not None:
                stats["requests_made"] += 1
            resp = await client.get(
                "https://jsearch.p.rapidapi.com/search-v2",
                params={
                    "query": search_query,
                    "page": str(safe_page),
                    "num_pages": str(safe_num_pages),
                    "country": "us",
                    "date_posted": "all",
                },
                headers={
                    "X-RapidAPI-Key": clean_key,
                    "X-RapidAPI-Host": "jsearch.p.rapidapi.com",
                },
                timeout=timeout_cfg,
            )
            if stats is not None:
                rem = resp.headers.get("x-ratelimit-requests-remaining")
                if rem is not None and rem.isdigit():
                    stats["ratelimit_remaining"] = int(rem)

            if resp.status_code == 200:
                break

            body_preview = _redact_secret(resp.text[:250], clean_key)
            if resp.status_code == 429:
                if stats is not None:
                    stats["rate_limit_errors"] += 1
                low_body = body_preview.lower()
                if any(tok in low_body for tok in ("quota", "exceeded", "monthly", "upgrade")):
                    logger.warning(f"JSearch USA quota exhausted for '{query}': HTTP 429 {body_preview}")
                    if stats is not None:
                        stats["quota_exhausted"] = True
                    return []
                retry_after_raw = (resp.headers.get("retry-after") or "").strip()
                delay = min(15.0, float(retry_after_raw)) if retry_after_raw.isdigit() else min(12.0, 1.5 * (2 ** attempt))
                logger.warning(f"JSearch USA rate-limited (429) for '{query}' attempt {attempt + 1}/{max_retries}; sleeping {delay:.1f}s")
                if attempt + 1 < max_retries:
                    await asyncio.sleep(delay)
                    continue
                return []

            if resp.status_code in (500, 502, 503, 504):
                if attempt + 1 < max_retries:
                    delay = min(10.0, 1.5 * (2 ** attempt))
                    logger.warning(f"JSearch USA HTTP {resp.status_code} for '{query}' attempt {attempt + 1}/{max_retries}; retrying in {delay:.1f}s")
                    await asyncio.sleep(delay)
                    continue
                if stats is not None:
                    stats["api_failures"] += 1
                logger.warning(f"JSearch USA returned {resp.status_code} for '{query}': {body_preview}")
                return []

            if stats is not None:
                stats["api_failures"] += 1
            logger.warning(f"JSearch USA returned {resp.status_code} for '{query}': {body_preview}")
            return []

        except (httpx.ReadTimeout, httpx.ConnectTimeout, httpx.ConnectError, httpx.RemoteProtocolError) as exc:
            err_msg = _redact_secret(repr(exc), clean_key)
            if attempt + 1 < max_retries:
                delay = min(10.0, 1.5 * (2 ** attempt))
                logger.warning(f"JSearch USA transient error for '{query}' attempt {attempt + 1}/{max_retries}: {err_msg}; retrying in {delay:.1f}s")
                await asyncio.sleep(delay)
                continue
            if stats is not None:
                stats["api_failures"] += 1
            logger.warning(f"JSearch USA fetch failed for '{query}' after {max_retries} attempts: {err_msg}")
            return []
        except Exception as exc:
            if stats is not None:
                stats["api_failures"] += 1
            logger.warning(f"JSearch USA unexpected error for '{query}': {_redact_secret(repr(exc), clean_key)}")
            return []

    if resp is None or resp.status_code != 200:
        return []

    try:
        payload = resp.json()
    except Exception as exc:
        if stats is not None:
            stats["api_failures"] += 1
        logger.warning(f"JSearch USA invalid JSON for '{query}': {exc}")
        return []

    data = payload.get("data", [])
    jobs_list = (
        data.get("jobs", [])
        if isinstance(data, dict)
        else (data if isinstance(data, list) else [])
    )

    if stats is not None:
        stats["raw_fetched"] += len(jobs_list)

    items: List[Dict[str, Any]] = []
    seen_ids: set[str] = set()

    for job in jobs_list:
        if not isinstance(job, dict):
            continue

        title = _normalize_whitespace(strip_html(job.get("job_title") or ""))
        if not title:
            if stats is not None:
                stats["skipped_invalid"] += 1
            continue

        city = _normalize_whitespace(job.get("job_city") or "")
        state = _normalize_whitespace(job.get("job_state") or "")
        raw_country = _normalize_whitespace(job.get("job_country") or "")
        raw_job_loc = _normalize_whitespace(job.get("job_location") or "")
        is_remote = bool(job.get("job_is_remote"))
        description = strip_html(job.get("job_description") or title)

        # Build clean location string
        if city or state:
            country_label = "USA" if raw_country.upper() in USA_COUNTRY_CODES else raw_country
            loc_parts = [p for p in (city, state, country_label) if p]
            raw_location = ", ".join(loc_parts)
        elif raw_job_loc:
            raw_location = raw_job_loc
        elif is_remote and raw_country.upper() in USA_COUNTRY_CODES:
            raw_location = "Remote, USA"
        else:
            raw_location = "United States" if raw_country.upper() in USA_COUNTRY_CODES else raw_country

        if not is_usa_job(raw_location, raw_country, title, is_remote=is_remote, description=description):
            if stats is not None:
                stats["skipped_non_usa"] += 1
            continue

        location = _normalize_usa_location(raw_location)
        if is_remote and "remote" not in location.lower() and location == "United States":
            location = "Remote, USA"

        company = _normalize_whitespace(strip_html(job.get("employer_name") or "")) or "Company"
        source_url = _normalize_apply_url(job.get("job_apply_link"), job.get("job_google_link") or "")
        if not source_url:
            if stats is not None:
                stats["skipped_invalid"] += 1
            continue

        job_uid = str(job.get("job_id") or job.get("job_uid") or source_url).strip()
        dedup_in_call = job_uid or f"{company.lower()}|{title.lower()}|{location.lower()}"
        if dedup_in_call in seen_ids:
            continue
        seen_ids.add(dedup_in_call)

        salary_period = job.get("job_salary_period")
        salary_min = _normalize_salary_annual(job.get("job_min_salary"), salary_period)
        salary_max = _normalize_salary_annual(job.get("job_max_salary"), salary_period)
        if salary_min and salary_max and salary_min > salary_max:
            salary_min, salary_max = salary_max, salary_min

        publisher = _normalize_whitespace(strip_html(job.get("job_publisher") or "")) or "JSearch USA"

        item: Dict[str, Any] = {
            "company": company,
            "domain": "",
            "source_name": publisher,
            "source_type": "API",
            "source_base_url": "https://jsearch.p.rapidapi.com",
            "title": title,
            "location": location,
            "is_remote": is_remote or ("remote" in f"{title} {location}".lower()),
            "salary_min": salary_min,
            "salary_max": salary_max,
            "source_url": source_url,
            "description": description[:3500],
            "posted_at": parse_posted_at(
                job.get("job_posted_at_datetime_utc")
                or job.get("job_posted_at_timestamp")
            ),
            "application_deadline": (
                job.get("job_offer_expiration_datetime_utc")
                or job.get("job_offer_expiration_timestamp")
                or job.get("valid_through")
                or job.get("validThrough")
                or job.get("expires_at")
            ),
        }
        if category:
            item["category"] = category
        items.append(item)

    if stats is not None:
        stats["valid_usa"] += len(items)

    logger.info(f"JSearch USA ({query}) fetched {len(items)} validated USA jobs")
    return items

async def fetch_adzuna_india(
    client: httpx.AsyncClient,
    query: str,
    app_id: str,
    app_key: str,
) -> List[Dict[str, Any]]:
    """Fetch India jobs via Adzuna India official API."""
    if not app_id or not app_key:
        return []
    items: List[Dict[str, Any]] = []
    try:
        resp = await client.get(
            "https://api.adzuna.com/v1/api/jobs/in/search/1",
            params={
                "app_id": app_id,
                "app_key": app_key,
                "what": query,
                "where": "India",
                "results_per_page": 20,
                "content-type": "application/json",
            },
        )
        if resp.status_code != 200:
            return []
        for j in resp.json().get("results", []):
            company_obj = j.get("company") or {}
            loc_obj = j.get("location") or {}
            loc = loc_obj.get("display_name") or "India"
            title = strip_html(j.get("title") or "Software Engineer")
            desc = strip_html(j.get("description") or title)
            if not is_india_job(loc, title, desc):
                continue

            items.append(
                {
                    "company": company_obj.get("display_name") or "Company",
                    "domain": "",
                    "source_name": "Adzuna India",
                    "source_type": "API",
                    "title": title,
                    "location": _normalize_location(loc),
                    "is_remote": "remote" in f"{title} {loc} {desc}".lower(),
                    "salary_min": j.get("salary_min"),
                    "salary_max": j.get("salary_max"),
                    "source_url": j.get("redirect_url") or "https://www.adzuna.in",
                    "description": desc[:3500],
                    "posted_at": parse_posted_at(j.get("created")),
                }
            )
    except Exception as exc:
        logger.warning(f"Adzuna India fetch error: {exc}")
    return items

async def fetch_adzuna_usa(
    client: httpx.AsyncClient,
    query: str,
    app_id: str,
    app_key: str,
    max_pages: int = 5,
    location: str = "United States",
    results_per_page: int = 50,
    max_retries: int = 3,
    request_delay: float = 0.25,
    request_timeout: float = 30.0,
    stats: Optional[Dict[str, Any]] = None,
    category: str = "",
) -> List[Dict[str, Any]]:
    """Fetch, normalize, validate, and deduplicate USA jobs through the Adzuna US API."""
    clean_id = (app_id or "").strip()
    clean_key = (app_key or "").strip()
    if not clean_id or not clean_key:
        logger.warning("Adzuna USA skipped: credentials missing")
        return []

    if stats is not None:
        stats.setdefault("raw_fetched", 0)
        stats.setdefault("valid_usa", 0)
        stats.setdefault("skipped_non_usa", 0)
        stats.setdefault("skipped_duplicates", 0)
        stats.setdefault("skipped_invalid", 0)
        stats.setdefault("api_failures", 0)
        stats.setdefault("rate_limit_errors", 0)
        stats.setdefault("requests_made", 0)
        stats.setdefault("quota_exhausted", False)
        stats.setdefault("total_count", 0)

    safe_pages = max(1, int(max_pages or 1))
    safe_rpp = max(1, min(50, int(results_per_page or 50)))
    target_loc = _normalize_whitespace(location) or "United States"
    clean_query = _normalize_whitespace(query)
    timeout_cfg = httpx.Timeout(request_timeout, connect=10.0)

    items: List[Dict[str, Any]] = []
    seen_ids: set[str] = set()
    seen_urls: set[str] = set()
    seen_keys: set[str] = set()
    raw_seen = 0

    for page in range(1, safe_pages + 1):
        resp: Optional[httpx.Response] = None
        for attempt in range(max_retries):
            try:
                if stats is not None:
                    stats["requests_made"] += 1
                resp = await client.get(
                    f"https://api.adzuna.com/v1/api/jobs/us/search/{page}",
                    params={
                        "app_id": clean_id,
                        "app_key": clean_key,
                        "what": clean_query,
                        "where": target_loc,
                        "results_per_page": safe_rpp,
                        "content-type": "application/json",
                    },
                    timeout=timeout_cfg,
                )
                if resp.status_code == 200:
                    break
                body_preview = _redact_secret(resp.text[:250], clean_key)
                if resp.status_code == 429:
                    if stats is not None:
                        stats["rate_limit_errors"] += 1
                    low_body = body_preview.lower()
                    if any(tok in low_body for tok in ("quota", "daily", "limit", "exceeded")):
                        if stats is not None:
                            stats["quota_exhausted"] = True
                        logger.warning(f"Adzuna USA quota exhausted ({clean_query} @ {target_loc}, p{page}): {body_preview}")
                        return items
                    if attempt + 1 < max_retries:
                        await asyncio.sleep(min(10.0, 1.5 * (2 ** attempt)))
                        continue
                    return items
                if resp.status_code in (500, 502, 503, 504) and attempt + 1 < max_retries:
                    await asyncio.sleep(min(10.0, 1.5 * (2 ** attempt)))
                    continue
                if stats is not None:
                    stats["api_failures"] += 1
                logger.warning(f"Adzuna USA HTTP {resp.status_code} ({clean_query} @ {target_loc}, p{page}): {body_preview}")
                return items
            except (httpx.ReadTimeout, httpx.ConnectTimeout, httpx.ConnectError, httpx.RemoteProtocolError) as exc:
                if attempt + 1 < max_retries:
                    await asyncio.sleep(min(10.0, 1.5 * (2 ** attempt)))
                    continue
                if stats is not None:
                    stats["api_failures"] += 1
                logger.warning(f"Adzuna USA network error ({clean_query} @ {target_loc}, p{page}): {_redact_secret(repr(exc), clean_key)}")
                return items
            except Exception as exc:
                if stats is not None:
                    stats["api_failures"] += 1
                logger.warning(f"Adzuna USA unexpected error ({clean_query} @ {target_loc}, p{page}): {_redact_secret(repr(exc), clean_key)}")
                return items

        if resp is None or resp.status_code != 200:
            break

        try:
            data = resp.json()
        except Exception:
            if stats is not None:
                stats["api_failures"] += 1
            break

        jobs = data.get("results") or []
        if not isinstance(jobs, list) or not jobs:
            break

        try:
            total_count = int(data.get("count") or 0)
        except (TypeError, ValueError):
            total_count = 0
        if stats is not None and total_count > stats["total_count"]:
            stats["total_count"] = total_count
        if stats is not None:
            stats["raw_fetched"] += len(jobs)

        new_on_page = 0
        for job in jobs:
            if not isinstance(job, dict):
                continue
            job_id = str(job.get("id") or "").strip()
            source_url = _normalize_apply_url(job.get("redirect_url"))
            title = _normalize_whitespace(strip_html(job.get("title") or ""))
            if (not job_id and not source_url) or not title:
                if stats is not None:
                    stats["skipped_invalid"] += 1
                continue

            company_obj = job.get("company") or {}
            location_obj = job.get("location") or {}
            company = _normalize_whitespace(strip_html(company_obj.get("display_name") or "")) or "Company"
            raw_loc = _normalize_whitespace(strip_html(location_obj.get("display_name") or "United States"))
            description = strip_html(job.get("description") or title)
            if not is_usa_job(raw_loc, "US", title, is_remote="remote" in f"{title} {raw_loc}".lower(), description=description):
                if stats is not None:
                    stats["skipped_non_usa"] += 1
                continue

            location_norm = _normalize_usa_location(raw_loc)
            norm_url = source_url.lower().split("?", 1)[0].rstrip("/") if source_url else ""
            canon_key = (
                f"{re.sub(r'[^a-z0-9]+', ' ', company.lower()).strip()}|"
                f"{re.sub(r'[^a-z0-9]+', ' ', title.lower()).strip()}|"
                f"{re.sub(r'[^a-z0-9]+', ' ', location_norm.lower()).strip()}"
            )
            if (job_id and job_id in seen_ids) or (norm_url and norm_url in seen_urls) or canon_key in seen_keys:
                if stats is not None:
                    stats["skipped_duplicates"] += 1
                continue

            if job_id:
                seen_ids.add(job_id)
            if norm_url:
                seen_urls.add(norm_url)
            seen_keys.add(canon_key)
            new_on_page += 1

            s_min = _normalize_salary_annual(job.get("salary_min"), "year")
            s_max = _normalize_salary_annual(job.get("salary_max"), "year")
            if s_min and s_max and s_min > s_max:
                s_min, s_max = s_max, s_min

            item: Dict[str, Any] = {
                "company": company,
                "domain": "",
                "source_name": "Adzuna USA",
                "source_type": "API",
                "source_base_url": "https://api.adzuna.com",
                "title": title,
                "location": location_norm,
                "is_remote": "remote" in f"{title} {location_norm} {description}".lower(),
                "salary_min": s_min,
                "salary_max": s_max,
                "source_url": source_url or "https://www.adzuna.com",
                "description": description[:3500],
                "posted_at": parse_posted_at(job.get("created")),
                "application_deadline": job.get("expires") or job.get("valid_through") or job.get("application_deadline"),
            }
            if category:
                item["category"] = category
            items.append(item)

        raw_seen += len(jobs)
        if total_count > 0 and raw_seen >= total_count:
            break
        if len(jobs) < safe_rpp or new_on_page == 0:
            break
        if page < safe_pages and request_delay > 0:
            await asyncio.sleep(request_delay)

    if stats is not None:
        stats["valid_usa"] += len(items)

    logger.info(
        f"Adzuna USA ({clean_query} @ {target_loc}) | "
        f"requested={stats['requests_made'] if stats is not None else safe_pages} "
        f"returned={stats['raw_fetched'] if stats is not None else len(items)} "
        f"valid_usa={len(items)} "
        f"filtered_non_usa={stats['skipped_non_usa'] if stats is not None else 0} "
        f"duplicates={stats['skipped_duplicates'] if stats is not None else 0}"
    )
    return items


async def fetch_jooble_india(
    client: httpx.AsyncClient,
    query: str,
    api_key: str,
) -> List[Dict[str, Any]]:
    """Fetch India jobs via Jooble official API (pages 1 to 4)."""
    if not api_key:
        return []
    items: List[Dict[str, Any]] = []
    try:
        responses = await asyncio.gather(
            *(
                client.post(
                    f"https://jooble.org/api/{api_key}",
                    json={"keywords": query, "location": "India", "page": str(p)},
                )
                for p in range(1, 5)
            ),
            return_exceptions=True,
        )
        for resp in responses:
            if not isinstance(resp, httpx.Response) or resp.status_code != 200:
                continue
            for j in resp.json().get("jobs", []):
                loc = j.get("location") or "India"
                title = strip_html(j.get("title") or "Software Engineer")
                desc = strip_html(j.get("snippet") or title)
                if not is_india_job(loc, title, desc):
                    continue

                items.append(
                    {
                        "company": j.get("company") or "Company",
                        "domain": "",
                        "source_name": j.get("source") or "Jooble India",
                        "source_type": "API",
                        "title": title,
                        "location": _normalize_location(loc),
                        "is_remote": "remote" in f"{title} {loc}".lower(),
                        "salary_min": None,
                        "salary_max": None,
                        "source_url": j.get("link") or "https://in.jooble.org",
                        "description": desc[:3500],
                        "posted_at": parse_posted_at(j.get("updated")),
                    }
                )
    except Exception as exc:
        logger.warning(f"Jooble India fetch error: {exc}")
    return items


async def fetch_jooble_usa(
    client: httpx.AsyncClient,
    query: str,
    api_key: str,
    max_pages: int = 10,
    location: str = "United States",
    results_per_page: int = 100,
    max_retries: int = 3,
    request_delay: float = 0.25,
    request_timeout: float = 30.0,
    stats: Optional[Dict[str, Any]] = None,
    category: str = "",
) -> List[Dict[str, Any]]:
    """Fetch, normalize, validate, and deduplicate USA jobs from Jooble with retry & quota handling."""
    clean_key = (api_key or "").strip()
    if not clean_key:
        logger.warning("Jooble USA skipped: API key missing")
        return []

    if stats is not None:
        stats.setdefault("raw_fetched", 0)
        stats.setdefault("valid_usa", 0)
        stats.setdefault("skipped_non_usa", 0)
        stats.setdefault("skipped_duplicates", 0)
        stats.setdefault("skipped_invalid", 0)
        stats.setdefault("api_failures", 0)
        stats.setdefault("rate_limit_errors", 0)
        stats.setdefault("requests_made", 0)
        stats.setdefault("quota_exhausted", False)
        stats.setdefault("retry_after_seconds", None)
        stats.setdefault("total_count", 0)

    safe_max_pages = max(1, int(max_pages or 1))
    safe_results_per_page = max(1, min(100, int(results_per_page or 100)))
    target_location = _normalize_whitespace(location) or "United States"
    clean_query = _normalize_whitespace(query)
    endpoint = f"https://jooble.org/api/{clean_key}"
    timeout_cfg = httpx.Timeout(request_timeout, connect=10.0)

    items: List[Dict[str, Any]] = []
    seen_ids: set[str] = set()
    seen_urls: set[str] = set()
    seen_keys: set[str] = set()
    raw_seen_on_query = 0

    for page in range(1, safe_max_pages + 1):
        resp: Optional[httpx.Response] = None
        for attempt in range(max_retries):
            try:
                if stats is not None:
                    stats["requests_made"] += 1
                resp = await client.post(
                    endpoint,
                    json={
                        "keywords": clean_query,
                        "location": target_location,
                        "page": page,
                        "ResultOnPage": safe_results_per_page,
                        "companysearch": False,
                    },
                    timeout=timeout_cfg,
                )
                if resp.status_code == 200:
                    break

                body_preview = _redact_secret(resp.text[:250], clean_key)
                if resp.status_code == 429:
                    if stats is not None:
                        stats["rate_limit_errors"] += 1
                    retry_after_raw = (resp.headers.get("retry-after") or "").strip()
                    retry_after_sec = int(retry_after_raw) if retry_after_raw.isdigit() else None
                    low_body = body_preview.lower()
                    if (
                        any(tok in low_body for tok in ("daily", "limit exceeded", "quota", "errorcode\":5"))
                        or (retry_after_sec is not None and retry_after_sec > 60)
                    ):
                        logger.warning(
                            f"Jooble USA quota exhausted ({clean_query} @ {target_location}, p{page}): "
                            f"HTTP 429 retry_after={retry_after_sec}s {body_preview}"
                        )
                        if stats is not None:
                            stats["quota_exhausted"] = True
                            stats["retry_after_seconds"] = retry_after_sec
                        return items

                    delay = min(15.0, float(retry_after_sec)) if retry_after_sec is not None else min(12.0, 1.5 * (2 ** attempt))
                    logger.warning(
                        f"Jooble USA rate-limited (429) for '{clean_query}' @ '{target_location}' p{page} "
                        f"attempt {attempt + 1}/{max_retries}; sleeping {delay:.1f}s"
                    )
                    if attempt + 1 < max_retries:
                        await asyncio.sleep(delay)
                        continue
                    return items

                if resp.status_code in (500, 502, 503, 504):
                    if attempt + 1 < max_retries:
                        delay = min(10.0, 1.5 * (2 ** attempt))
                        logger.warning(
                            f"Jooble USA HTTP {resp.status_code} for '{clean_query}' @ '{target_location}' p{page} "
                            f"attempt {attempt + 1}/{max_retries}; retrying in {delay:.1f}s"
                        )
                        await asyncio.sleep(delay)
                        continue
                    if stats is not None:
                        stats["api_failures"] += 1
                    logger.warning(
                        f"Jooble USA HTTP {resp.status_code} for '{clean_query}' @ '{target_location}' p{page}: {body_preview}"
                    )
                    return items

                if stats is not None:
                    stats["api_failures"] += 1
                logger.warning(
                    f"Jooble USA HTTP {resp.status_code} for '{clean_query}' @ '{target_location}' p{page}: {body_preview}"
                )
                return items

            except (httpx.ReadTimeout, httpx.ConnectTimeout, httpx.ConnectError, httpx.RemoteProtocolError) as exc:
                err_msg = _redact_secret(repr(exc), clean_key)
                if attempt + 1 < max_retries:
                    delay = min(10.0, 1.5 * (2 ** attempt))
                    logger.warning(
                        f"Jooble USA transient error for '{clean_query}' @ '{target_location}' p{page} "
                        f"attempt {attempt + 1}/{max_retries}: {err_msg}; retrying in {delay:.1f}s"
                    )
                    await asyncio.sleep(delay)
                    continue
                if stats is not None:
                    stats["api_failures"] += 1
                logger.warning(
                    f"Jooble USA failed for '{clean_query}' @ '{target_location}' p{page} "
                    f"after {max_retries} attempts: {err_msg}"
                )
                return items
            except Exception as exc:
                if stats is not None:
                    stats["api_failures"] += 1
                logger.warning(
                    f"Jooble USA unexpected error for '{clean_query}' @ '{target_location}' p{page}: "
                    f"{_redact_secret(repr(exc), clean_key)}"
                )
                return items

        if resp is None or resp.status_code != 200:
            break

        try:
            data = resp.json()
        except Exception as exc:
            if stats is not None:
                stats["api_failures"] += 1
            logger.warning(f"Jooble USA invalid JSON for '{clean_query}' @ '{target_location}' p{page}: {exc}")
            break

        jobs = data.get("jobs") or []
        if not isinstance(jobs, list) or not jobs:
            break

        try:
            total_count = int(data.get("totalCount") or 0)
        except (TypeError, ValueError):
            total_count = 0
        if stats is not None and total_count > stats["total_count"]:
            stats["total_count"] = total_count
        if stats is not None:
            stats["raw_fetched"] += len(jobs)

        new_on_page = 0
        for job in jobs:
            if not isinstance(job, dict):
                continue

            raw_id = str(job.get("id") or "").strip()
            source_url = _normalize_apply_url(job.get("link"))
            if not source_url and not raw_id:
                if stats is not None:
                    stats["skipped_invalid"] += 1
                continue

            title = _normalize_whitespace(strip_html(job.get("title") or ""))
            if not title:
                if stats is not None:
                    stats["skipped_invalid"] += 1
                continue

            company = _normalize_whitespace(strip_html(job.get("company") or "")) or "Company"
            raw_location = _normalize_whitespace(strip_html(job.get("location") or ""))
            description = strip_html(job.get("snippet") or title)
            is_remote = "remote" in f"{title} {raw_location}".lower()

            if not is_usa_job(raw_location, "", title, is_remote=is_remote, description=description):
                if stats is not None:
                    stats["skipped_non_usa"] += 1
                continue

            location_norm = _normalize_usa_location(raw_location)
            norm_url = source_url.lower().split("?", 1)[0].rstrip("/") if source_url else ""
            canon_key = f"{re.sub(r'[^a-z0-9]+', ' ', company.lower()).strip()}|{re.sub(r'[^a-z0-9]+', ' ', title.lower()).strip()}|{re.sub(r'[^a-z0-9]+', ' ', location_norm.lower()).strip()}"

            if (
                (raw_id and raw_id in seen_ids)
                or (norm_url and norm_url in seen_urls)
                or canon_key in seen_keys
            ):
                if stats is not None:
                    stats["skipped_duplicates"] += 1
                continue

            if raw_id:
                seen_ids.add(raw_id)
            if norm_url:
                seen_urls.add(norm_url)
            seen_keys.add(canon_key)
            new_on_page += 1

            salary_min, salary_max = _parse_jooble_salary(job.get("salary"))
            source_name = _normalize_whitespace(strip_html(job.get("source") or "")) or "Jooble USA"

            item: Dict[str, Any] = {
                "company": company,
                "domain": "",
                "source_name": source_name,
                "source_type": "API",
                "source_base_url": "https://jooble.org",
                "title": title,
                "location": location_norm,
                "is_remote": is_remote,
                "salary_min": salary_min,
                "salary_max": salary_max,
                "source_url": source_url or "https://jooble.org",
                "description": description[:3500],
                "posted_at": parse_posted_at(job.get("updated")),
                "application_deadline": job.get("expires_at") or job.get("valid_through") or job.get("application_deadline"),
                "job_type": job.get("type") or "",
            }
            if category:
                item["category"] = category
            items.append(item)

        raw_seen_on_query += len(jobs)
        if total_count > 0 and raw_seen_on_query >= total_count:
            break
        if len(jobs) < safe_results_per_page and new_on_page == 0:
            break
        if page < safe_max_pages and new_on_page == 0:
            break
        if page < safe_max_pages and request_delay > 0:
            await asyncio.sleep(request_delay)

    if stats is not None:
        stats["valid_usa"] += len(items)

    logger.info(
        f"Jooble USA ({clean_query} @ {target_location}) | "
        f"requested={stats['requests_made'] if stats is not None else safe_max_pages} "
        f"returned={stats['raw_fetched'] if stats is not None else len(items)} "
        f"valid_usa={len(items)} "
        f"filtered_non_usa={stats['skipped_non_usa'] if stats is not None else 0} "
        f"invalid={stats['skipped_invalid'] if stats is not None else 0} "
        f"duplicates={stats['skipped_duplicates'] if stats is not None else 0}"
    )
    return items


async def collect_jooble_usa_jobs(
    api_key: str,
    queries: Optional[List[Tuple[str, str]]] = None,
    locations: Optional[List[str]] = None,
    max_pages_per_query: int = 2,
    results_per_page: int = 100,
    request_delay: float = 0.5,
    max_requests: int = 40,
    stats: Optional[Dict[str, Any]] = None,
    skip_keys: Optional[set[str]] = None,
) -> List[Dict[str, Any]]:
    """Run budgeted, multi-category & multi-location Jooble USA collection with cross-query dedup."""
    clean_key = (api_key or "").strip()
    if not clean_key:
        logger.warning("Jooble USA batch collection skipped: API key missing")
        return []

    query_plan = list(queries or JOOBLE_USA_CATEGORY_QUERIES)
    location_plan = list(locations or JOOBLE_USA_LOCATIONS)
    completed_set = skip_keys or set()
    overall_stats: Dict[str, Any] = stats if stats is not None else {}
    overall_stats.setdefault("raw_fetched", 0)
    overall_stats.setdefault("valid_usa", 0)
    overall_stats.setdefault("skipped_non_usa", 0)
    overall_stats.setdefault("skipped_duplicates", 0)
    overall_stats.setdefault("skipped_invalid", 0)
    overall_stats.setdefault("skipped_checkpoint", 0)
    overall_stats.setdefault("api_failures", 0)
    overall_stats.setdefault("rate_limit_errors", 0)
    overall_stats.setdefault("requests_made", 0)
    overall_stats.setdefault("quota_exhausted", False)
    overall_stats.setdefault("retry_after_seconds", None)
    overall_stats.setdefault("query_results", [])

    collected: List[Dict[str, Any]] = []
    seen_urls: set[str] = set()
    seen_keys: set[str] = set()

    async with httpx.AsyncClient(
        timeout=httpx.Timeout(30.0, connect=10.0),
        follow_redirects=True,
    ) as client:
        for loc in location_plan:
            for category, query in query_plan:
                pair_key = f"{query.strip().lower()}|{loc.strip().lower()}"
                if pair_key in completed_set:
                    overall_stats["skipped_checkpoint"] += 1
                    continue
                if overall_stats["quota_exhausted"]:
                    break
                remaining_budget = max_requests - overall_stats["requests_made"]
                if remaining_budget <= 0:
                    break
                pages_allowed = min(max_pages_per_query, remaining_budget)
                q_stats: Dict[str, Any] = {}
                batch = await fetch_jooble_usa(
                    client,
                    query=query,
                    api_key=clean_key,
                    max_pages=pages_allowed,
                    location=loc,
                    results_per_page=results_per_page,
                    request_delay=request_delay,
                    stats=q_stats,
                    category=category,
                )
                unique_added = 0
                cross_dups = 0
                for item in batch:
                    url_key = (item.get("source_url") or "").lower().split("?", 1)[0].rstrip("/")
                    canon_key = (
                        f"{re.sub(r'[^a-z0-9]+', ' ', (item.get('company') or '').lower()).strip()}|"
                        f"{re.sub(r'[^a-z0-9]+', ' ', (item.get('title') or '').lower()).strip()}|"
                        f"{re.sub(r'[^a-z0-9]+', ' ', (item.get('location') or '').lower()).strip()}"
                    )
                    if (url_key and url_key in seen_urls) or canon_key in seen_keys:
                        cross_dups += 1
                        continue
                    if url_key:
                        seen_urls.add(url_key)
                    seen_keys.add(canon_key)
                    collected.append(item)
                    unique_added += 1

                for k in (
                    "raw_fetched",
                    "valid_usa",
                    "skipped_non_usa",
                    "skipped_duplicates",
                    "skipped_invalid",
                    "api_failures",
                    "rate_limit_errors",
                    "requests_made",
                ):
                    overall_stats[k] += q_stats.get(k, 0)
                overall_stats["skipped_duplicates"] += cross_dups
                if q_stats.get("quota_exhausted"):
                    overall_stats["quota_exhausted"] = True
                    overall_stats["retry_after_seconds"] = q_stats.get("retry_after_seconds")
                overall_stats["query_results"].append(
                    {
                        "category": category,
                        "query": query,
                        "location": loc,
                        "requests_made": q_stats.get("requests_made", 0),
                        "raw_fetched": q_stats.get("raw_fetched", 0),
                        "total_count": q_stats.get("total_count", 0),
                        "valid_usa": len(batch),
                        "unique_added": unique_added,
                        "skipped_non_usa": q_stats.get("skipped_non_usa", 0),
                        "skipped_invalid": q_stats.get("skipped_invalid", 0),
                        "skipped_duplicates": q_stats.get("skipped_duplicates", 0) + cross_dups,
                        "quota_exhausted": bool(q_stats.get("quota_exhausted")),
                    }
                )
                if overall_stats["quota_exhausted"]:
                    break
                if request_delay > 0:
                    await asyncio.sleep(request_delay)
            if overall_stats["quota_exhausted"] or overall_stats["requests_made"] >= max_requests:
                break

    logger.info(
        f"Jooble USA batch summary | requested={overall_stats['requests_made']} "
        f"returned={overall_stats['raw_fetched']} unique_valid={len(collected)} "
        f"filtered_non_usa={overall_stats['skipped_non_usa']} "
        f"invalid={overall_stats['skipped_invalid']} "
        f"duplicates={overall_stats['skipped_duplicates']} "
        f"skipped_checkpoint={overall_stats['skipped_checkpoint']} "
        f"quota_exhausted={overall_stats['quota_exhausted']}"
    )
    return collected

async def _fetch_single_greenhouse_board(client: httpx.AsyncClient, board: str) -> List[Dict[str, Any]]:
    items: List[Dict[str, Any]] = []
    try:
        resp = await client.get(
            f"https://boards-api.greenhouse.io/v1/boards/{board}/jobs",
            params={"content": "true"},
        )
        if resp.status_code != 200:
            return []
        for j in resp.json().get("jobs", []):
            loc = (j.get("location") or {}).get("name") or ""
            title = j.get("title") or "Engineer"
            desc = strip_html(j.get("content") or f"{title} at {board.capitalize()} ({loc}).")
            if not is_india_job(loc, title, desc):
                continue

            posted_raw = j.get("updated_at") or j.get("first_published")
            items.append(
                {
                    "company": board.capitalize(),
                    "domain": f"{board}.com",
                    "source_name": "Greenhouse ATS",
                    "source_type": "FEED",
                    "title": title,
                    "location": _normalize_location(loc),
                    "is_remote": "remote" in loc.lower(),
                    "salary_min": None,
                    "salary_max": None,
                    "source_url": j.get("absolute_url") or f"https://boards.greenhouse.io/{board}",
                    "description": desc[:3500],
                    "posted_at": parse_posted_at(posted_raw),
                }
            )
            if len(items) >= 30:
                break
    except Exception as exc:
        logger.debug(f"Greenhouse board {board} skipped: {exc}")
    return items


async def fetch_greenhouse_india(client: httpx.AsyncClient) -> List[Dict[str, Any]]:
    """Fetch India-based roles from public Greenhouse company career portals."""
    batches = await asyncio.gather(
        *[_fetch_single_greenhouse_board(client, b) for b in GREENHOUSE_INDIA_BOARDS],
        return_exceptions=True,
    )
    items: List[Dict[str, Any]] = []
    for batch in batches:
        if isinstance(batch, list):
            items.extend(batch)
    return items


async def _fetch_single_lever_board(client: httpx.AsyncClient, board: str) -> List[Dict[str, Any]]:
    items: List[Dict[str, Any]] = []
    try:
        resp = await client.get(f"https://api.lever.co/v0/postings/{board}", params={"mode": "json"})
        if resp.status_code != 200:
            return []
        postings = resp.json()
        if not isinstance(postings, list):
            return []
        for j in postings:
            cats = j.get("categories") or {}
            loc = cats.get("location") or ""
            title = j.get("text") or "Engineer"
            desc = strip_html(j.get("descriptionPlain") or j.get("description") or title)
            if not is_india_job(loc, title, desc):
                continue

            items.append(
                {
                    "company": board.capitalize(),
                    "domain": f"{board}.com",
                    "source_name": "Lever ATS",
                    "source_type": "FEED",
                    "title": title,
                    "location": _normalize_location(loc),
                    "is_remote": "remote" in loc.lower() or "remote" in (j.get("workplaceType") or "").lower(),
                    "salary_min": None,
                    "salary_max": None,
                    "source_url": j.get("hostedUrl") or j.get("applyUrl") or f"https://jobs.lever.co/{board}",
                    "description": desc[:3500],
                    "posted_at": parse_posted_at(j.get("createdAt")),
                }
            )
            if len(items) >= 30:
                break
    except Exception as exc:
        logger.debug(f"Lever board {board} skipped: {exc}")
    return items


async def fetch_lever_india(client: httpx.AsyncClient) -> List[Dict[str, Any]]:
    """Fetch India-based roles from public Lever company career portals."""
    batches = await asyncio.gather(
        *[_fetch_single_lever_board(client, b) for b in LEVER_INDIA_BOARDS],
        return_exceptions=True,
    )
    items: List[Dict[str, Any]] = []
    for batch in batches:
        if isinstance(batch, list):
            items.extend(batch)
    return items


async def fetch_india_remote_boards(client: httpx.AsyncClient, query: str) -> List[Dict[str, Any]]:
    """Fetch public Remotive & Arbeitnow listings strictly filtered for India."""
    items: List[Dict[str, Any]] = []
    try:
        remotive = await client.get(
            "https://remotive.com/api/remote-jobs",
            params={"search": query, "limit": 25},
        )
        if remotive.status_code == 200:
            for j in remotive.json().get("jobs", []):
                loc = j.get("candidate_required_location") or ""
                title = j.get("title") or "Software Engineer"
                desc = strip_html(j.get("description") or title)
                if not is_india_job(loc, title, desc):
                    continue
                items.append(
                    {
                        "company": j.get("company_name") or "Remote Company",
                        "domain": "",
                        "source_name": "Remotive India",
                        "source_type": "API",
                        "title": title,
                        "location": _normalize_location(loc),
                        "is_remote": True,
                        "salary_min": None,
                        "salary_max": None,
                        "source_url": j.get("url") or "https://remotive.com",
                        "description": desc[:3500],
                        "posted_at": parse_posted_at(j.get("publication_date")),
                    }
                )
    except Exception as exc:
        logger.debug(f"Remotive fetch skipped: {exc}")

    try:
        arbeit = await client.get("https://www.arbeitnow.com/api/job-board-api")
        if arbeit.status_code == 200:
            for j in arbeit.json().get("data", []):
                loc = j.get("location") or ""
                title = j.get("title") or "Software Engineer"
                desc = strip_html(j.get("description") or title)
                if not is_india_job(loc, title, desc):
                    continue
                items.append(
                    {
                        "company": j.get("company_name") or "Company",
                        "domain": "",
                        "source_name": "Arbeitnow India",
                        "source_type": "API",
                        "title": title,
                        "location": _normalize_location(loc),
                        "is_remote": bool(j.get("remote")),
                        "salary_min": None,
                        "salary_max": None,
                        "source_url": j.get("url") or "https://www.arbeitnow.com",
                        "description": desc[:3500],
                        "posted_at": parse_posted_at(j.get("created_at")),
                    }
                )
    except Exception as exc:
        logger.debug(f"Arbeitnow fetch skipped: {exc}")

    return items


def parse_rss_jobs(xml_text: str, source_name: str, default_url: str) -> List[Dict[str, Any]]:
    """Parse standard RSS 2.0 or Atom job feeds into normalized India job dicts."""
    items: List[Dict[str, Any]] = []
    if not xml_text:
        return items
    try:
        root = ET.fromstring(xml_text)
    except ET.ParseError:
        return items

    for elem in root.findall(".//item")[:15]:
        title = (elem.findtext("title") or "").strip()
        link = (elem.findtext("link") or default_url).strip()
        desc = strip_html(elem.findtext("description") or title)
        pub_date = elem.findtext("pubDate") or elem.findtext("dc:date")
        if not title:
            continue
        items.append(
            {
                "company": source_name,
                "domain": "",
                "source_name": source_name,
                "source_type": "FEED",
                "title": title[:255],
                "location": "India",
                "is_remote": "remote" in f"{title} {desc}".lower(),
                "salary_min": None,
                "salary_max": None,
                "source_url": link,
                "description": desc[:3500],
                "posted_at": parse_posted_at(pub_date),
            }
        )
    return items


async def collect_all_india_jobs(
    query: str,
    jsearch_key: str = "",
    adzuna_app_id: str = "",
    adzuna_app_key: str = "",
    jooble_key: str = "",
) -> List[Dict[str, Any]]:
    """Concurrently collect and normalize India-only jobs across all configured providers."""
    async with httpx.AsyncClient(timeout=15.0, follow_redirects=True) as client:
        tasks = [
            fetch_greenhouse_india(client),
            fetch_lever_india(client),
            fetch_india_remote_boards(client, query),
            fetch_jsearch_india(client, query, jsearch_key),
            fetch_adzuna_india(client, query, adzuna_app_id, adzuna_app_key),
            fetch_jooble_india(client, query, jooble_key),
        ]
        results = await asyncio.gather(*tasks, return_exceptions=True)

    collected: List[Dict[str, Any]] = []
    for batch in results:
        if isinstance(batch, list):
            collected.extend(batch)
    return collected


GREENHOUSE_USA_BOARDS: Tuple[str, ...] = (
    "stripe", "databricks", "airbnb", "coinbase", "gitlab", "figma",
    "anthropic", "scaleai", "discord", "dropbox", "instacart", "robinhood",
    "cloudflare", "mongodb", "elastic", "reddit", "pinterest", "twilio",
    "okta", "datadog", "brex", "plaid", "gusto", "affirm", "chime",
    "lyft", "doordash", "duolingo", "coursera", "flexport", "samsara",
    "andurilindustries", "toast", "hubspot", "braze", "amplitude",
    "intercom", "launchdarkly", "vercel", "notion", "postman", "checkr",
    "rippling", "lattice", "webflow", "airtable", "grammarly", "zscaler",
    "crowdstrike", "confluent", "rubrik", "verkada", "benchling",
    # Verified live expansion boards
    "spacex", "lucidmotors", "rocketlab", "relativity", "waymo", "adyen",
    "fivetran", "netskope", "asana", "oura", "nuro", "sofi", "mercury",
    "neo4j", "peloton", "fastly", "pagerduty", "snorkelai", "newrelic",
    "squarespace", "circleci", "buildkite", "project44", "cockroachlabs",
    "typeform", "khanacademy", "motive", "upwork",
    # Stage 1 live-verified expansion (281 boards)
    "carvana", "veterinaryemergencygroupst", "equipmentsharecom", "urpt", "accenturefederalservices", "eosfitness",
    "skilledwoundcare", "langanengineeringandenvironmentalservicesllc", "centriaautism", "michelscorporation", "westernveterinarypartnersllc", "surgerypartners",
    "ecpcareers", "luminishealth", "plscareers", "vitalcaringgroup", "doordashusa", "loenbro",
    "morganmorganjobsapplynow", "hearst", "arco", "horacemannagents", "convenientmd", "axon",
    "esri", "coreweave", "medelitellc", "olsson", "onemedical", "charliehealth",
    "revolutionmedicines", "veterinarypracticepartners", "holderconstruction", "bibibopcareers", "comprehensivemobilecare", "aloyoga",
    "marksman", "cssmerge", "k2spacecorporation", "roblox", "thesciongroupllc", "purestorage",
    "allybehaviorcenters", "asm", "formlabs", "greenthumbindustries", "resultspt", "blueskytelepsych",
    "flyzipline", "grvty", "altentechnologyusa", "xometry", "curaleaf", "astspacemobile",
    "natera", "guidepostmontessori", "eliotcommunityhumanservices", "vast", "machindustries", "thegialliancemanagementllccompany",
    "trueanomalyinc", "otterbein", "icapitalnetwork", "voyagertechnologiesinc", "connectionshealthsolutions", "chaosindustries",
    "gorjana", "fanaticscollectibles", "fanaticscommerce", "qualtrics", "ennoblecare", "arcodb",
    "valaratomics", "drayerpt", "generalmatter", "speechify", "scoutmotors", "sharkninjaoperatingllc",
    "pearceservices", "astranis", "divergent", "datavant2", "vetevolve", "systemstechnologyresearch",
    "silverado", "charliehealthoutreach", "bayada", "eositsolutions", "apexcompanies", "spsnorthamerica",
    "monsterenergy", "bozzuto", "specialtydentalbrands", "gotion", "tripactions", "atwellgroup",
    "42northdental", "agency", "dhpace", "oscar", "acornhealth", "triumvirateenvironmental",
    "rebuildmanufacturing", "welbehealth", "betatechnologiesinc", "lakefieldveterinarygroup", "alfredbeneschco", "familyofkidz",
    "block", "via", "abclegalservices", "powerx", "axsometherapeutics", "noxgroup",
    "appian", "thenewyorktimes", "specialty1", "flagshippioneeringinc", "industrialelectricmanufacturing", "amn",
    "atoms", "cannondesign", "ursamajor", "vardaspace", "apartmentlife", "allcareers",
    "wilsonelserattorneys", "advancedtechnologyservices", "hellofresh", "sonyinteractiveentertainmentglobal", "vailclinicincdbavailhealthhospital", "smxtech",
    "snapmobileinc", "reformation", "madisonreedcolorbar", "bgeinc", "figureai", "dental365",
    "bluelinkwireless", "lgelectronics", "ixllearning", "tsg", "wellthy-care-network", "lpc",
    "jjus", "oldcastlebuildingenvelope", "digitalocean98", "point72", "kyopositions", "nerostechnologies",
    "toojaysdeli", "klaviyo", "luxinfusion", "nebius", "riotgames", "muonspace",
    "asteralabs", "gleanwork", "fairsteadescllc", "trace3", "lilasciences", "helpinghandsfamily",
    "terrapowerllc", "gomotive", "wundermanthompson", "tegnainc", "tenstorrent", "proof",
    "blackbirdhealth", "justworks", "sohohouseco", "janestreet", "dlrgroup", "boxinc",
    "unitedveincenters", "redwoodmaterials", "jensenhughes", "theperiscopegroup", "ionq", "philzcoffeecareers",
    "psiquantum", "woolpert", "nscaleoperationsukltd", "betterhelp", "monks", "oneoncology",
    "modernanimal", "quince", "communitymanager", "veeamsoftware", "aegworldwide", "gibsondunn",
    "84674th44metrea9999", "planetlabs", "syskahennessy", "precisionmedicinegroup", "alphasense", "pmg",
    "imc", "fanaticsfbg", "avepoint", "drweng", "westmonroe4", "simtrabps",
    "celonis", "thinkacademyus", "diginnother", "ripple", "nice", "sentinellabs",
    "infuse", "crunchyroll", "praxisprecisionmedicines", "missionhealthcare", "coupang", "urbancompass",
    "feverup", "chainguard", "addepar1", "hasbro", "axiomtalentplatform", "zetaglobal",
    "anthromededucation", "wppmedia", "sonymusicentertainment", "okx", "powerdigitalmarketing", "optiverus",
    "cookunity", "bursonglobalcareers", "dept", "freedomconsulting", "anaplan", "blankstreet",
    "scopely", "epicgames", "grafanalabs", "mejuri", "summittherapeutics", "graphcore",
    "guidepoint", "lush", "pfm", "coupanginternal", "thirdbridge", "catonetworks",
    "innodatainc", "capco", "accelschools", "helsing", "opentable", "vanleeuwenicecream",
    "erc8585757pathlight53t353", "wizinc", "ogilvy", "unitedfirm", "opswat", "artefactlinkedin",
    "hubspotjobs", "thehutgroup", "referralsuseonly", "castrol", "wpp", "quberesearchandtechnologies",
    "waldensecurity", "valtech", "agoda", "flix", "payoneer", "binance",
    "artefact", "wolt", "ubiquiti", "biermanautismcenters", "sezzle", "vmlenterprisesolutions",
    "pulse", "jjsnackfoods", "btgpactual", "xpinc", "humanagency",
)

LEVER_USA_BOARDS: Tuple[str, ...] = (
    # Live-verified boards (26 dead HTTP 404 slugs pruned in Phase 1)
    "palantir", "wealthfront", "zoox", "ro", "outreach", "matchgroup", "rigetti",
    "spotify", "shieldai",  # HTTP 200 currently empty; retained for future postings
    # Stage 1 live-verified expansion (52 boards)
    "CesiumAstro", "roshalimaging", "veeva", "lyrahealth", "cfsenergy", "sunsrce",
    "Aprio", "murgadoautomotive", "ghj", "networkconnex", "xcimer", "heyrowan",
    "disher", "premiertruck", "allegiantair", "lessen", "bfsaulhotels", "penumbrainc",
    "actionlife", "sonarsource", "hermeus", "saviynt", "avalerehealth", "brillio-2",
    "menta", "crypto", "woven-by-toyota", "circadiahealth", "pointclickcare", "boxlunch",
    "field-ai", "filevine", "megaport", "gopuff", "xsolla", "pigment",
    "amtengineering", "waabi", "togetherhood", "includedhealth", "getwingapp", "velaura",
    "life", "andersencorp", "cagents", "lunaphysicaltherapy", "tryjeeves", "ciandt",
    "rws", "despegar", "unlimit", "farfetch",
)

ASHBY_USA_BOARDS: Tuple[str, ...] = (
    "openai", "anthropic", "notion", "linear", "vercel", "supabase",
    "ramp", "retool", "modal", "cohere", "perplexity", "vanta", "crusoe",
    "harvey", "sierra", "writer", "watershed", "ironclad", "zip", "clay",
    "langchain", "pinecone", "replicate", "runway", "hex", "census",
    "dagster", "posthog", "raycast", "replit", "render", "neon", "resend",
    "clerk", "axiom", "sentry", "statsig", "ashby", "deel", "mercury",
    "abridge", "hippocraticai", "anyscale", "fireworks", "together",
    # Verified live expansion boards
    "cognition", "baseten", "temporal", "decagon", "elevenlabs", "exa",
    "parallel", "plane", "deepgram", "whop", "livekit", "workos", "apollo",
    "attio", "e2b", "pika", "midjourney", "motherduck", "mintlify", "speakeasy",
    # Stage 1 live-verified expansion (148 boards)
    "allarahealth", "renuity", "saronic", "snowflake", "fira-health", "hadrian-automation",
    "Clera", "sailorhealth", "base-power", "alpacahealth", "skydio", "horizon3ai",
    "finni-health", "fluidstack", "airwallex", "hims-and-hers", "barnes", "1x",
    "apex-technology-inc", "radiant-industries", "lambda", "applied", "formenergy", "plaid",
    "current-advisors", "legora", "rivianvw.tech", "wayve", "mebe", "deaa6ad2-d184-436b-b69e-17f761da1d94",
    "bjakcareer", "clickhouse", "marianaminerals", "Antares", "cowboyspace", "regent",
    "upchurch", "maintainx", "NorthwoodSpace", "cerebras", "kong", "Profound",
    "etched", "handshake", "t1energy", "illumio", "trm-labs", "headway",
    "openloophealth", "hinge-health", "spoton", "small-door-veterinary", "Sondermind", "vultr",
    "bravehealth", "talkiatry", "reliable-robotics", "range", "themuralgroup", "EliseAI",
    "factory", "embedding-vc", "whoop", "industrious", "opengov", "socure",
    "serval", "bedrock-robotics", "1password", "meter", "talentful", "Commure",
    "delinea", "benchling", "terac", "mistral.ai", "xona-space", "neko-health",
    "rothys", "halter", "mecka.ai", "higgsfieldai", "directive", "nooks",
    "gen-digital", "monday.com", "New-Story-Schools-PA", "helion", "claylabs", "equip",
    "coderabbit", "checkout.com", "Rogo", "positive-development", "suno", "uipath",
    "osmo", "42dot", "nubank", "voleon", "ddn", "tekion",
    "instructure", "n8n", "omnea", "Perk", "docker", "Pear-VC",
    "humanoid", "kraken.com", "riveron", "dualentry", "telus-digital", "dandy",
    "happyrobot.ai", "pragmatike", "cogent-security", "zuru", "sensor-tower", "overview",
    "harmattan-ai", "hirehangar", "xero", "lovable", "polene-paris", "the-exploration-company",
    "irissoftwaregroup", "anyone-ai", "sprinter-health", "forus", "salmon-group", "leland",
    "legionhealth", "krakentech", "fab2", "blp-digital", "lilt-production", "lumilens",
    "Wonderful", "arrive", "relay", "lightspeedhq", "breakmark", "egym",
    "airapps", "nord-security", "reteam", "toogeza",
)

WORKDAY_USA_BOARDS: Tuple[Tuple[str, str, str, str], ...] = (
    ("NVIDIA", "nvidia.wd5.myworkdayjobs.com", "nvidia", "NVIDIAExternalCareerSite"),
    ("Salesforce", "salesforce.wd12.myworkdayjobs.com", "salesforce", "External_Career_Site"),
    ("Adobe", "adobe.wd5.myworkdayjobs.com", "adobe", "external_experienced"),
    ("Cisco", "cisco.wd5.myworkdayjobs.com", "cisco", "Cisco_Careers"),
    ("Intel", "intel.wd1.myworkdayjobs.com", "intel", "External"),
    ("Target", "target.wd5.myworkdayjobs.com", "target", "targetcareers"),
    ("Walmart", "walmart.wd5.myworkdayjobs.com", "walmart", "WalmartExternal"),
    ("Capital One", "capitalone.wd12.myworkdayjobs.com", "capitalone", "Capital_One"),
    ("Visa", "visa.wd5.myworkdayjobs.com", "visa", "Visa"),
    ("Mastercard", "mastercard.wd1.myworkdayjobs.com", "mastercard", "CorporateCareers"),
    ("PayPal", "paypal.wd1.myworkdayjobs.com", "paypal", "jobs"),
    ("Workday", "workday.wd5.myworkdayjobs.com", "workday", "Workday"),
    # Verified live expansion boards (Finance, Telecom, Tech, Healthcare)
    ("Bank of America", "ghr.wd1.myworkdayjobs.com", "ghr", "Lateral-US"),
    ("Verizon", "verizon.wd12.myworkdayjobs.com", "verizon", "verizon-careers"),
    ("HP", "hp.wd5.myworkdayjobs.com", "hp", "ExternalCareerSite"),
    ("Cigna", "cigna.wd5.myworkdayjobs.com", "cigna", "cignacareers"),
    ("Humana", "humana.wd5.myworkdayjobs.com", "humana", "Humana_External_Career_Site"),
)


def _is_recent_posting(posted_at: datetime, max_age_days: int = 90) -> bool:
    return posted_at >= (datetime.utcnow() - timedelta(days=max_age_days))


def _ensure_ats_stats(stats: Optional[Dict[str, Any]]) -> None:
    if stats is None:
        return
    for key in (
        "requests_made",
        "boards_checked",
        "boards_active",
        "boards_complete",
        "boards_partial",
        "boards_rate_limited",
        "boards_failed",
        "raw_fetched",
        "valid_usa",
        "skipped_non_usa",
        "skipped_expired",
        "skipped_duplicates",
        "skipped_invalid",
        "api_failures",
        "rate_limit_errors",
    ):
        stats.setdefault(key, 0)
    stats.setdefault("complete_boards", [])
    stats.setdefault("board_results", [])


def _parse_retry_after_seconds(header_val: Optional[str]) -> Optional[float]:
    """Parse HTTP Retry-After header (numeric seconds or HTTP-date) into non-negative seconds."""
    if not header_val:
        return None
    raw = str(header_val).strip()
    if not raw:
        return None
    try:
        return max(0.0, float(raw))
    except ValueError:
        pass
    try:
        dt = parsedate_to_datetime(raw)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return max(0.0, (dt - datetime.now(timezone.utc)).total_seconds())
    except (TypeError, ValueError):
        return None


async def fetch_greenhouse_usa(
    client: httpx.AsyncClient,
    boards: Optional[Tuple[str, ...]] = None,
    max_per_board: Optional[int] = None,
    concurrency: int = 6,
    stats: Optional[Dict[str, Any]] = None,
) -> List[Dict[str, Any]]:
    """Fetch all published, active USA jobs from public Greenhouse company boards."""
    _ensure_ats_stats(stats)
    board_list = tuple(boards or GREENHOUSE_USA_BOARDS)
    sem = asyncio.Semaphore(max(1, concurrency))
    seen_urls: set[str] = set()
    items: List[Dict[str, Any]] = []

    async def _one(board: str) -> List[Dict[str, Any]]:
        out: List[Dict[str, Any]] = []
        async with sem:
            if stats is not None:
                stats["boards_checked"] += 1
                stats["requests_made"] += 1
            try:
                resp = await client.get(
                    f"https://boards-api.greenhouse.io/v1/boards/{board}/jobs",
                    params={"content": "true"},
                    timeout=httpx.Timeout(30.0, connect=8.0),
                )
                if resp.status_code == 429 and stats is not None:
                    stats["rate_limit_errors"] += 1
                if resp.status_code != 200:
                    if stats is not None:
                        stats["boards_failed"] += 1
                    return []
                jobs = resp.json().get("jobs") or []
                if not isinstance(jobs, list):
                    if stats is not None:
                        stats["boards_failed"] += 1
                    return []
                truncated = False
                if stats is not None:
                    stats["boards_active"] += 1
                    stats["raw_fetched"] += len(jobs)
                for j in jobs:
                    if not isinstance(j, dict):
                        continue
                    title = _normalize_whitespace(strip_html(j.get("title") or ""))
                    url = _normalize_apply_url(j.get("absolute_url"))
                    if not title or not url:
                        if stats is not None:
                            stats["skipped_invalid"] += 1
                        continue
                    loc = _normalize_whitespace((j.get("location") or {}).get("name") or "")
                    desc = strip_html(j.get("content") or title)
                    is_remote = "remote" in f"{title} {loc}".lower()
                    if not is_usa_job(loc, "", title, is_remote=is_remote, description=desc):
                        if stats is not None:
                            stats["skipped_non_usa"] += 1
                        continue
                    posted_at = parse_posted_at(j.get("updated_at") or j.get("first_published"))
                    if not _is_recent_posting(posted_at, 90):
                        if stats is not None:
                            stats["skipped_expired"] += 1
                        continue
                    gh_id = str(j.get("id") or "").strip()
                    out.append(
                        {
                            "company": board.capitalize(),
                            "domain": f"{board}.com",
                            "source_name": "Greenhouse ATS",
                            "source_type": "FEED",
                            "source_base_url": "https://boards-api.greenhouse.io",
                            "provider_job_id": f"gh:{gh_id}" if gh_id else None,
                            "title": title,
                            "location": _normalize_usa_location(loc),
                            "is_remote": is_remote,
                            "salary_min": None,
                            "salary_max": None,
                            "source_url": url,
                            "description": desc[:3500],
                            "posted_at": posted_at,
                        }
                    )
                    if max_per_board is not None and len(out) >= max_per_board:
                        truncated = True
                        break
                if stats is not None and not truncated:
                    b_low = board.lower()
                    stats["complete_boards"].append(f"boards.greenhouse.io/{b_low}/")
                    stats["complete_boards"].append(f"job-boards.greenhouse.io/{b_low}/")
            except Exception as exc:
                if stats is not None:
                    stats["boards_failed"] += 1
                    stats["api_failures"] += 1
                logger.debug(f"Greenhouse USA board {board} skipped: {exc}")
        return out

    batches = await asyncio.gather(*(_one(b) for b in board_list), return_exceptions=True)
    for batch in batches:
        if not isinstance(batch, list):
            continue
        for item in batch:
            uk = item["source_url"].lower().rstrip("/")
            if uk in seen_urls:
                if stats is not None:
                    stats["skipped_duplicates"] += 1
                continue
            seen_urls.add(uk)
            items.append(item)

    if stats is not None:
        stats["valid_usa"] += len(items)
    logger.info(f"Greenhouse USA | boards={len(board_list)} valid_usa={len(items)}")
    return items


async def fetch_lever_usa(
    client: httpx.AsyncClient,
    boards: Optional[Tuple[str, ...]] = None,
    max_per_board: Optional[int] = None,
    concurrency: int = 5,
    stats: Optional[Dict[str, Any]] = None,
) -> List[Dict[str, Any]]:
    """Fetch all published, active USA jobs from public Lever company boards with complete pagination."""
    _ensure_ats_stats(stats)
    board_list = tuple(boards or LEVER_USA_BOARDS)
    sem = asyncio.Semaphore(max(1, concurrency))
    seen_urls: set[str] = set()
    items: List[Dict[str, Any]] = []

    async def _one(board: str) -> List[Dict[str, Any]]:
        out: List[Dict[str, Any]] = []
        async with sem:
            if stats is not None:
                stats["boards_checked"] += 1
            skip = 0
            page_size = 100
            board_ok = False
            completed_cleanly = False
            seen_ids_on_board: set[str] = set()
            while max_per_board is None or len(out) < max_per_board:
                if stats is not None:
                    stats["requests_made"] += 1
                try:
                    resp = await client.get(
                        f"https://api.lever.co/v0/postings/{board}",
                        params={"mode": "json", "limit": page_size, "skip": skip},
                        timeout=httpx.Timeout(25.0, connect=8.0),
                    )
                    if resp.status_code == 429 and stats is not None:
                        stats["rate_limit_errors"] += 1
                    if resp.status_code != 200:
                        if stats is not None and resp.status_code >= 500:
                            stats["api_failures"] += 1
                        break
                    postings = resp.json()
                    if not isinstance(postings, list):
                        break
                    if not postings:
                        board_ok = True
                        completed_cleanly = True
                        break
                    board_ok = True
                    if stats is not None:
                        stats["raw_fetched"] += len(postings)
                    new_ids = 0
                    truncated = False
                    for j in postings:
                        if not isinstance(j, dict):
                            continue
                        lv_id = str(j.get("id") or "").strip()
                        if lv_id and lv_id in seen_ids_on_board:
                            continue
                        if lv_id:
                            seen_ids_on_board.add(lv_id)
                            new_ids += 1
                        cats = j.get("categories") or {}
                        all_locs = cats.get("allLocations") or []
                        primary_loc = _normalize_whitespace(cats.get("location") or "")
                        loc_joined = primary_loc or "; ".join(str(x) for x in all_locs if x)
                        country = _normalize_whitespace(j.get("country") or "")
                        title = _normalize_whitespace(strip_html(j.get("text") or ""))
                        url = _normalize_apply_url(j.get("hostedUrl"), j.get("applyUrl") or "")
                        if not title or not url:
                            if stats is not None:
                                stats["skipped_invalid"] += 1
                            continue
                        desc = strip_html(j.get("descriptionPlain") or j.get("description") or title)
                        is_remote = (
                            "remote" in f"{title} {loc_joined}".lower()
                            or "remote" in str(j.get("workplaceType") or "").lower()
                        )
                        if not is_usa_job(loc_joined, country, title, is_remote=is_remote, description=desc):
                            if stats is not None:
                                stats["skipped_non_usa"] += 1
                            continue
                        posted_at = parse_posted_at(j.get("createdAt"))
                        if not _is_recent_posting(posted_at, 90):
                            if stats is not None:
                                stats["skipped_expired"] += 1
                            continue
                        out.append(
                            {
                                "company": board.capitalize(),
                                "domain": f"{board}.com",
                                "source_name": "Lever ATS",
                                "source_type": "FEED",
                                "source_base_url": "https://api.lever.co",
                                "provider_job_id": f"lv:{lv_id.lower()}" if lv_id else None,
                                "title": title,
                                "location": _normalize_usa_location(loc_joined or ("Remote, USA" if is_remote else "United States")),
                                "is_remote": is_remote,
                                "salary_min": None,
                                "salary_max": None,
                                "source_url": url,
                                "description": desc[:3500],
                                "posted_at": posted_at,
                            }
                        )
                        if max_per_board is not None and len(out) >= max_per_board:
                            truncated = True
                            break
                    if truncated:
                        break
                    if len(postings) < page_size:
                        completed_cleanly = True
                        break
                    if new_ids == 0:
                        completed_cleanly = True
                        break
                    skip += len(postings)
                except Exception as exc:
                    if stats is not None:
                        stats["api_failures"] += 1
                    logger.debug(f"Lever USA board {board} skipped: {exc}")
                    break
            if stats is not None:
                if board_ok:
                    stats["boards_active"] += 1
                    if completed_cleanly:
                        stats["complete_boards"].append(f"jobs.lever.co/{board.lower()}/")
                else:
                    stats["boards_failed"] += 1
        return out

    batches = await asyncio.gather(*(_one(b) for b in board_list), return_exceptions=True)
    for batch in batches:
        if not isinstance(batch, list):
            continue
        for item in batch:
            uk = item["source_url"].lower().rstrip("/")
            if uk in seen_urls:
                if stats is not None:
                    stats["skipped_duplicates"] += 1
                continue
            seen_urls.add(uk)
            items.append(item)

    if stats is not None:
        stats["valid_usa"] += len(items)
    logger.info(f"Lever USA | boards={len(board_list)} valid_usa={len(items)}")
    return items


async def fetch_ashby_usa(
    client: httpx.AsyncClient,
    boards: Optional[Tuple[str, ...]] = None,
    max_per_board: Optional[int] = None,
    concurrency: int = 6,
    stats: Optional[Dict[str, Any]] = None,
) -> List[Dict[str, Any]]:
    """Fetch all published, active USA jobs from public Ashby job boards including secondary locations."""
    _ensure_ats_stats(stats)
    board_list = tuple(boards or ASHBY_USA_BOARDS)
    sem = asyncio.Semaphore(max(1, concurrency))
    seen_urls: set[str] = set()
    items: List[Dict[str, Any]] = []

    async def _one(board: str) -> List[Dict[str, Any]]:
        out: List[Dict[str, Any]] = []
        async with sem:
            if stats is not None:
                stats["boards_checked"] += 1
                stats["requests_made"] += 1
            try:
                resp = await client.get(
                    f"https://api.ashbyhq.com/posting-api/job-board/{board}",
                    params={"includeCompensation": "true"},
                    timeout=httpx.Timeout(30.0, connect=8.0),
                )
                if resp.status_code == 429 and stats is not None:
                    stats["rate_limit_errors"] += 1
                if resp.status_code != 200:
                    if stats is not None:
                        stats["boards_failed"] += 1
                    return []
                jobs = resp.json().get("jobs") or []
                if not isinstance(jobs, list):
                    if stats is not None:
                        stats["boards_failed"] += 1
                    return []
                truncated = False
                if stats is not None:
                    stats["boards_active"] += 1
                    stats["raw_fetched"] += len(jobs)
                for j in jobs:
                    if not isinstance(j, dict):
                        continue
                    if j.get("isListed") is False:
                        if stats is not None:
                            stats["skipped_invalid"] += 1
                        continue
                    title = _normalize_whitespace(strip_html(j.get("title") or ""))
                    url = _normalize_apply_url(j.get("jobUrl"), j.get("applyUrl") or "")
                    if not title or not url:
                        if stats is not None:
                            stats["skipped_invalid"] += 1
                        continue
                    primary_loc = _normalize_whitespace(j.get("location") or "")
                    sec_locs = [
                        _normalize_whitespace(str(s.get("location") if isinstance(s, dict) else s))
                        for s in (j.get("secondaryLocations") or [])
                    ]
                    all_loc_parts = [p for p in [primary_loc, *sec_locs] if p]
                    loc_str = "; ".join(dict.fromkeys(all_loc_parts))
                    addr = ((j.get("address") or {}).get("postalAddress") or {})
                    country = _normalize_whitespace(str(addr.get("addressCountry") or ""))
                    is_remote = bool(j.get("isRemote")) or ("remote" in f"{title} {loc_str}".lower())
                    desc = strip_html(j.get("descriptionPlain") or j.get("descriptionHtml") or title)

                    # Check primary/secondary locations for USA match
                    matched_us_loc = ""
                    if is_usa_job(primary_loc, country, title, is_remote=is_remote, description=desc):
                        matched_us_loc = primary_loc or ("Remote, USA" if is_remote else "United States")
                    else:
                        for sec in sec_locs:
                            if sec and is_usa_job(sec, "", title, is_remote=is_remote, description=desc):
                                matched_us_loc = sec
                                break
                    if not matched_us_loc:
                        if stats is not None:
                            stats["skipped_non_usa"] += 1
                        continue

                    posted_at = parse_posted_at(j.get("publishedAt"))
                    if not _is_recent_posting(posted_at, 90):
                        if stats is not None:
                            stats["skipped_expired"] += 1
                        continue

                    s_min, s_max = None, None
                    comp = j.get("compensation") or {}
                    comp_summary = comp.get("compensationTierSummary") or ""
                    if comp_summary:
                        s_min, s_max = _parse_jooble_salary(comp_summary)
                    ab_id = str(j.get("id") or "").strip()

                    out.append(
                        {
                            "company": board.capitalize(),
                            "domain": f"{board}.com",
                            "source_name": "Ashby ATS",
                            "source_type": "FEED",
                            "source_base_url": "https://api.ashbyhq.com",
                            "provider_job_id": f"ab:{ab_id}" if ab_id else None,
                            "title": title,
                            "location": _normalize_usa_location(matched_us_loc),
                            "is_remote": is_remote,
                            "salary_min": s_min,
                            "salary_max": s_max,
                            "source_url": url,
                            "description": desc[:3500],
                            "posted_at": posted_at,
                        }
                    )
                    if max_per_board is not None and len(out) >= max_per_board:
                        truncated = True
                        break
                if stats is not None and not truncated:
                    stats["complete_boards"].append(f"jobs.ashbyhq.com/{board.lower()}/")
            except Exception as exc:
                if stats is not None:
                    stats["boards_failed"] += 1
                    stats["api_failures"] += 1
                logger.debug(f"Ashby USA board {board} skipped: {exc}")
        return out

    batches = await asyncio.gather(*(_one(b) for b in board_list), return_exceptions=True)
    for batch in batches:
        if not isinstance(batch, list):
            continue
        for item in batch:
            uk = item["source_url"].lower().rstrip("/")
            if uk in seen_urls:
                if stats is not None:
                    stats["skipped_duplicates"] += 1
                continue
            seen_urls.add(uk)
            items.append(item)

    if stats is not None:
        stats["valid_usa"] += len(items)
    logger.info(f"Ashby USA | boards={len(board_list)} valid_usa={len(items)}")
    return items


async def fetch_workday_usa(
    client: httpx.AsyncClient,
    boards: Optional[Tuple[Tuple[str, str, str, str], ...]] = None,
    max_pages_per_board: int = 100,
    page_size: int = 20,
    search_text: str = "",
    concurrency: int = 1,
    request_delay: float = 0.35,
    inter_board_delay: float = 0.75,
    max_retries: int = 3,
    base_backoff_seconds: float = 1.5,
    max_backoff_seconds: float = 15.0,
    stats: Optional[Dict[str, Any]] = None,
) -> List[Dict[str, Any]]:
    """Fetch active USA jobs from public Workday CXS endpoints with sequential pacing, exponential backoff & Retry-After."""
    _ensure_ats_stats(stats)
    board_list = tuple(boards or WORKDAY_USA_BOARDS)
    safe_concurrency = max(1, int(concurrency or 1))
    sem = asyncio.Semaphore(safe_concurrency)
    seen_urls: set[str] = set()
    items: List[Dict[str, Any]] = []

    async def _one(company_name: str, host: str, tenant: str, site: str) -> List[Dict[str, Any]]:
        out: List[Dict[str, Any]] = []
        api_url = f"https://{host}/wday/cxs/{tenant}/{site}/jobs"
        async with sem:
            if stats is not None:
                stats["boards_checked"] += 1
            board_ok = False
            completed_cleanly = False
            board_rate_limited = False
            board_error: Optional[str] = None
            board_requests = 0
            board_raw = 0
            board_rl_hits = 0
            seen_paths: set[str] = set()
            known_total = 0
            offset_reached = 0
            for page in range(max(1, max_pages_per_board)):
                offset = page * page_size
                resp: Optional[httpx.Response] = None
                for attempt in range(max(0, max_retries) + 1):
                    if stats is not None:
                        stats["requests_made"] += 1
                    board_requests += 1
                    try:
                        resp = await client.post(
                            api_url,
                            json={
                                "appliedFacets": {},
                                "limit": page_size,
                                "offset": offset,
                                "searchText": search_text,
                            },
                            headers={
                                "Content-Type": "application/json",
                                "Accept": "application/json",
                                "Origin": f"https://{host}",
                                "Referer": f"https://{host}/{site}",
                            },
                            timeout=httpx.Timeout(25.0, connect=8.0),
                        )
                        if resp.status_code == 429:
                            board_rl_hits += 1
                            if stats is not None:
                                stats["rate_limit_errors"] += 1
                            retry_after = _parse_retry_after_seconds(resp.headers.get("retry-after"))
                            if retry_after is not None and retry_after > max_backoff_seconds:
                                board_rate_limited = True
                                board_error = f"http_429_retry_after_{int(retry_after)}s"
                                resp = None
                                break
                            if attempt < max_retries:
                                exp_backoff = min(max_backoff_seconds, base_backoff_seconds * (2 ** attempt))
                                sleep_s = max(retry_after, exp_backoff) if retry_after is not None else exp_backoff
                                if sleep_s > 0:
                                    await asyncio.sleep(sleep_s)
                                continue
                            board_rate_limited = True
                            board_error = "http_429_retries_exhausted"
                            resp = None
                            break
                        if resp.status_code in (500, 502, 503, 504):
                            if attempt < max_retries:
                                exp_backoff = min(max_backoff_seconds, base_backoff_seconds * (2 ** attempt))
                                if exp_backoff > 0:
                                    await asyncio.sleep(exp_backoff)
                                continue
                            board_error = f"http_{resp.status_code}"
                            if stats is not None:
                                stats["api_failures"] += 1
                            resp = None
                            break
                        if resp.status_code != 200:
                            board_error = f"http_{resp.status_code}"
                            resp = None
                            break
                        break
                    except Exception as exc:
                        if attempt < max_retries:
                            exp_backoff = min(max_backoff_seconds, base_backoff_seconds * (2 ** attempt))
                            if exp_backoff > 0:
                                await asyncio.sleep(exp_backoff)
                            continue
                        board_error = repr(exc)[:160]
                        if stats is not None:
                            stats["api_failures"] += 1
                        logger.debug(f"Workday USA board {company_name} skipped: {exc}")
                        resp = None
                        break
                if resp is None or resp.status_code != 200:
                    break
                try:
                    data = resp.json()
                except Exception:
                    board_error = "invalid_json"
                    if stats is not None:
                        stats["api_failures"] += 1
                    break
                postings = data.get("jobPostings") or []
                if not isinstance(postings, list) or not postings:
                    if not board_rate_limited and not board_error and (known_total == 0 or offset >= known_total):
                        board_ok = True
                        completed_cleanly = True
                    break
                board_ok = True
                board_raw += len(postings)
                if stats is not None:
                    stats["raw_fetched"] += len(postings)
                new_paths = 0
                for j in postings:
                    if not isinstance(j, dict):
                        continue
                    title = _normalize_whitespace(strip_html(j.get("title") or ""))
                    ext_path = (j.get("externalPath") or "").strip()
                    if not title or not ext_path:
                        if stats is not None:
                            stats["skipped_invalid"] += 1
                        continue
                    if ext_path in seen_paths:
                        continue
                    seen_paths.add(ext_path)
                    new_paths += 1
                    job_url = f"https://{host}/{site}{ext_path}" if ext_path.startswith("/") else _normalize_apply_url(ext_path)
                    if not job_url:
                        if stats is not None:
                            stats["skipped_invalid"] += 1
                        continue
                    loc_text = _normalize_whitespace(j.get("locationsText") or "")
                    posted_raw = str(j.get("postedOn") or "").replace("Posted ", "").strip()
                    posted_at = parse_posted_at(posted_raw)
                    if posted_raw and not _is_recent_posting(posted_at, 90):
                        if stats is not None:
                            stats["skipped_expired"] += 1
                        continue
                    bullets = " ".join(str(b) for b in (j.get("bulletFields") or []))
                    is_remote = "remote" in f"{title} {loc_text} {bullets}".lower()
                    if not is_usa_job(loc_text, "", title, is_remote=is_remote, description=bullets):
                        if stats is not None:
                            stats["skipped_non_usa"] += 1
                        continue
                    desc_parts = [f"{title} at {company_name} ({loc_text})."]
                    if bullets:
                        desc_parts.append(bullets)
                    req_id = ext_path.rsplit("/job/", 1)[-1] if "/job/" in ext_path else ""
                    out.append(
                        {
                            "company": company_name,
                            "domain": f"{tenant}.com",
                            "source_name": "Workday ATS",
                            "source_type": "FEED",
                            "source_base_url": "https://myworkdayjobs.com",
                            "provider_job_id": f"wd:{req_id}"[:180] if req_id else None,
                            "title": title,
                            "location": _normalize_usa_location(loc_text or ("Remote, USA" if is_remote else "United States")),
                            "is_remote": is_remote,
                            "salary_min": None,
                            "salary_max": None,
                            "source_url": job_url,
                            "description": " ".join(desc_parts)[:3500],
                            "posted_at": posted_at,
                        }
                    )
                page_total = int(data.get("total") or 0)
                if page_total > known_total:
                    known_total = page_total
                offset_reached = offset + len(postings)
                if known_total > 0 and offset_reached >= known_total:
                    completed_cleanly = True
                    break
                if known_total == 0 and len(postings) < page_size:
                    completed_cleanly = True
                    break
                if new_paths == 0:
                    break
                if request_delay > 0:
                    await asyncio.sleep(request_delay)

            is_complete = bool(board_ok and completed_cleanly and not board_rate_limited and not board_error)
            if board_rate_limited:
                b_status = "RATE_LIMITED"
            elif board_error:
                b_status = "ERROR"
            elif is_complete:
                b_status = "COMPLETE"
            else:
                b_status = "PARTIAL"

            if stats is not None:
                if board_ok:
                    stats["boards_active"] += 1
                if is_complete:
                    stats["boards_complete"] += 1
                    stats["complete_boards"].append(f"{host.lower()}/{site.lower()}/job/")
                elif board_rate_limited:
                    stats["boards_rate_limited"] += 1
                    stats["boards_failed"] += 1
                elif board_error or not board_ok:
                    stats["boards_failed"] += 1
                else:
                    stats["boards_partial"] += 1
                stats["board_results"].append(
                    {
                        "company": company_name,
                        "host": host,
                        "tenant": tenant,
                        "site": site,
                        "status": b_status,
                        "requests": board_requests,
                        "raw_fetched": board_raw,
                        "valid_usa": len(out),
                        "known_total": known_total,
                        "offset_reached": offset_reached,
                        "rate_limit_hits": board_rl_hits,
                        "error": board_error,
                    }
                )
        return out

    if safe_concurrency == 1:
        batches = []
        for idx, b in enumerate(board_list):
            batches.append(await _one(*b))
            if inter_board_delay > 0 and idx + 1 < len(board_list):
                await asyncio.sleep(inter_board_delay)
    else:
        batches = await asyncio.gather(*(_one(*b) for b in board_list), return_exceptions=True)
    for batch in batches:
        if not isinstance(batch, list):
            continue
        for item in batch:
            uk = item["source_url"].lower().rstrip("/")
            if uk in seen_urls:
                if stats is not None:
                    stats["skipped_duplicates"] += 1
                continue
            seen_urls.add(uk)
            items.append(item)

    if stats is not None:
        stats["valid_usa"] += len(items)
    logger.info(f"Workday USA | boards={len(board_list)} valid_usa={len(items)}")
    return items


async def collect_all_usa_jobs(
    query: str,
    adzuna_app_id: str = "",
    adzuna_app_key: str = "",
    jooble_key: str = "",
    jsearch_key: str = "",
    max_pages: int = 2,
    jsearch_num_pages: int = 1,
    stats: Optional[Dict[str, Any]] = None,
    jooble_location: str = "United States",
    jooble_stats: Optional[Dict[str, Any]] = None,
) -> List[Dict[str, Any]]:
    """Concurrently collect and normalize USA jobs across Adzuna USA, Jooble USA, and JSearch USA."""
    async with httpx.AsyncClient(
        timeout=httpx.Timeout(45.0, connect=15.0),
        follow_redirects=True,
    ) as client:
        tasks = [
            fetch_adzuna_usa(
                client,
                query,
                adzuna_app_id,
                adzuna_app_key,
                max_pages=max_pages,
            ),
            fetch_jooble_usa(
                client,
                query,
                jooble_key,
                max_pages=max_pages,
                location=jooble_location,
                stats=jooble_stats,
            ),
        ]
        if jsearch_key:
            tasks.append(
                fetch_jsearch_usa(
                    client,
                    query,
                    jsearch_key,
                    num_pages=jsearch_num_pages,
                    stats=stats,
                )
            )
        results = await asyncio.gather(*tasks, return_exceptions=True)

    collected: List[Dict[str, Any]] = []
    for batch in results:
        if isinstance(batch, list):
            collected.extend(batch)
    return collected
