"""Shared Job360 Quality, Recency, Remote Eligibility, Canonicalization & Industry Helpers."""
from __future__ import annotations

import difflib
import re
import urllib.parse
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple

# ---------------------------------------------------------------------------
# 1. URL validation & canonicalization
# ---------------------------------------------------------------------------
_TRACKING_PARAM_PREFIXES = ("utm_", "mtm_", "pk_", "ga_", "hsa_")
_TRACKING_PARAMS = frozenset({
    "ref", "referrer", "src", "source", "sid", "gh_src", "oga",
    "lever-source", "lever-via", "fbclid", "gclid", "msclkid", "dclid",
    "mc_cid", "mc_eid", "se", "v", "trk", "trackingid", "refid", "campaign",
    "sharedby", "s", "from", "lang",
})
_KEEP_ID_PARAMS = frozenset({
    "gh_jid", "jk", "jobid", "job_id", "requisitionid", "reqid", "ashby_jid", "id", "vjk",
})
_GENERIC_HOST_SUFFIXES = (
    "greenhouse.io", "lever.co", "ashbyhq.com", "smartrecruiters.com",
    "myworkdayjobs.com", "myworkdaysite.com", "workday.com", "workable.com",
    "recruitee.com", "teamtailor.com", "personio.de", "personio.com",
    "bamboohr.com", "breezy.hr", "pinpointhq.com", "icims.com",
    "jooble.org", "adzuna.com", "adzuna.in", "indeed.com", "linkedin.com",
    "glassdoor.com", "ziprecruiter.com", "talent.com", "monster.com",
    "usajobs.gov", "jsearch.p.rapidapi.com", "naukri.com", "simplyhired.com",
)


def is_valid_application_url(url: str) -> bool:
    u = (url or "").strip()
    if not u or len(u) > 2000:
        return False
    try:
        p = urllib.parse.urlsplit(u)
    except ValueError:
        return False
    return p.scheme.lower() in ("http", "https") and bool(p.netloc) and "." in p.netloc


def canonicalize_application_url(url: str) -> str:
    """Canonicalize URL: strip tracking params/fragments, normalize host aliases, keep unique ATS ID params."""
    raw = (url or "").strip()
    if not raw:
        return ""
    try:
        p = urllib.parse.urlsplit(raw)
    except ValueError:
        return raw.lower().split("?")[0].rstrip("/")
    scheme = (p.scheme or "https").lower()
    netloc = p.netloc.lower()
    if netloc.startswith("www."):
        netloc = netloc[4:]
    # Normalize Greenhouse board host aliases
    if netloc in ("job-boards.greenhouse.io", "job-boards.eu.greenhouse.io"):
        netloc = "boards.greenhouse.io"
    elif netloc == "boards.eu.greenhouse.io":
        netloc = "boards.greenhouse.io"

    path = re.sub(r"/{2,}", "/", p.path).rstrip("/").lower()
    # Keep only unique job-identifying params
    kept: List[Tuple[str, str]] = []
    for k, v in urllib.parse.parse_qsl(p.query, keep_blank_values=False):
        kl = k.lower()
        if kl in _KEEP_ID_PARAMS:
            kept.append((kl, v.strip()))
        elif kl in _TRACKING_PARAMS or kl.startswith(_TRACKING_PARAM_PREFIXES):
            continue
    kept.sort()
    qs = urllib.parse.urlencode(kept)
    return urllib.parse.urlunsplit((scheme, netloc, path, qs, ""))


def url_authority_rank(url: str, provider_key: str = "") -> int:
    """Higher rank = more authoritative direct employer destination."""
    u = (url or "").lower()
    pk = (provider_key or "").lower()
    if pk in ("greenhouse", "lever", "ashby", "workday", "smartrecruiters", "workable", "recruitee", "teamtailor", "personio"):
        return 30
    if any(h in u for h in ("boards.greenhouse.io", "job-boards.greenhouse.io", "jobs.lever.co", "jobs.ashbyhq.com", "jobs.smartrecruiters.com", "myworkdayjobs.com")):
        return 30
    if "usajobs.gov" in u or pk == "usajobs":
        return 25
    if any(h in u for h in ("jooble.org", "adzuna.com", "talent.com", "simplyhired.com")):
        return 5
    if any(h in u for h in ("linkedin.com", "indeed.com", "glassdoor.com", "ziprecruiter.com")):
        return 10
    return 20 if u.startswith(("http://", "https://")) else 0


def extract_employer_domain(url: str, company_domain: str = "") -> str:
    """Return canonical employer domain, excluding generic ATS/aggregator hosts."""
    for candidate in (company_domain or "", url or ""):
        raw = candidate.strip()
        if not raw:
            continue
        if "://" not in raw:
            raw = f"https://{raw}"
        try:
            host = urllib.parse.urlsplit(raw).netloc.lower().split(":")[0]
        except ValueError:
            continue
        if host.startswith("www."):
            host = host[4:]
        if not host or "." not in host:
            continue
        if any(host == g or host.endswith(f".{g}") for g in _GENERIC_HOST_SUFFIXES):
            continue
        return host
    return ""


# ---------------------------------------------------------------------------
# 2. Promotional / event / talent-community exclusion
# ---------------------------------------------------------------------------
_PROMO_NON_VACANCY_TITLE_RE = re.compile(
    r"\b("
    r"connect with us at|"
    r"talent community|"
    r"talent pool|"
    r"talent network|"
    r"general application|"
    r"general interest|"
    r"expression of interest|"
    r"expressions of interest|"
    r"future opportunities|"
    r"future openings|"
    r"join our talent|"
    r"don'?t see (?:a |the right )?(?:role|fit|position)|"
    r"open application|"
    r"speculative application|"
    r"create your own role|"
    r"drop your resume|"
    r"submit your resume for future|"
    r"campus event|"
    r"career fair|"
    r"open house|"
    r"info(?:rmation)? session|"
    r"register for our|"
    r"iclr 202\d|neurips 202\d|icml 202\d|cvpr 202\d|grace hopper"
    r")\b",
    re.IGNORECASE,
)

# Guard legitimate roles that merely contain the word "Evergreen" in a job title (e.g. "Staff Nurse - Telemetry - Evergreen")
_REAL_CLINICAL_OR_NAMED_ROLE_RE = re.compile(
    r"\b(nurse|rn|lpn|physician|therapist|pharmacist|technician|engineer|developer|analyst|manager|director|specialist|coordinator|associate|representative|accountant|attorney|paralegal)\b",
    re.IGNORECASE,
)


def is_promotional_or_evergreen_listing(title: str, description: str = "") -> Tuple[bool, Optional[str]]:
    """Return (True, reason) for confirmed non-vacancy events, talent communities, or general-interest forms."""
    t = (title or "").strip()
    if not t:
        return True, "empty_title"
    m = _PROMO_NON_VACANCY_TITLE_RE.search(t)
    if m:
        matched = m.group(0).strip().lower()
        # Keep specific named openings like "Future Opportunities - BDR" only if clearly excluded?
        # Per policy, "Future Opportunities", "Expression of Interest", "Talent Community",
        # "General Application", and conference/event posts are explicitly excluded.
        return True, f"non_vacancy:{matched}"
    # Check opening snippet of JD only for pure talent-pool registrations
    if not _REAL_CLINICAL_OR_NAMED_ROLE_RE.search(t):
        head = (description or "")[:350]
        m2 = re.search(
            r"\b(this is not an active job posting|not hiring for a specific role|general talent pool)\b",
            head,
            re.IGNORECASE,
        )
        if m2:
            return True, f"non_vacancy_jd:{m2.group(0).lower()}"
    return False, None


# ---------------------------------------------------------------------------
# 3. Tiered recency classification (never fabricates posted_at!)
# ---------------------------------------------------------------------------
def utcnow_naive() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def classify_recency(posted_at: Optional[datetime], now: Optional[datetime] = None) -> Tuple[str, Optional[int]]:
    """Classify publication date into canonical buckets: very_recent, recent, active, older, stale, unknown."""
    if posted_at is None:
        return "unknown", None
    cur = now or utcnow_naive()
    p = posted_at.astimezone(timezone.utc).replace(tzinfo=None) if posted_at.tzinfo is not None else posted_at
    age_days = max(0, (cur - p).days)
    if age_days <= 7:
        return "very_recent", age_days
    if age_days <= 14:
        return "recent", age_days
    if age_days <= 30:
        return "active", age_days
    if age_days <= 45:
        return "older", age_days
    return "stale", age_days


# ---------------------------------------------------------------------------
# 4. US state extraction & 6-class Remote Eligibility Taxonomy
# ---------------------------------------------------------------------------
US_STATE_MAP: Dict[str, str] = {
    "alabama": "AL", "alaska": "AK", "arizona": "AZ", "arkansas": "AR", "california": "CA",
    "colorado": "CO", "connecticut": "CT", "delaware": "DE", "florida": "FL", "georgia": "GA",
    "hawaii": "HI", "idaho": "ID", "illinois": "IL", "indiana": "IN", "iowa": "IA",
    "kansas": "KS", "kentucky": "KY", "louisiana": "LA", "maine": "ME", "maryland": "MD",
    "massachusetts": "MA", "michigan": "MI", "minnesota": "MN", "mississippi": "MS", "missouri": "MO",
    "montana": "MT", "nebraska": "NE", "nevada": "NV", "new hampshire": "NH", "new jersey": "NJ",
    "new mexico": "NM", "new york": "NY", "north carolina": "NC", "north dakota": "ND", "ohio": "OH",
    "oklahoma": "OK", "oregon": "OR", "pennsylvania": "PA", "rhode island": "RI", "south carolina": "SC",
    "south dakota": "SD", "tennessee": "TN", "texas": "TX", "utah": "UT", "vermont": "VT",
    "virginia": "VA", "washington": "WA", "west virginia": "WV", "wisconsin": "WI", "wyoming": "WY",
    "district of columbia": "DC",
}
_VALID_STATE_CODES = frozenset(US_STATE_MAP.values())
_STATE_CODE_RE = re.compile(r",\s*([A-Z]{2})(?=[\s,;)/]|$)")
_REMOTE_STATE_RESTRICT_RE = re.compile(
    r"(?:remote\s*(?:in|within|only\s+in|\-|–|\(|:)\s*|must\s+reside\s+in\s+|open\s+to\s+residents\s+of\s+|located\s+in\s+|authorized\s+to\s+work\s+in\s+)"
    r"([A-Za-z][A-Za-z\s,/;]+?)(?:\.|\)|;|only|candidates|residents|$)",
    re.IGNORECASE,
)
_TZ_RE = re.compile(
    r"\b(EST|EDT|ET|CST|CDT|CT|MST|MDT|MT|PST|PDT|PT|Eastern\s+Time|Central\s+Time|Mountain\s+Time|Pacific\s+Time|US\s+time\s*zones?|Americas?\s+time\s*zones?)\b",
    re.IGNORECASE,
)
_WORK_AUTH_RE = re.compile(
    r"\b(U\.?S\.?\s+citizen(?:ship)?(?:\s+required)?|must\s+be\s+a\s+U\.?S\.?\s+citizen|authorized\s+to\s+work\s+in\s+the\s+U\.?S\.?|no\s+sponsorship|security\s+clearance(?:\s+required)?|TS/SCI|Secret\s+clearance|green\s+card)\b",
    re.IGNORECASE,
)
_HYBRID_RE = re.compile(r"\b(hybrid|days?\s+(?:a|per)\s+week\s+in[\s-]office|in[\s-]office\s+\d+\s+days?|partially\s+remote)\b", re.IGNORECASE)
_REMOTE_GLOBAL_RE = re.compile(r"\b(worldwide|work\s+from\s+anywhere|global(?:ly)?\s+remote|remote\s*[-–(]\s*(?:global|anywhere|worldwide)|anywhere\s+in\s+the\s+world)\b", re.IGNORECASE)


def extract_us_state_code(location: str) -> Optional[str]:
    loc = (location or "").strip()
    if not loc:
        return None
    for m in _STATE_CODE_RE.finditer(loc):
        code = m.group(1).upper()
        if code in _VALID_STATE_CODES:
            return code
    low = loc.lower()
    for name, code in US_STATE_MAP.items():
        if re.search(rf"(?<![a-z]){re.escape(name)}(?![a-z])", low):
            return code
    return None


def _extract_restricted_states(loc: str, desc: str) -> List[str]:
    found: List[str] = []
    # Check location string directly first (e.g. "Remote - CA, NY, TX" or "Remote (CA/NY)")
    if "remote" in (loc or "").lower():
        for m in re.finditer(r"(?:^|[,;\s(\-–/:])([A-Z]{2})(?=[\s,;)/\-–]|$)", loc):
            c = m.group(1)
            if c in _VALID_STATE_CODES and c not in found:
                found.append(c)
        loc_low = (loc or "").lower()
        for name, code in US_STATE_MAP.items():
            if re.search(rf"(?<![a-z]){re.escape(name)}(?![a-z])", loc_low) and code not in found:
                found.append(code)
    # Check explicit JD residency clauses
    for m in _REMOTE_STATE_RESTRICT_RE.finditer((desc or "")[:2000]):
        frag = m.group(1)
        for tok in re.findall(r"\b([A-Z]{2})\b", frag):
            if tok in _VALID_STATE_CODES and tok not in found:
                found.append(tok)
        frag_low = frag.lower()
        for name, code in US_STATE_MAP.items():
            if re.search(rf"(?<![a-z]){re.escape(name)}(?![a-z])", frag_low) and code not in found:
                found.append(code)
    # If >15 states listed, treat as broadly nationwide rather than narrow restriction
    if len(found) > 15:
        return []
    return sorted(found)


def classify_remote_eligibility(
    *,
    title: str = "",
    location: str = "",
    description: str = "",
    is_remote_flag: bool = False,
    structured_workplace: str = "",
) -> Dict[str, Any]:
    """Classify into 6 exact workplace types and extract eligibility metadata.

    Strictly guarantees HYBRID and ONSITE return is_remote=False.
    """
    sw = (structured_workplace or "").strip().lower()
    t = (title or "").strip()
    loc = (location or "").strip()
    tl_low = f"{t} {loc}".lower()
    desc_head = (description or "")[:1500]
    desc_low = desc_head.lower()

    # Extract timezone & work authorization hints regardless
    tz_matches = sorted({m.group(0).strip() for m in _TZ_RE.finditer(f"{tl_low} {desc_head}")}) if ("remote" in tl_low or is_remote_flag or "remote" in sw) else []
    auth_matches = sorted({m.group(0).strip() for m in _WORK_AUTH_RE.finditer(desc_head)})
    tz_str = ", ".join(tz_matches)[:120] or None
    auth_str = "; ".join(auth_matches)[:200] or None

    # 1. Structured ATS workplace field takes highest priority
    if "hybrid" in sw or "hybrid" in tl_low or _HYBRID_RE.search(desc_head[:500]):
        return {
            "workplace_type": "HYBRID",
            "work_mode": "Hybrid",
            "is_remote": False,
            "remote_eligibility": "NOT_REMOTE",
            "remote_state_restrictions": None,
            "remote_timezone_constraint": tz_str,
            "work_auth_requirement": auth_str,
        }

    is_explicit_onsite = sw in ("onsite", "on-site", "in-person", "office") or bool(
        re.search(r"\b(on[\s-]?site|in[\s-]?office\s+only|in[\s-]?person)\b", tl_low)
    )
    if is_explicit_onsite and not ("remote" in tl_low or sw == "remote"):
        return {
            "workplace_type": "ONSITE",
            "work_mode": "On-site",
            "is_remote": False,
            "remote_eligibility": "NOT_REMOTE",
            "remote_state_restrictions": None,
            "remote_timezone_constraint": None,
            "work_auth_requirement": auth_str,
        }

    # 2. Remote detection (structured flag or unambiguous title/location signal)
    has_remote_signal = (
        sw == "remote"
        or bool(is_remote_flag)
        or bool(re.search(r"\b(remote|telework|work\s+from\s+home|wfh)\b", tl_low))
    )
    if not has_remote_signal:
        return {
            "workplace_type": "ONSITE",
            "work_mode": "On-site",
            "is_remote": False,
            "remote_eligibility": "NOT_REMOTE",
            "remote_state_restrictions": None,
            "remote_timezone_constraint": None,
            "work_auth_requirement": auth_str,
        }

    # 3. Sub-classify REMOTE jobs carefully
    states = _extract_restricted_states(loc, desc_head)
    if _REMOTE_GLOBAL_RE.search(f"{tl_low} {desc_low}") and not states:
        wtype = "REMOTE_GLOBAL"
        elig = "USA_ELIGIBLE_GLOBAL" if re.search(r"\b(usa|united states|u\.s\.|north america|worldwide|anywhere)\b", f"{tl_low} {desc_low}") else "GLOBAL"
    elif states:
        wtype = "REMOTE_US_STATE_RESTRICTED"
        elig = f"US_STATES:{','.join(states)}"
    elif tz_str:
        wtype = "REMOTE_US_TIMEZONE_RESTRICTED"
        elig = f"US_TIMEZONE:{tz_str}"
    else:
        wtype = "REMOTE_USA"
        elig = "USA_NATIONWIDE"

    return {
        "workplace_type": wtype,
        "work_mode": "Remote",
        "is_remote": True,
        "remote_eligibility": elig[:120],
        "remote_state_restrictions": ",".join(states)[:200] if states else None,
        "remote_timezone_constraint": tz_str,
        "work_auth_requirement": auth_str,
    }


def is_usa_eligible_remote(workplace_type: str, remote_eligibility: Optional[str] = None) -> bool:
    """Count ONLY USA-eligible remote jobs in USA remote totals (excludes HYBRID/ONSITE)."""
    wt = (workplace_type or "").upper()
    if wt in ("REMOTE_USA", "REMOTE_US_STATE_RESTRICTED", "REMOTE_US_TIMEZONE_RESTRICTED"):
        return True
    if wt == "REMOTE_GLOBAL":
        return (remote_eligibility or "").upper() != "GLOBAL_NON_US"
    return False


# ---------------------------------------------------------------------------
# 5. Requisition ID, Company/Title normalization & Fuzzy matching helpers
# ---------------------------------------------------------------------------
_COMPANY_SUFFIX_RE = re.compile(
    r",?\s*\b(inc|incorporated|llc|l\.l\.c\.|ltd|limited|corp|corporation|co|company|plc|gmbh|ag|sa|nv|group|holdings|technologies|technology|services|solutions)\b\.?$",
    re.IGNORECASE,
)
_TITLE_NOISE_RE = re.compile(
    r"(\s*[-–|]\s*(?:remote|hybrid|on[\s-]?site|usa?|united states|full[\s-]?time|part[\s-]?time).*$"
    r"|\s*\((?:remote|hybrid|on[\s-]?site|usa?|united states|req\.?\s*#?\w+|r?\d{5,})\))",
    re.IGNORECASE,
)
_REQ_ID_URL_RE = re.compile(r"(?:requisitionid|reqid|req_id|jobid|job_id)=([A-Za-z0-9_-]{3,40})", re.IGNORECASE)
_REQ_ID_TEXT_RE = re.compile(r"\b(?:req(?:uisition)?\s*(?:id|#|no\.?|number)?\s*[:#]?\s*)([A-Z]{0,4}-?\d{4,12})\b", re.IGNORECASE)


def normalize_company_name(name: str) -> str:
    clean = re.sub(r"\s+", " ", (name or "").strip().lower())
    for _ in range(2):
        clean = _COMPANY_SUFFIX_RE.sub("", clean).strip(" ,.-")
    return re.sub(r"[^a-z0-9]+", " ", clean).strip()


def normalize_job_title(title: str) -> str:
    clean = re.sub(r"\s+", " ", (title or "").strip())
    clean = _TITLE_NOISE_RE.sub("", clean).strip()
    return re.sub(r"[^a-z0-9]+", " ", clean.lower()).strip()


def extract_external_req_id(item: Dict[str, Any], source_url: str = "") -> Optional[str]:
    """Extract an explicit external requisition ID without guessing."""
    for key in ("external_requisition_id", "requisition_id", "req_id", "ref_number", "refNumber", "position_id"):
        val = str(item.get(key) or "").strip()
        if val and len(val) <= 80:
            return val
    m = _REQ_ID_URL_RE.search(source_url or "")
    if m:
        return m.group(1)
    # Only extract explicit "Req #12345" style tokens from title
    mt = _REQ_ID_TEXT_RE.search(str(item.get("title") or ""))
    if mt:
        return mt.group(1).upper()
    return None


def fuzzy_title_similarity(title_a: str, title_b: str) -> float:
    na = normalize_job_title(title_a)
    nb = normalize_job_title(title_b)
    if not na or not nb:
        return 0.0
    if na == nb:
        return 1.0
    return round(difflib.SequenceMatcher(None, na, nb).ratio(), 4)


# ---------------------------------------------------------------------------
# 6. Industry & Technical / Non-Technical Track Classification
# ---------------------------------------------------------------------------
_INDUSTRY_RULES: List[Tuple[str, re.Pattern[str]]] = [
    ("Healthcare & Nursing", re.compile(r"\b(nurse|rn|lpn|clinical|patient|physician|doctor|medical|pharmacy|pharmacist|dental|therapist|healthcare|hospital|health care|behavioral|autism|veterinary|lab tech|phlebotom|sonograph|radiolog|physical therap)\b", re.I)),
    ("Government", re.compile(r"\b(federal|government|usajobs|gs-\d+|department of|u\.s\. army|navy|air force|veterans affairs|city of new york)\b", re.I)),
    ("Software & IT", re.compile(r"\b(software|developer|backend|frontend|full[- ]?stack|devops|sre|cloud|cybersecurity|security engineer|data engineer|data scientist|machine learning|ml engineer|ai engineer|it specialist|systems administrator|platform engineer|qa engineer|sdet|database|network engineer)\b", re.I)),
    ("Engineering", re.compile(r"\b(mechanical engineer|electrical engineer|civil engineer|structural engineer|industrial engineer|manufacturing engineer|aerospace|chemical engineer|quality engineer|hardware engineer|robotics|controls engineer|field service engineer|project engineer|environmental engineer)\b", re.I)),
    ("Finance & Accounting", re.compile(r"\b(accountant|accounting|finance|financial analyst|audit|auditor|tax|treasury|controller|actuary|underwrit|credit|investment|banker|banking|wealth|payroll|billing|bookkeep)\b", re.I)),
    ("Sales & Marketing", re.compile(r"\b(sales|account executive|business development|bdr|sdr|marketing|brand|seo|content|growth|campaign|advertising|pr manager|communications|partnerships|demand gen|merchandising)\b", re.I)),
    ("Logistics & Supply Chain", re.compile(r"\b(logistics|supply chain|warehouse|fulfillment|freight|shipping|customs|brokerage|procurement|buyer|inventory|distribution|fleet|driver|cdl|transportation|dispatcher|operations coordinator)\b", re.I)),
    ("Legal", re.compile(r"\b(attorney|lawyer|counsel|paralegal|legal|litigation|compliance|regulatory|contract specialist|contracts manager|patent|ip manager)\b", re.I)),
    ("Human Resources", re.compile(r"\b(human resources|hr |hrbp|recruiter|recruiting|talent acquisition|people operations|compensation|benefits|onboarding|training specialist|employee relations)\b", re.I)),
    ("Education", re.compile(r"\b(teacher|professor|instructor|tutor|curriculum|principal|school|education|faculty|admissions|academic|dean|librarian|counselor)\b", re.I)),
    ("Hospitality", re.compile(r"\b(hotel|hospitality|chef|cook|restaurant|bartender|server|housekeeping|front desk|concierge|fitness|personal trainer|pilates|club|guest services|banquet|catering|food service)\b", re.I)),
    ("Retail", re.compile(r"\b(retail|store manager|sales associate|cashier|merchandise|stylist|beauty advisor|key holder|assistant store|shop|boutique|pharmacy technician|automotive technician|showroom)\b", re.I)),
    ("Construction", re.compile(r"\b(construction|superintendent|estimator|foreman|carpenter|electrician|plumber|hvac|welder|excavat|inspector|commissioning|field technician|surveyor|safety manager|site manager)\b", re.I)),
    ("Manufacturing", re.compile(r"\b(manufacturing|production|assembly|machinist|cnc|operator|packaging|plant manager|warehouse associate|maintenance technician|mechanic|quality control|fabrication|tool and die)\b", re.I)),
]
_TECH_RE = re.compile(
    r"\b(software|engineer|developer|devops|sre|cloud|cybersecurity|security|data scientist|data engineer|machine learning|ml\b|ai\b|python|java\b|javascript|typescript|react|backend|frontend|full[- ]?stack|architect|qa\b|sdet|database|dba|it\b|network|sysadmin|firmware|embedded|robotics|hardware)\b",
    re.IGNORECASE,
)


def classify_industry_bucket(title: str, company: str = "", provider: str = "") -> str:
    if (provider or "") == "USAJOBS" or "city of new york" in (company or "").lower():
        return "Government"
    blob = f"{title or ''} {company or ''}"
    for name, rx in _INDUSTRY_RULES:
        if rx.search(blob):
            return name
    return "Other / General Operations"


def is_technical_role(title: str, description: str = "") -> bool:
    if _TECH_RE.search(title or ""):
        return True
    ind = classify_industry_bucket(title, "", "")
    return ind in ("Software & IT", "Engineering")
