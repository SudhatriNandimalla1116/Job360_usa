"""Explainable, High-Speed Resume-Based USA ATS Job Matching & Recommendation Engine.

Features:
- Reuses existing resume skill extraction, education scoring, and compact digest LRU caching.
- Evaluates 8 weighted dimensions: required skills, preferred skills, experience, education,
  certifications, project experience, keyword coverage, and location/work arrangement.
- Zero fabricated scores: returns has_resume=False (ats_score=None) when no resume is uploaded.
- Caches parsed JD metadata and (resume_version, job_version) scores for 14,000+ job speed.
"""
from __future__ import annotations

import hashlib
import math
import re
from collections import Counter, OrderedDict
from dataclasses import dataclass
from typing import Any, Dict, FrozenSet, List, Optional, Sequence, Set, Tuple
from urllib.parse import urlparse

from app.modules.matching.service import (
    _cached_extract_job_skills,
    _extract_candidate_education,
    _extract_job_education,
    _score_education,
)
from app.modules.profiles.models import Education, Profile
from app.modules.resumes.models import Resume
from app.modules.resumes.service import (
    SKILL_ALIASES,
    extract_experience_from_text,
    extract_skills_from_text,
)

_TOKEN_RE = re.compile(r"[a-z0-9+#]{2,}")
_STOPWORDS = frozenset({
    "the", "and", "for", "with", "that", "this", "from", "are", "you", "will", "your",
    "our", "have", "has", "been", "not", "but", "all", "can", "into", "about", "more",
    "who", "their", "they", "them", "its", "also", "such", "than", "other", "were",
    "which", "when", "what", "where", "how", "any", "each", "per", "role", "job",
    "work", "working", "team", "teams", "experience", "including", "ability", "strong",
    "skills", "required", "preferred", "plus", "years", "year", "degree", "company",
})

_PREF_SECTION_RE = re.compile(
    r"(?:preferred|nice[\s-]*to[\s-]*have|bonus|desired|plus\s+if|good\s+to\s+have|"
    r"additional\s+qualifications|would\s+be\s+a\s+plus)[:\s]*(.+?)(?=\n\n|\Z)",
    re.IGNORECASE | re.DOTALL,
)
_PROJECT_SECTION_RE = re.compile(
    r"(?:projects?|portfolio|selected\s+work|achievements?|key\s+deliverables)[:\s]*(.+?)"
    r"(?=\n(?:education|skills|certifications|references|languages)\b|\Z)",
    re.IGNORECASE | re.DOTALL,
)
_REQ_YOE_RE = re.compile(r"(\d{1,2})\s*\+?\s*(?:to\s*\d{1,2}\s*)?years?\s+(?:of\s+)?(?:experience|exp)\b", re.IGNORECASE)

_CERT_PATTERNS: Tuple[Tuple[str, re.Pattern[str]], ...] = (
    ("AWS Certified", re.compile(r"\baws\s+(?:certified|solutions?\s+architect|developer|devops)\b", re.I)),
    ("Azure Certified", re.compile(r"\b(?:azure\s+certified|az-\d{3})\b", re.I)),
    ("GCP Certified", re.compile(r"\b(?:gcp\s+certified|google\s+cloud\s+certified)\b", re.I)),
    ("CKA/CKAD", re.compile(r"\b(?:cka|ckad|cks|kubernetes\s+certif)\b", re.I)),
    ("CISSP", re.compile(r"\bcissp\b", re.I)),
    ("CompTIA Security+", re.compile(r"\b(?:security\+|comptia\s+sec)\b", re.I)),
    ("PMP", re.compile(r"\bpmp\b", re.I)),
    ("CPA", re.compile(r"\bcpa\b", re.I)),
    ("CFA", re.compile(r"\bcfa\b", re.I)),
    ("RN License", re.compile(r"\b(?:registered\s+nurse|\brn\b\s+license|bsn\s*/\s*rn|active\s+rn)\b", re.I)),
    ("Six Sigma", re.compile(r"\bsix\s+sigma\b", re.I)),
    ("Scrum/CSM", re.compile(r"\b(?:csm|certified\s+scrum|psm)\b", re.I)),
    ("SHRM/PHR", re.compile(r"\b(?:shrm-?cp|shrm-?scp|\bphr\b|\bsphr\b)\b", re.I)),
    ("Bar License", re.compile(r"\b(?:bar\s+admission|licensed\s+attorney|active\s+bar)\b", re.I)),
    ("HIPAA", re.compile(r"\bhipaa\b", re.I)),
    ("Salesforce Certified", re.compile(r"\bsalesforce\s+certified\b", re.I)),
)

_OFFICIAL_ATS_NAMES = frozenset({"greenhouse ats", "lever ats", "ashby ats", "workday ats"})
_OFFICIAL_ATS_HOSTS = ("greenhouse.io", "lever.co", "ashbyhq.com", "myworkdayjobs.com")

# Domain-specific non-technical skills so Healthcare, Legal, Education, Logistics, etc. rank accurately
_DOMAIN_SKILLS: Tuple[Tuple[str, str, re.Pattern[str]], ...] = tuple(
    (needle, label, re.compile(rf"(?<![a-z0-9]){re.escape(needle)}(?![a-z0-9])"))
    for needle, label in (
        # Healthcare & Nursing
        ("registered nurse", "Registered Nurse"),
        ("patient care", "Patient Care"),
        ("clinical triage", "Clinical Triage"),
        ("medication administration", "Medication Administration"),
        ("iv therapy", "IV Therapy"),
        ("ehr", "EHR"),
        ("epic", "Epic"),
        ("hipaa", "HIPAA"),
        ("acls", "ACLS"),
        ("bls", "BLS"),
        ("icu", "ICU"),
        ("bsn", "BSN"),
        ("rn", "RN"),
        ("acute care", "Acute Care"),
        ("infection control", "Infection Control"),
        ("care coordination", "Care Coordination"),
        ("nursing", "Nursing"),
        ("triage", "Triage"),
        ("vital signs", "Vital Signs"),
        ("clinical", "Clinical Care"),
        ("medical assistant", "Medical Assistant"),
        ("phlebotomy", "Phlebotomy"),
        ("pharmacist", "Pharmacy"),
        ("physical therapy", "Physical Therapy"),
        # Education
        ("curriculum", "Curriculum Design"),
        ("lesson planning", "Lesson Planning"),
        ("classroom management", "Classroom Management"),
        ("instructional design", "Instructional Design"),
        # Legal
        ("paralegal", "Paralegal"),
        ("legal research", "Legal Research"),
        ("contract drafting", "Contract Drafting"),
        ("litigation", "Litigation"),
        ("westlaw", "Westlaw"),
        # Finance & Accounting
        ("gaap", "GAAP"),
        ("reconciliation", "Reconciliation"),
        ("financial modeling", "Financial Modeling"),
        ("accounts payable", "Accounts Payable"),
        ("accounts receivable", "Accounts Receivable"),
        ("quickbooks", "QuickBooks"),
        # Hospitality & Logistics
        ("supply chain", "Supply Chain"),
        ("inventory management", "Inventory Management"),
        ("warehouse", "Warehouse Operations"),
        ("freight", "Freight Logistics"),
        ("hospitality", "Hospitality"),
        ("guest relations", "Guest Relations"),
        # Construction / Civil
        ("autocad", "AutoCAD"),
        ("osha", "OSHA"),
        ("revit", "Revit"),
        ("blueprints", "Blueprints"),
    )
)


def _extract_domain_skills(text: str) -> List[str]:
    low = (text or "").lower()
    if not low:
        return []
    return [label for needle, label, pat in _DOMAIN_SKILLS if needle in low and pat.search(low)]


@dataclass(frozen=True)
class UsaAtsWeights:
    skills_required: float = 0.30
    skills_preferred: float = 0.10
    experience: float = 0.15
    education: float = 0.10
    certifications: float = 0.07
    projects: float = 0.08
    keyword_coverage: float = 0.12
    location_arrangement: float = 0.08


DEFAULT_ATS_WEIGHTS = UsaAtsWeights()


@dataclass(frozen=True)
class _ParsedJobSignals:
    required_skills: Tuple[str, ...]
    preferred_skills: Tuple[str, ...]
    required_certs: Tuple[str, ...]
    req_yoe: int
    experience_level: str
    edu_tier: int
    edu_fields: FrozenSet[str]
    tokens: Counter
    token_norm: float
    top_keywords: Tuple[str, ...]


@dataclass(frozen=True)
class UsaResumeProfile:
    has_resume: bool
    version_key: str
    skills: Tuple[str, ...]
    skill_set: FrozenSet[str]
    certs: FrozenSet[str]
    yoe: float
    edu_tier: int
    edu_fields: FrozenSet[str]
    project_tokens: FrozenSet[str]
    tokens: Counter
    token_norm: float
    location_parts: Tuple[str, ...]
    remote_pref: str


_JOB_SIGNAL_CACHE_MAX = 32768
_JOB_SIGNAL_CACHE: "OrderedDict[str, _ParsedJobSignals]" = OrderedDict()

_SCORE_CACHE_MAX = 65536
_SCORE_CACHE: "OrderedDict[Tuple[str, str], Dict[str, Any]]" = OrderedDict()
_SCORE_CACHE_HITS = 0
_SCORE_CACHE_MISSES = 0


def classify_match_group(score: float) -> str:
    if score >= 90.0:
        return "Excellent Match"
    if score >= 80.0:
        return "Strong Match"
    if score >= 70.0:
        return "Good Match"
    if score >= 50.0:
        return "Partial Match"
    return "Low Match"


def classify_experience_level(title: str, req_yoe: int) -> str:
    t = (title or "").lower()
    if any(tok in t for tok in ("intern", "internship", "co-op")):
        return "Internship"
    if any(tok in t for tok in ("entry level", "entry-level", "junior", "new grad", "associate", "graduate")) or (req_yoe <= 1 and "senior" not in t and "staff" not in t and "lead" not in t and "principal" not in t and "manager" not in t):
        return "Entry-level"
    if any(tok in t for tok in ("senior", "staff", "principal", "lead", "director", "vp", "head of", "architect")) or req_yoe >= 5:
        return "Senior"
    return "Mid-level"


def is_official_employer_listing(source_name: str, provider_name: Optional[str], source_url: str) -> bool:
    pn = (provider_name or "").strip().lower()
    sn = (source_name or "").strip().lower()
    if pn in _OFFICIAL_ATS_NAMES or sn in _OFFICIAL_ATS_NAMES:
        return True
    host = urlparse(source_url or "").netloc.lower()
    return any(h in host for h in _OFFICIAL_ATS_HOSTS) and "jooble.org" not in host


def _tokenize(text: str) -> Tuple[Counter, float]:
    toks = [t for t in _TOKEN_RE.findall((text or "").lower()) if t not in _STOPWORDS]
    cnt = Counter(toks)
    norm = math.sqrt(sum(v * v for v in cnt.values())) if cnt else 0.0
    return cnt, norm


def _extract_certs(text: str) -> FrozenSet[str]:
    if not text:
        return frozenset()
    return frozenset(name for name, pat in _CERT_PATTERNS if pat.search(text))


def _fast_cosine(cnt_a: Counter, norm_a: float, cnt_b: Counter, norm_b: float) -> float:
    if not norm_a or not norm_b:
        return 0.0
    small, large = (cnt_a, cnt_b) if len(cnt_a) <= len(cnt_b) else (cnt_b, cnt_a)
    dot = sum(val * large[tok] for tok, val in small.items() if tok in large)
    return max(0.0, min(1.0, dot / (norm_a * norm_b)))


def _parse_job_signals(job_id: str, job_version: str, title: str, description: str, min_yoe: int) -> _ParsedJobSignals:
    cache_key = f"{job_id}|{job_version}"
    cached = _JOB_SIGNAL_CACHE.get(cache_key)
    if cached is not None:
        _JOB_SIGNAL_CACHE.move_to_end(cache_key)
        return cached

    jd_skills_tup, _ = _cached_extract_job_skills(title, description)
    domain_jd = _extract_domain_skills(f"{title}\n{description}")
    merged_jd: List[str] = list(jd_skills_tup)
    seen_jd = {s.lower() for s in merged_jd}
    for ds in domain_jd:
        if ds.lower() not in seen_jd:
            merged_jd.append(ds)
            seen_jd.add(ds.lower())
    jd_skills_tup = tuple(merged_jd)
    pref_match = _PREF_SECTION_RE.search(description or "")
    pref_skills_set: Set[str] = set()
    if pref_match:
        pref_skills_set = {s.lower() for s in extract_skills_from_text(pref_match.group(1)[:800])}

    req_skills = tuple(s for s in jd_skills_tup if s.lower() not in pref_skills_set)
    pref_skills = tuple(s for s in jd_skills_tup if s.lower() in pref_skills_set)

    # Ensure if everything landed in preferred, keep main list as required
    if not req_skills and pref_skills:
        req_skills, pref_skills = pref_skills, ()

    req_certs = tuple(sorted(_extract_certs(f"{title}\n{description}")))
    m_yoe = _REQ_YOE_RE.search(description or "")
    parsed_yoe = int(m_yoe.group(1)) if m_yoe else 0
    if parsed_yoe > 20:
        parsed_yoe = 0
    req_yoe = max(parsed_yoe, min_yoe or 0)
    exp_level = classify_experience_level(title, req_yoe)
    edu_tier, edu_fields = _extract_job_education(title, description)

    cnt, norm = _tokenize(f"{title}\n{title}\n{description[:2200]}")
    top_kw = tuple(tok for tok, _ in cnt.most_common(12))

    sig = _ParsedJobSignals(
        required_skills=req_skills,
        preferred_skills=pref_skills,
        required_certs=req_certs,
        req_yoe=req_yoe,
        experience_level=exp_level,
        edu_tier=edu_tier,
        edu_fields=edu_fields,
        tokens=cnt,
        token_norm=norm,
        top_keywords=top_kw,
    )
    _JOB_SIGNAL_CACHE[cache_key] = sig
    _JOB_SIGNAL_CACHE.move_to_end(cache_key)
    while len(_JOB_SIGNAL_CACHE) > _JOB_SIGNAL_CACHE_MAX:
        _JOB_SIGNAL_CACHE.popitem(last=False)
    return sig


def build_usa_resume_profile(
    profile: Optional[Profile],
    resume: Optional[Resume],
    educations: Sequence[Education] = (),
) -> UsaResumeProfile:
    """Build reusable, version-hashed resume representation. Never invents data when resume is missing."""
    raw_text = ((resume.raw_text if resume else "") or "").strip()
    parsed = (resume.parsed_json if resume and isinstance(resume.parsed_json, dict) else {}) or {}
    parsed_skills = [str(s).strip() for s in (parsed.get("skills") or []) if str(s).strip()]

    if resume is None or (not raw_text and not parsed_skills):
        return UsaResumeProfile(
            has_resume=False,
            version_key="no_resume",
            skills=(),
            skill_set=frozenset(),
            certs=frozenset(),
            yoe=0.0,
            edu_tier=0,
            edu_fields=frozenset(),
            project_tokens=frozenset(),
            tokens=Counter(),
            token_norm=0.0,
            location_parts=(),
            remote_pref=(profile.remote_pref if profile and profile.remote_pref else "ANY").upper(),
        )

    profile_skills = [str(s).strip() for s in ((profile.skills if profile else None) or []) if str(s).strip()]
    extracted = extract_skills_from_text(raw_text) if raw_text else []
    domain_extracted = _extract_domain_skills(raw_text) if raw_text else []
    merged_skills: List[str] = []
    seen_low: Set[str] = set()
    for s in [*extracted, *domain_extracted, *parsed_skills, *profile_skills]:
        low = s.lower()
        if low and low not in seen_low:
            merged_skills.append(s)
            seen_low.add(low)

    expanded_set: Set[str] = set(seen_low)
    for sk in list(seen_low):
        mapped = SKILL_ALIASES.get(sk)
        if mapped:
            expanded_set.add(mapped.lower())

    certs = _extract_certs(raw_text)
    if raw_text:
        yoe = float(extract_experience_from_text(raw_text)["yoe"])
    elif parsed.get("experience_years") is not None:
        yoe = float(parsed["experience_years"])
    else:
        yoe = float(profile.yoe or 0.0) if profile else 0.0

    edu_tier, edu_fields = _extract_candidate_education(raw_text, educations)

    proj_match = _PROJECT_SECTION_RE.search(raw_text)
    proj_source = proj_match.group(1) if proj_match else raw_text
    proj_toks = frozenset(t for t in _TOKEN_RE.findall(proj_source.lower()) if t not in _STOPWORDS)

    cnt, norm = _tokenize(f"{raw_text}\n{' '.join(merged_skills)}")
    loc_parts = tuple(
        p.strip().lower()
        for p in re.split(r"[,/|]", (profile.location if profile and profile.location else ""))
        if p.strip()
    )
    remote_pref = (profile.remote_pref if profile and profile.remote_pref else "ANY").upper()

    ver_hash = hashlib.blake2b(digest_size=12)
    ver_hash.update(str(resume.resume_id).encode())
    ver_hash.update(str(resume.created_at or "").encode())
    ver_hash.update(raw_text.encode("utf-8", errors="ignore"))
    ver_hash.update(",".join(sorted(expanded_set)).encode("utf-8", errors="ignore"))
    ver_hash.update(f"|{loc_parts}|{remote_pref}|{yoe}|{edu_tier}".encode("utf-8", errors="ignore"))

    return UsaResumeProfile(
        has_resume=True,
        version_key=ver_hash.hexdigest(),
        skills=tuple(merged_skills),
        skill_set=frozenset(expanded_set),
        certs=certs,
        yoe=yoe,
        edu_tier=edu_tier,
        edu_fields=edu_fields,
        project_tokens=proj_toks,
        tokens=cnt,
        token_norm=norm,
        location_parts=loc_parts,
        remote_pref=remote_pref,
    )


def score_usa_job_ats(
    resume_ctx: UsaResumeProfile,
    *,
    job_id: str,
    job_version: str,
    title: str,
    description: str,
    location: str,
    work_mode: str,
    is_remote: bool,
    min_yoe: int,
    weights: UsaAtsWeights = DEFAULT_ATS_WEIGHTS,
) -> Dict[str, Any]:
    """Compute explainable 0–100 USA ATS compatibility score with versioned caching."""
    global _SCORE_CACHE_HITS, _SCORE_CACHE_MISSES
    if not resume_ctx.has_resume:
        return {
            "ats_compatibility_score": None,
            "match_group": None,
            "experience_level": classify_experience_level(title, min_yoe or 0),
            "required_yoe": max(0, min_yoe or 0),
            "matched_skills": [],
            "missing_skills": [],
            "matched_preferred_skills": [],
            "missing_preferred_skills": [],
            "matched_certifications": [],
            "missing_certifications": [],
            "component_scores": {},
            "explanation": ["Upload a resume to calculate personalized ATS compatibility scores."],
        }
    sig = _parse_job_signals(job_id, job_version, title, description, min_yoe)

    if weights == DEFAULT_ATS_WEIGHTS:
        ckey = (resume_ctx.version_key, f"{job_id}|{job_version}")
        cached = _SCORE_CACHE.get(ckey)
        if cached is not None:
            _SCORE_CACHE_HITS += 1
            _SCORE_CACHE.move_to_end(ckey)
            return cached
        _SCORE_CACHE_MISSES += 1

    # 1. Required skills
    req_matched: List[str] = []
    req_missing: List[str] = []
    for sk in sig.required_skills:
        sl = sk.lower()
        sc = SKILL_ALIASES.get(sl, sk).lower()
        if sl in resume_ctx.skill_set or sc in resume_ctx.skill_set:
            req_matched.append(sk)
        else:
            req_missing.append(sk)
    s_req = (len(req_matched) / len(sig.required_skills)) * 100.0 if sig.required_skills else (75.0 if resume_ctx.skills else 50.0)

    # 2. Preferred skills
    pref_matched: List[str] = []
    pref_missing: List[str] = []
    for sk in sig.preferred_skills:
        sl = sk.lower()
        sc = SKILL_ALIASES.get(sl, sk).lower()
        if sl in resume_ctx.skill_set or sc in resume_ctx.skill_set:
            pref_matched.append(sk)
        else:
            pref_missing.append(sk)
    s_pref = (len(pref_matched) / len(sig.preferred_skills)) * 100.0 if sig.preferred_skills else s_req

    # 3. Experience
    if sig.req_yoe == 0 or resume_ctx.yoe >= sig.req_yoe:
        s_exp = 100.0
    else:
        s_exp = max(25.0, (resume_ctx.yoe / sig.req_yoe) * 100.0)

    # 4. Education
    s_edu = _score_education(resume_ctx.edu_tier, resume_ctx.edu_fields, sig.edu_tier, sig.edu_fields)

    # 5. Certifications
    cert_matched = [c for c in sig.required_certs if c in resume_ctx.certs]
    cert_missing = [c for c in sig.required_certs if c not in resume_ctx.certs]
    s_cert = (len(cert_matched) / len(sig.required_certs)) * 100.0 if sig.required_certs else 85.0

    # 6. Project experience / impact keywords
    if sig.top_keywords and resume_ctx.project_tokens:
        hits = sum(1 for kw in sig.top_keywords if kw in resume_ctx.project_tokens)
        s_proj = min(100.0, (hits / len(sig.top_keywords)) * 120.0)
    else:
        s_proj = 50.0

    # 7. Overall JD keyword coverage (fast TF-cosine)
    cos = _fast_cosine(resume_ctx.tokens, resume_ctx.token_norm, sig.tokens, sig.token_norm)
    s_kw = min(100.0, cos * 175.0)  # calibrate typical 0.45–0.55 cosine to ~80–96

    # 8. Location & work arrangement
    wm = (work_mode or "").upper()
    loc_low = (location or "").lower()
    if is_remote or wm == "REMOTE":
        s_loc = 100.0 if resume_ctx.remote_pref in ("REMOTE", "ANY", "HYBRID") else 80.0
    elif resume_ctx.location_parts and any(p in loc_low for p in resume_ctx.location_parts):
        s_loc = 100.0
    elif resume_ctx.location_parts:
        s_loc = 60.0
    else:
        s_loc = 80.0

    final_score = round(
        max(
            0.0,
            min(
                100.0,
                weights.skills_required * s_req
                + weights.skills_preferred * s_pref
                + weights.experience * s_exp
                + weights.education * s_edu
                + weights.certifications * s_cert
                + weights.projects * s_proj
                + weights.keyword_coverage * s_kw
                + weights.location_arrangement * s_loc,
            ),
        ),
        1,
    )
    match_group = classify_match_group(final_score)

    reasons: List[str] = []
    if sig.required_skills:
        reasons.append(
            f"Matched {len(req_matched)}/{len(sig.required_skills)} required skills"
            + (f" ({', '.join(req_matched[:5])})" if req_matched else "")
        )
    if req_missing:
        reasons.append(f"Missing key skills: {', '.join(req_missing[:4])}")
    if sig.req_yoe:
        reasons.append(
            f"Experience: {resume_ctx.yoe:g} yrs vs {sig.req_yoe}+ yrs required"
        )
    if sig.required_certs:
        reasons.append(
            f"Certifications matched: {len(cert_matched)}/{len(sig.required_certs)}"
            + (f" (missing: {', '.join(cert_missing[:3])})" if cert_missing else "")
        )
    if sig.edu_tier >= 1:
        reasons.append(f"Education fit: {round(s_edu)}%")
    reasons.append(f"Work arrangement fit ({work_mode}): {round(s_loc)}%")

    result = {
        "ats_compatibility_score": final_score,
        "match_group": match_group,
        "experience_level": sig.experience_level,
        "required_yoe": sig.req_yoe,
        "matched_skills": req_matched,
        "missing_skills": req_missing,
        "matched_preferred_skills": pref_matched,
        "missing_preferred_skills": pref_missing,
        "matched_certifications": cert_matched,
        "missing_certifications": cert_missing,
        "component_scores": {
            "skills_required": round(s_req, 1),
            "skills_preferred": round(s_pref, 1),
            "experience": round(s_exp, 1),
            "education": round(s_edu, 1),
            "certifications": round(s_cert, 1),
            "projects": round(s_proj, 1),
            "keyword_coverage": round(s_kw, 1),
            "location_arrangement": round(s_loc, 1),
        },
        "explanation": reasons,
    }

    if weights == DEFAULT_ATS_WEIGHTS:
        _SCORE_CACHE[ckey] = result
        _SCORE_CACHE.move_to_end(ckey)
        while len(_SCORE_CACHE) > _SCORE_CACHE_MAX:
            _SCORE_CACHE.popitem(last=False)

    return result


def get_usa_ats_cache_stats() -> Dict[str, int]:
    return {
        "job_signal_cache_size": len(_JOB_SIGNAL_CACHE),
        "score_cache_size": len(_SCORE_CACHE),
        "score_cache_hits": _SCORE_CACHE_HITS,
        "score_cache_misses": _SCORE_CACHE_MISSES,
    }
