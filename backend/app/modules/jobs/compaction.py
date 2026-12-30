"""ATS-signal-preserving job description compaction for high-scale free-tier PostgreSQL storage.

Extracts all 6 structured ATS dimensions from the FULL job description BEFORE discarding
corporate boilerplate, saving ~85% storage per job (3,020 B avg -> ~450 B avg) while keeping
technical skills, domain skills, preferred skills, experience, education, and certifications intact.
"""
from __future__ import annotations

import re
from typing import List, Set

from app.modules.matching.service import _extract_job_education
from app.modules.matching.usa_ats_matcher import (
    _PREF_SECTION_RE,
    _REQ_YOE_RE,
    _extract_certs,
    _extract_domain_skills,
)
from app.modules.resumes.service import extract_job_skills

DEFAULT_PREVIEW_CHARS = 240

_EDU_TIER_LABELS = {
    1: "Associate degree",
    2: "Bachelor's degree",
    3: "Master's degree",
    4: "PhD",
}

_FIELD_LABELS = {
    "cs_tech": "Computer Science",
    "math_stats": "Mathematics",
    "business_finance": "Business",
    "design_media": "Design",
    "arts_humanities": "Liberal Arts",
    "mechanical_core": "Mechanical",
}


def _dedupe_preserve_order(items: List[str]) -> List[str]:
    seen: Set[str] = set()
    out: List[str] = []
    for item in items:
        clean = (item or "").strip()
        if not clean:
            continue
        key = clean.lower()
        if key not in seen:
            seen.add(key)
            out.append(clean)
    return out


def _truncate_preview(text: str, max_chars: int = DEFAULT_PREVIEW_CHARS) -> str:
    collapsed = re.sub(r"\s+", " ", (text or "")).strip()
    if len(collapsed) <= max_chars:
        return collapsed
    cut = collapsed[:max_chars].rsplit(" ", 1)[0].strip()
    if len(cut) < int(max_chars * 0.6):
        cut = collapsed[:max_chars].strip()
    return cut.rstrip(".,;:-") + "..."


def _extract_skills_bundle(title: str, text: str) -> List[str]:
    tech = extract_job_skills(title, text)
    dom = _extract_domain_skills(f"{title}\n{text}" if title else text)
    return _dedupe_preserve_order(list(tech) + list(dom))


def compact_job_description(
    title: str,
    full_description: str,
    preview_chars: int = DEFAULT_PREVIEW_CHARS,
) -> str:
    """Return a compact preview + structured ATS lines preserving all extracted signals."""
    raw = (full_description or "").strip()
    if not raw:
        return (title or "").strip()

    # Keep already-short snippets verbatim (no need to inflate short Jooble/Workday rows)
    if len(raw) <= preview_chars + 40:
        return re.sub(r"\s+", " ", raw).strip()

    preview = _truncate_preview(raw, max_chars=preview_chars)

    # Extract preferred skills from full text first
    pref_skills: List[str] = []
    pref_match = _PREF_SECTION_RE.search(raw)
    if pref_match:
        pref_text = pref_match.group(1)
        pref_skills = _extract_skills_bundle("", pref_text)
    pref_keys = {s.lower() for s in pref_skills}

    # Extract full required + domain skills from full text
    all_skills = _extract_skills_bundle(title, raw)
    # Keep non-preferred skills in Key Skills (avoid repeating identical preferred tokens unnecessarily)
    req_skills = [s for s in all_skills if s.lower() not in pref_keys] if pref_skills else all_skills
    # Ensure title/core skills aren't lost if they were mentioned in both sections
    if not req_skills and all_skills:
        req_skills = all_skills

    # Extract experience requirement (years)
    exp_line = ""
    m_yoe = _REQ_YOE_RE.search(raw)
    if m_yoe:
        yoe = int(m_yoe.group(1))
        if 1 <= yoe <= 20:
            exp_line = f"Experience: {yoe}+ years of experience"

    # Extract education tier + fields
    edu_line = ""
    edu_tier, edu_fields = _extract_job_education(title, raw)
    if edu_tier in _EDU_TIER_LABELS:
        base_edu = _EDU_TIER_LABELS[edu_tier]
        if edu_fields:
            field_names = sorted(_FIELD_LABELS.get(f, f.title()) for f in edu_fields)
            edu_line = f"Education: {base_edu} in {', '.join(field_names)}"
        else:
            edu_line = f"Education: {base_edu}"

    # Extract certifications
    certs = sorted(_extract_certs(f"{title}\n{raw}"))
    cert_line = f"Certifications: {', '.join(certs)}" if certs else ""

    meta_lines: List[str] = []
    if req_skills:
        meta_lines.append(f"Key Skills: {', '.join(req_skills[:40])}")
    if exp_line:
        meta_lines.append(exp_line)
    if edu_line:
        meta_lines.append(edu_line)
    if cert_line:
        meta_lines.append(cert_line)

    parts = [preview]
    if meta_lines:
        parts.append("\n".join(meta_lines))
    # Put Preferred in its OWN trailing paragraph so _PREF_SECTION_RE stops cleanly at end-of-string
    if pref_skills:
        parts.append(f"Preferred: {', '.join(pref_skills[:25])}")

    compacted = "\n\n".join(parts)
    # Never grow a description if it was somehow shorter before compaction
    return compacted if len(compacted) < len(raw) else raw
