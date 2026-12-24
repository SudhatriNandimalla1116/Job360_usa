"""Regression tests for Phase 2 USA production validation fixes."""
from app.modules.jobs.service import _MAX_CANDIDATE_SCAN, matches_source_filter


def test_usa_provider_filters_are_mutually_exclusive():
    samples = [
        ("Greenhouse ATS", "https://boards.greenhouse.io/stripe/jobs/123", "greenhouse"),
        ("Ashby ATS", "https://jobs.ashbyhq.com/openai/abc123", "ashby"),
        ("Lever ATS", "https://jobs.lever.co/zoox/xyz123", "lever"),
        ("Workday ATS", "https://verizon.wd12.myworkdayjobs.com/verizon-careers/job/R1", "workday"),
        ("Adzuna USA", "https://www.adzuna.com/land/ad/55555", "adzuna"),
        ("Jooble USA", "https://jooble.org/jdp/123456789", "jooble"),
        ("USAJOBS", "https://www.usajobs.gov/job/812345600", "usajobs"),
        ("SmartRecruiters", "https://jobs.smartrecruiters.com/BoschGroup/744000168633770", "smartrecruiters"),
        ("Sulekha Jobs", "https://localjobs.sulekha.com/jobs/sk-1001", "sulekha"),
        # JSearch publisher rows whose domain matches an ATS must NOT double-count under direct ATS filters
        ("boards.greenhouse.io", "https://boards.greenhouse.io/foo/jobs/999", "jsearch"),
        ("ashbyhq.com", "https://jobs.ashbyhq.com/bar/999", "jsearch"),
        ("jobs.lever.co", "https://jobs.lever.co/baz/999", "jsearch"),
        ("myworkdayjobs.com", "https://acme.wd5.myworkdayjobs.com/jobs/job/999", "jsearch"),
        ("LinkedIn", "https://www.linkedin.com/jobs/view/999", "jsearch"),
    ]
    all_filters = ("greenhouse", "ashby", "lever", "workday", "adzuna", "jooble", "usajobs", "smartrecruiters", "sulekha", "jsearch")

    for src_name, src_url, expected in samples:
        matched = [f for f in all_filters if matches_source_filter(f, src_name, src_url, "us")]
        assert matched == [expected], f"{src_name} matched {matched}, expected [{expected}]"


def test_india_source_filter_behavior_unchanged():
    assert matches_source_filter("greenhouse", "Greenhouse ATS", "https://boards.greenhouse.io/x/jobs/1", "in") is True
    assert matches_source_filter("naukri", "Naukri", "https://www.naukri.com/job/1", "in") is True
    assert matches_source_filter("linkedin", "Naukri", "https://www.naukri.com/job/1", "in") is False


def test_candidate_scan_limit_has_expansion_headroom():
    assert _MAX_CANDIDATE_SCAN >= 100000
