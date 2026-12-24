"use client";

import React, { useCallback, useEffect, useState } from "react";
import Link from "next/link";
import {
  BadgeCheck,
  Briefcase,
  Clock,
  ExternalLink,
  FileUp,
  MapPin,
  Search,
  Sparkles,
  X,
} from "lucide-react";
import { apiClient } from "@/lib/api-client";
import { safeExternalUrl } from "@/lib/utils";
import { Button } from "@/components/ui/Button";
import { Badge } from "@/components/ui/Card";
import { EmptyState, Skeleton } from "@/components/ui/Feedback";

interface RecommendedJob {
  job_id: string;
  title: string;
  company_name: string;
  location: string;
  employment_type: string;
  work_mode: string;
  is_remote: boolean;
  salary_min?: number | null;
  salary_max?: number | null;
  source_name: string;
  provider_name: string;
  is_official_employer: boolean;
  official_career_url: string;
  apply_url: string;
  posted_at?: string | null;
  application_deadline?: string | null;
  availability_status: string;
  ats_compatibility_score: number | null;
  match_group: string | null;
  experience_level: string;
  required_yoe: number;
  matched_skills: string[];
  missing_skills: string[];
  matched_preferred_skills: string[];
  missing_preferred_skills: string[];
  matched_certifications: string[];
  missing_certifications: string[];
  component_scores: Record<string, number>;
  explanation: string[];
  description?: string;
}

const GROUP_TABS = [
  { key: "all", label: "All Matches", full: "" },
  { key: "excellent", label: "Excellent (90–100)", full: "Excellent Match" },
  { key: "strong", label: "Strong (80–89)", full: "Strong Match" },
  { key: "good", label: "Good (70–79)", full: "Good Match" },
  { key: "partial", label: "Partial (50–69)", full: "Partial Match" },
  { key: "low", label: "Low (<50)", full: "Low Match" },
];

const COMPONENT_LABELS: Record<string, string> = {
  skills_required: "Required Skills (30%)",
  skills_preferred: "Preferred Skills (10%)",
  experience: "Work Experience (15%)",
  education: "Education Fit (10%)",
  certifications: "Certifications (7%)",
  projects: "Project Alignment (8%)",
  keyword_coverage: "JD Keyword Coverage (12%)",
  location_arrangement: "Location / Mode (8%)",
};

function formatSalary(min?: number | null, max?: number | null): string | null {
  const fmt = (v: number) => (v >= 1000 ? `$${Math.round(v / 1000)}K` : `$${Math.round(v)}`);
  if (min && max && max > min) return `${fmt(min)} - ${fmt(max)}`;
  if (min) return `${fmt(min)}+`;
  if (max) return `Up to ${fmt(max)}`;
  return null;
}

function scoreColor(score: number | null): string {
  if (score === null) return "bg-slate-100 text-slate-500 border-slate-200";
  if (score >= 90) return "bg-emerald-50 text-emerald-700 border-emerald-200";
  if (score >= 80) return "bg-indigo-50 text-indigo-700 border-indigo-200";
  if (score >= 70) return "bg-sky-50 text-sky-700 border-sky-200";
  if (score >= 50) return "bg-amber-50 text-amber-800 border-amber-200";
  return "bg-rose-50 text-rose-700 border-rose-200";
}

function formatDate(iso?: string | null): string {
  if (!iso) return "N/A";
  const d = new Date(iso.endsWith("Z") || iso.includes("+") ? iso : `${iso}Z`);
  return Number.isNaN(d.getTime()) ? "N/A" : d.toLocaleDateString("en-US", { month: "short", day: "numeric", year: "numeric" });
}

export default function UsaRecommendationsPage() {
  const [jobs, setJobs] = useState<RecommendedJob[]>([]);
  const [loading, setLoading] = useState(true);
  const [hasResume, setHasResume] = useState<boolean>(true);
  const [resumeTitle, setResumeTitle] = useState<string | null>(null);
  const [groupCounts, setGroupCounts] = useState<Record<string, number>>({});
  const [officialCount, setOfficialCount] = useState(0);
  const [total, setTotal] = useState(0);
  const [totalPages, setTotalPages] = useState(1);
  const [page, setPage] = useState(1);
  const [error, setError] = useState<string | null>(null);

  const [query, setQuery] = useState("");
  const [location, setLocation] = useState("");
  const [matchGroup, setMatchGroup] = useState("all");
  const [workMode, setWorkMode] = useState("all");
  const [experienceLevel, setExperienceLevel] = useState("all");
  const [sortBy, setSortBy] = useState("ats_score");
  const [officialOnly, setOfficialOnly] = useState(false);

  const [selected, setSelected] = useState<RecommendedJob | null>(null);
  const [detailLoading, setDetailLoading] = useState(false);

  const fetchRecs = useCallback(async () => {
    setLoading(true);
    try {
      const params: Record<string, string | number | boolean> = {
        sort_by: sortBy,
        match_group: matchGroup,
        work_mode: workMode,
        experience_level: experienceLevel,
        official_only: officialOnly,
        page,
        page_size: 20,
      };
      if (query.trim()) params.query = query.trim();
      if (location.trim()) params.location = location.trim();

      const res = await apiClient.get("/matching/usa-recommendations", { params });
      const data = res.data?.data || {};
      setHasResume(Boolean(data.has_resume));
      setResumeTitle(data.resume_title || null);
      setGroupCounts(data.group_counts || {});
      setOfficialCount(data.official_employer_count ?? 0);
      setJobs(data.jobs || []);
      setTotal(data.total ?? 0);
      setTotalPages(data.total_pages ?? 1);
      setError(null);
    } catch {
      setError("Unable to load USA ATS recommendations. Ensure the FastAPI backend is running on port 8000.");
    } finally {
      setLoading(false);
    }
  }, [experienceLevel, location, matchGroup, officialOnly, page, query, sortBy, workMode]);

  useEffect(() => {
    void fetchRecs();
  }, [fetchRecs]);

  const openDetail = async (job: RecommendedJob) => {
    setSelected(job);
    setDetailLoading(true);
    try {
      const res = await apiClient.get(`/matching/usa-recommendations/${job.job_id}`);
      setSelected(res.data?.data || job);
    } catch {
      // keep card data if detail request fails
    } finally {
      setDetailLoading(false);
    }
  };

  return (
    <div className="space-y-6">
      <div className="flex flex-wrap items-start justify-between gap-4">
        <div>
          <div className="inline-flex items-center gap-1.5 px-2.5 py-1 rounded-full bg-indigo-50 border border-indigo-200 text-brand-indigo text-[11px] font-bold mb-2">
            <Sparkles className="w-3.5 h-3.5" />
            Explainable Resume ATS Matching
          </div>
          <h1 className="text-2xl font-extrabold text-brand-slate tracking-tight">USA Job Recommendations</h1>
          <p className="text-sm text-brand-muted mt-0.5">
            {hasResume
              ? `Ranked against "${resumeTitle || "your primary resume"}" across ${officialCount.toLocaleString()} official employer career-page listings & active USA jobs.`
              : "Upload a resume to unlock personalized 0–100 ATS compatibility scores."}
          </p>
        </div>
        <Link href="/resumes">
          <Button variant="outline" size="sm">
            <FileUp className="w-4 h-4" />
            {hasResume ? "Update Resume" : "Upload Resume"}
          </Button>
        </Link>
      </div>

      {!hasResume && !loading && (
        <div className="rounded-2xl border border-amber-200 bg-amber-50 p-5 flex flex-wrap items-center justify-between gap-4">
          <div>
            <h2 className="text-sm font-bold text-amber-900">Resume Required for Personalized ATS Scores</h2>
            <p className="text-xs text-amber-800 mt-0.5">
              Job360 never shows fabricated scores. Upload your resume to calculate real, explainable skill, experience, education, certification, and keyword compatibility scores.
            </p>
          </div>
          <Link href="/resumes">
            <Button size="sm">Upload Resume Now</Button>
          </Link>
        </div>
      )}

      {/* Match Group Tabs */}
      {hasResume && (
        <div className="flex flex-wrap gap-2">
          {GROUP_TABS.map((t) => {
            const cnt = t.full ? groupCounts[t.full] ?? 0 : Object.values(groupCounts).reduce((a, b) => a + b, 0);
            const active = matchGroup === t.key;
            return (
              <button
                key={t.key}
                type="button"
                onClick={() => {
                  setMatchGroup(t.key);
                  setPage(1);
                }}
                className={`px-3.5 py-2 rounded-xl text-xs font-semibold border transition cursor-pointer ${
                  active
                    ? "bg-brand-indigo text-white border-brand-indigo shadow-sm"
                    : "bg-white text-slate-700 border-slate-200 hover:bg-slate-50"
                }`}
              >
                {t.label} <span className={`ml-1 tabular-nums ${active ? "text-indigo-200" : "text-slate-400"}`}>({cnt.toLocaleString()})</span>
              </button>
            );
          })}
        </div>
      )}

      {/* Filters & Sorting */}
      <div className="rounded-2xl border border-slate-200 bg-white p-4 grid grid-cols-1 md:grid-cols-6 gap-3">
        <div className="md:col-span-2 relative">
          <Search className="w-4 h-4 text-slate-400 absolute left-3 top-1/2 -translate-y-1/2" />
          <input
            value={query}
            onChange={(e) => {
              setQuery(e.target.value);
              setPage(1);
            }}
            placeholder="Role, skill, or employer..."
            className="w-full rounded-lg border border-slate-200 pl-9 pr-3 py-2 text-sm"
          />
        </div>
        <input
          value={location}
          onChange={(e) => {
            setLocation(e.target.value);
            setPage(1);
          }}
          placeholder="City or state..."
          className="rounded-lg border border-slate-200 px-3 py-2 text-sm"
        />
        <select
          value={workMode}
          onChange={(e) => {
            setWorkMode(e.target.value);
            setPage(1);
          }}
          className="rounded-lg border border-slate-200 px-3 py-2 text-sm bg-white"
        >
          <option value="all">All Arrangements</option>
          <option value="Remote">Remote</option>
          <option value="Hybrid">Hybrid</option>
          <option value="On-site">On-site</option>
        </select>
        <select
          value={experienceLevel}
          onChange={(e) => {
            setExperienceLevel(e.target.value);
            setPage(1);
          }}
          className="rounded-lg border border-slate-200 px-3 py-2 text-sm bg-white"
        >
          <option value="all">All Experience</option>
          <option value="Internship">Internship</option>
          <option value="Entry-level">Entry-level</option>
          <option value="Mid-level">Mid-level</option>
          <option value="Senior">Experienced / Senior</option>
        </select>
        <select
          value={sortBy}
          onChange={(e) => {
            setSortBy(e.target.value);
            setPage(1);
          }}
          className="rounded-lg border border-slate-200 px-3 py-2 text-sm bg-white"
        >
          <option value="ats_score">Highest ATS Score</option>
          <option value="newest">Newest Jobs</option>
          <option value="salary">Highest Salary</option>
          <option value="experience">Experience Level</option>
          <option value="location">Location</option>
        </select>
        <label className="md:col-span-6 inline-flex items-center gap-2 text-xs font-semibold text-slate-700 cursor-pointer w-fit">
          <input
            type="checkbox"
            checked={officialOnly}
            onChange={(e) => {
              setOfficialOnly(e.target.checked);
              setPage(1);
            }}
            className="rounded border-slate-300"
          />
          <BadgeCheck className="w-4 h-4 text-emerald-600" />
          Official employer career pages only (Greenhouse, Ashby, Lever, Workday)
        </label>
      </div>

      {error && <div className="rounded-xl border border-rose-200 bg-rose-50 px-4 py-3 text-sm text-rose-800">{error}</div>}

      {loading ? (
        <div className="grid grid-cols-1 md:grid-cols-2 gap-4">
          {[1, 2, 3, 4].map((n) => (
            <Skeleton key={n} className="h-48 w-full rounded-2xl" />
          ))}
        </div>
      ) : jobs.length === 0 ? (
        <EmptyState
          icon={<Briefcase className="w-6 h-6" />}
          title="No matching active USA jobs"
          description="Try widening your match group or clearing a filter."
        />
      ) : (
        <div className="grid grid-cols-1 md:grid-cols-2 gap-4">
          {jobs.map((job) => {
            const salary = formatSalary(job.salary_min, job.salary_max);
            const applyUrl = safeExternalUrl(job.apply_url);
            const initial = (job.company_name || "C").charAt(0).toUpperCase();
            return (
              <div
                key={job.job_id}
                onClick={() => void openDetail(job)}
                className="rounded-2xl border border-slate-200 bg-white p-5 flex flex-col justify-between gap-4 hover:border-indigo-300 hover:shadow-lg transition cursor-pointer"
              >
                <div className="flex items-start justify-between gap-3">
                  <div className="flex items-start gap-3 min-w-0">
                    <div className="w-10 h-10 rounded-xl bg-brand-indigo text-white font-extrabold text-sm flex items-center justify-center shrink-0">
                      {initial}
                    </div>
                    <div className="min-w-0">
                      <h3 className="text-sm font-bold text-slate-900 line-clamp-2">{job.title}</h3>
                      <p className="text-xs font-semibold text-brand-indigo flex items-center gap-1 mt-0.5">
                        {job.company_name}
                        {job.is_official_employer && <BadgeCheck className="w-3.5 h-3.5 text-emerald-600" />}
                      </p>
                    </div>
                  </div>
                  <div className={`px-3 py-1.5 rounded-xl border text-center shrink-0 ${scoreColor(job.ats_compatibility_score)}`}>
                    <div className="text-base font-extrabold tabular-nums leading-none">
                      {job.ats_compatibility_score !== null ? `${Math.round(job.ats_compatibility_score)}%` : "—"}
                    </div>
                    <div className="text-[9px] font-bold uppercase tracking-wide mt-0.5">
                      {job.match_group ? job.match_group.replace(" Match", "") : "No Resume"}
                    </div>
                  </div>
                </div>

                <div className="flex flex-wrap items-center gap-1.5 text-[11px]">
                  <span className="inline-flex items-center gap-1 text-slate-600 mr-1">
                    <MapPin className="w-3.5 h-3.5 text-slate-400" />
                    {job.location}
                  </span>
                  <Badge variant="default">{job.work_mode}</Badge>
                  <Badge variant="default">{job.experience_level}</Badge>
                  {salary && <Badge variant="emerald">{salary}</Badge>}
                  {job.is_official_employer && <Badge variant="indigo">Official ATS</Badge>}
                </div>

                <div className="pt-2 border-t border-slate-100 flex items-center justify-between gap-2 text-[11px]">
                  <span className="text-slate-500 inline-flex items-center gap-1">
                    <Clock className="w-3 h-3" /> {formatDate(job.posted_at)} &bull; {job.source_name}
                  </span>
                  {applyUrl && job.availability_status !== "CLOSED" && job.availability_status !== "EXPIRED" && (
                    <a
                      href={applyUrl}
                      target="_blank"
                      rel="noopener noreferrer"
                      onClick={(e) => e.stopPropagation()}
                      className="inline-flex items-center gap-1 px-3 py-1.5 rounded-full bg-brand-indigo hover:bg-indigo-700 text-white text-xs font-semibold transition"
                    >
                      Apply <ExternalLink className="w-3 h-3" />
                    </a>
                  )}
                </div>
              </div>
            );
          })}
        </div>
      )}

      {totalPages > 1 && (
        <div className="flex items-center justify-between pt-2">
          <Button variant="outline" size="sm" disabled={page <= 1} onClick={() => setPage((p) => p - 1)}>
            Previous
          </Button>
          <span className="text-xs font-semibold text-brand-muted tabular-nums">
            Page {page} of {totalPages} ({total.toLocaleString()} jobs)
          </span>
          <Button variant="outline" size="sm" disabled={page >= totalPages} onClick={() => setPage((p) => p + 1)}>
            Next
          </Button>
        </div>
      )}

      {/* Match Explanation Modal */}
      {selected && (
        <div
          className="fixed inset-0 z-50 bg-slate-950/55 backdrop-blur-xs flex items-center justify-center p-4"
          onClick={() => setSelected(null)}
        >
          <div
            className="bg-white rounded-2xl max-w-2xl w-full max-h-[88vh] overflow-y-auto p-6 space-y-5 shadow-2xl border border-slate-200"
            onClick={(e) => e.stopPropagation()}
          >
            <div className="flex items-start justify-between gap-4 border-b border-slate-100 pb-4">
              <div>
                <div className="flex items-center gap-2 flex-wrap mb-1.5">
                  {selected.is_official_employer && <Badge variant="indigo">Official Employer ATS</Badge>}
                  <Badge variant="emerald">{selected.availability_status}</Badge>
                  {selected.application_deadline && (
                    <Badge variant="default">Deadline: {formatDate(selected.application_deadline)}</Badge>
                  )}
                </div>
                <h2 className="text-xl font-extrabold text-slate-900">{selected.title}</h2>
                <p className="text-sm text-slate-600 mt-0.5">
                  {selected.company_name} &bull; {selected.location} &bull; {selected.work_mode}
                </p>
              </div>
              <button type="button" onClick={() => setSelected(null)} className="p-1.5 rounded-lg hover:bg-slate-100 cursor-pointer">
                <X className="w-5 h-5 text-slate-500" />
              </button>
            </div>

            {selected.ats_compatibility_score !== null && (
              <div className="space-y-3">
                <div className="flex items-center justify-between">
                  <span className="text-sm font-bold text-slate-900">ATS Compatibility Breakdown</span>
                  <span className={`px-3 py-1 rounded-full text-xs font-extrabold border ${scoreColor(selected.ats_compatibility_score)}`}>
                    {selected.ats_compatibility_score}% — {selected.match_group}
                  </span>
                </div>
                <div className="grid grid-cols-1 sm:grid-cols-2 gap-2.5">
                  {Object.entries(selected.component_scores || {}).map(([k, v]) => (
                    <div key={k} className="space-y-1">
                      <div className="flex justify-between text-[11px] font-semibold text-slate-600">
                        <span>{COMPONENT_LABELS[k] || k}</span>
                        <span className="tabular-nums">{v}%</span>
                      </div>
                      <div className="h-1.5 rounded-full bg-slate-100 overflow-hidden">
                        <div className="h-full rounded-full bg-brand-indigo" style={{ width: `${Math.min(100, Math.max(0, v))}%` }} />
                      </div>
                    </div>
                  ))}
                </div>
              </div>
            )}

            {selected.explanation?.length > 0 && (
              <div className="rounded-xl bg-slate-50 border border-slate-200 p-3.5 space-y-1">
                <div className="text-xs font-bold text-slate-800">Why this score</div>
                <ul className="list-disc list-inside text-xs text-slate-600 space-y-0.5">
                  {selected.explanation.map((line, idx) => (
                    <li key={idx}>{line}</li>
                  ))}
                </ul>
              </div>
            )}

            <div className="grid grid-cols-1 sm:grid-cols-2 gap-3 text-xs">
              <div>
                <div className="font-bold text-emerald-700 mb-1.5">Matched Skills ({selected.matched_skills.length})</div>
                <div className="flex flex-wrap gap-1.5">
                  {selected.matched_skills.length ? selected.matched_skills.map((s) => (
                    <span key={s} className="px-2 py-0.5 rounded-full bg-emerald-50 text-emerald-800 border border-emerald-200">{s}</span>
                  )) : <span className="text-slate-400">None detected</span>}
                </div>
              </div>
              <div>
                <div className="font-bold text-rose-700 mb-1.5">Missing Skills ({selected.missing_skills.length})</div>
                <div className="flex flex-wrap gap-1.5">
                  {selected.missing_skills.length ? selected.missing_skills.map((s) => (
                    <span key={s} className="px-2 py-0.5 rounded-full bg-rose-50 text-rose-800 border border-rose-200">{s}</span>
                  )) : <span className="text-slate-400">None</span>}
                </div>
              </div>
            </div>

            {detailLoading && <p className="text-xs text-slate-400">Loading full job description...</p>}
            {selected.description && (
              <div className="text-xs text-slate-700 whitespace-pre-line leading-relaxed max-h-60 overflow-y-auto border-t border-slate-100 pt-3">
                {selected.description}
              </div>
            )}

            <div className="flex flex-wrap items-center justify-between gap-3 pt-3 border-t border-slate-100">
              <div className="text-[11px] text-slate-500">
                Source: <strong>{selected.source_name}</strong> ({selected.provider_name})
              </div>
              <div className="flex items-center gap-2">
                {safeExternalUrl(selected.official_career_url) && (
                  <a
                    href={safeExternalUrl(selected.official_career_url)!}
                    target="_blank"
                    rel="noopener noreferrer"
                    className="px-3 py-1.5 rounded-full border border-slate-200 text-xs font-semibold text-slate-700 hover:bg-slate-50"
                  >
                    Career Site
                  </a>
                )}
                {safeExternalUrl(selected.apply_url) && selected.availability_status !== "CLOSED" && selected.availability_status !== "EXPIRED" && (
                  <a
                    href={safeExternalUrl(selected.apply_url)!}
                    target="_blank"
                    rel="noopener noreferrer"
                    className="inline-flex items-center gap-1 px-4 py-1.5 rounded-full bg-brand-indigo hover:bg-indigo-700 text-white text-xs font-semibold"
                  >
                    Apply Officially <ExternalLink className="w-3.5 h-3.5" />
                  </a>
                )}
              </div>
            </div>
          </div>
        </div>
      )}
    </div>
  );
}
