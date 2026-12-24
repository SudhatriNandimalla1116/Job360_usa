"use client";

import React, { useCallback, useEffect, useRef, useState } from "react";
import {
  Briefcase,
  Clock,
  ExternalLink,
  MapPin,
  RefreshCw,
  Search,
  Sparkles,
} from "lucide-react";
import { apiClient } from "@/lib/api-client";
import { safeExternalUrl } from "@/lib/utils";
import { Button } from "@/components/ui/Button";
import { EmptyState, Skeleton } from "@/components/ui/Feedback";
import { Badge } from "@/components/ui/Card";

interface LatestUsaJob {
  job_id: string;
  title: string;
  company_name: string;
  location: string;
  salary_min?: number | null;
  salary_max?: number | null;
  employment_type: string;
  work_mode: string;
  is_remote: boolean;
  source_name: string;
  provider_name: string;
  source_url: string;
  posted_at?: string | null;
  synced_at?: string | null;
  last_checked_at?: string | null;
  last_updated_at?: string | null;
  last_validated_at?: string | null;
  application_deadline?: string | null;
  availability_status: "ACTIVE" | "EXPIRED" | "CLOSED" | "UNKNOWN";
  closure_reason?: string | null;
  freshness_status: "new" | "updated" | "stored";
  is_stale: boolean;
  description_snippet: string;
}

const SOURCE_OPTIONS = [
  { value: "", label: "All USA Portals" },
  { value: "usajobs", label: "USAJOBS" },
  { value: "smartrecruiters", label: "SmartRecruiters" },
  { value: "sulekha", label: "Sulekha Jobs" },
  { value: "jsearch", label: "JSearch" },
  { value: "adzuna usa", label: "Adzuna USA" },
  { value: "jooble usa", label: "Jooble USA" },
  { value: "greenhouse", label: "Greenhouse" },
  { value: "ashby", label: "Ashby" },
  { value: "lever", label: "Lever" },
  { value: "workday", label: "Workday" },
];

const POLL_INTERVAL_MS = 60_000;

function formatSalary(min?: number | null, max?: number | null): string | null {
  const fmt = (v: number) => (v >= 1000 ? `$${Math.round(v / 1000)}K` : `$${Math.round(v)}`);
  if (min && max && max > min) return `${fmt(min)} - ${fmt(max)}`;
  if (min) return `${fmt(min)}+`;
  if (max) return `Up to ${fmt(max)}`;
  return null;
}

function formatPostedDate(iso?: string | null): string {
  if (!iso) return "Date unavailable";
  const parsed = new Date(iso.endsWith("Z") || iso.includes("+") ? iso : `${iso}Z`);
  if (Number.isNaN(parsed.getTime())) return "Date unavailable";
  const diffMin = Math.floor((Date.now() - parsed.getTime()) / 60000);
  if (diffMin >= 0 && diffMin < 60) return `${diffMin}m ago`;
  if (diffMin >= 0 && diffMin < 1440) return `${Math.floor(diffMin / 60)}h ago`;
  if (diffMin >= 0 && diffMin < 10080) return `${Math.floor(diffMin / 1440)}d ago`;
  return parsed.toLocaleDateString("en-US", { month: "short", day: "numeric", year: "numeric" });
}

export default function LatestUsaJobsPage() {
  const [jobs, setJobs] = useState<LatestUsaJob[]>([]);
  const [loading, setLoading] = useState(true);
  const [refreshing, setRefreshing] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [query, setQuery] = useState("");
  const [location, setLocation] = useState("");
  const [source, setSource] = useState("");
  const [workMode, setWorkMode] = useState("all");
  const [freshness, setFreshness] = useState("all");
  const [maxAgeDays, setMaxAgeDays] = useState(45);
  const [page, setPage] = useState(1);
  const [total, setTotal] = useState(0);
  const [totalActiveUsa, setTotalActiveUsa] = useState(0);
  const [newCount, setNewCount] = useState(0);
  const [updatedCount, setUpdatedCount] = useState(0);
  const [totalPages, setTotalPages] = useState(1);
  const [lastRefreshedAt, setLastRefreshedAt] = useState<string | null>(null);
  const [autoRefresh, setAutoRefresh] = useState(true);
  const [activeOnly, setActiveOnly] = useState(true);
  const [newArrivals, setNewArrivals] = useState(0);
  const seenIdsRef = useRef<Set<string>>(new Set());

  const fetchLatest = useCallback(
    async (opts?: { silent?: boolean; targetPage?: number }) => {
      const isSilent = Boolean(opts?.silent);
      const targetPage = opts?.targetPage ?? page;
      if (isSilent) setRefreshing(true);
      else setLoading(true);
      try {
        const params: Record<string, string | number | boolean> = {
          page: targetPage,
          page_size: 24,
          max_age_days: maxAgeDays,
          freshness,
          active_only: activeOnly,
        };
        if (query.trim()) params.query = query.trim();
        if (location.trim()) params.location = location.trim();
        if (source) params.source = source;
        if (workMode !== "all") params.work_mode = workMode;

        const res = await apiClient.get("/jobs/latest-usa", { params });
        const data = res.data?.data || {};
        const list: LatestUsaJob[] = data.jobs || [];

        if (isSilent && seenIdsRef.current.size > 0) {
          const added = list.filter((j) => !seenIdsRef.current.has(j.job_id)).length;
          if (added > 0) setNewArrivals((prev) => prev + added);
        } else {
          setNewArrivals(0);
        }
        list.forEach((j) => seenIdsRef.current.add(j.job_id));

        setJobs(list);
        setTotal(data.total ?? 0);
        setTotalActiveUsa(data.total_active_usa ?? 0);
        setNewCount(data.new_count ?? 0);
        setUpdatedCount(data.updated_count ?? 0);
        setTotalPages(data.total_pages ?? 1);
        setLastRefreshedAt(new Date().toLocaleTimeString());
        setError(null);
      } catch {
        setError("Unable to load Latest USA Jobs. Ensure the FastAPI backend is running on port 8000.");
      } finally {
        setLoading(false);
        setRefreshing(false);
      }
    },
    [activeOnly, freshness, location, maxAgeDays, page, query, source, workMode]
  );

  useEffect(() => {
    void fetchLatest({ targetPage: page });
  }, [fetchLatest, page]);

  useEffect(() => {
    if (!autoRefresh) return;
    const id = window.setInterval(() => {
      if (typeof document !== "undefined" && document.visibilityState === "hidden") return;
      void fetchLatest({ silent: true, targetPage: page });
    }, POLL_INTERVAL_MS);
    return () => window.clearInterval(id);
  }, [autoRefresh, fetchLatest, page]);

  return (
    <div className="space-y-6">
      <div className="flex flex-wrap items-start justify-between gap-4">
        <div>
          <div className="inline-flex items-center gap-2 px-2.5 py-1 rounded-full bg-emerald-50 border border-emerald-200 text-emerald-700 text-[11px] font-bold mb-2">
            <span className={`w-2 h-2 rounded-full ${autoRefresh ? "bg-emerald-500 animate-pulse" : "bg-slate-400"}`} />
            {autoRefresh ? "Live Auto-Refresh (60s)" : "Auto-Refresh Paused"}
          </div>
          <h1 className="text-2xl font-extrabold text-brand-slate tracking-tight">Latest USA Jobs</h1>
          <p className="text-sm text-brand-muted mt-0.5">
            Sorted strictly by publication date across {totalActiveUsa.toLocaleString()} active USA listings.
            {lastRefreshedAt ? ` Last checked ${lastRefreshedAt}.` : ""}
          </p>
        </div>

        <div className="flex items-center gap-2 flex-wrap">
          <label className="inline-flex items-center gap-1.5 text-xs font-semibold text-slate-700 px-2.5 py-1.5 rounded-lg border border-slate-200 bg-white cursor-pointer">
            <input
              type="checkbox"
              checked={activeOnly}
              onChange={(e) => {
                setActiveOnly(e.target.checked);
                setPage(1);
              }}
              className="rounded border-slate-300"
            />
            ACTIVE only
          </label>
          <Button
            variant="outline"
            size="sm"
            onClick={() => setAutoRefresh((v) => !v)}
          >
            {autoRefresh ? "Pause Live" : "Resume Live"}
          </Button>
          <Button
            size="sm"
            onClick={() => void fetchLatest({ silent: true })}
            disabled={refreshing}
          >
            <RefreshCw className={`w-3.5 h-3.5 ${refreshing ? "animate-spin" : ""}`} />
            Refresh
          </Button>
        </div>
      </div>

      {/* Freshness KPI Bar */}
      <div className="grid grid-cols-2 md:grid-cols-4 gap-3">
        <div className="rounded-xl border border-slate-200 bg-white p-3.5">
          <div className="text-[11px] font-semibold text-slate-500 uppercase">Matching Fresh</div>
          <div className="text-2xl font-extrabold text-slate-900 tabular-nums">{total.toLocaleString()}</div>
        </div>
        <div className="rounded-xl border border-emerald-200 bg-emerald-50/50 p-3.5">
          <div className="text-[11px] font-semibold text-emerald-700 uppercase">Newly Discovered (24h)</div>
          <div className="text-2xl font-extrabold text-emerald-800 tabular-nums">{newCount.toLocaleString()}</div>
        </div>
        <div className="rounded-xl border border-indigo-200 bg-indigo-50/50 p-3.5">
          <div className="text-[11px] font-semibold text-brand-indigo uppercase">Recently Updated (48h)</div>
          <div className="text-2xl font-extrabold text-indigo-900 tabular-nums">{updatedCount.toLocaleString()}</div>
        </div>
        <div className="rounded-xl border border-slate-200 bg-white p-3.5">
          <div className="text-[11px] font-semibold text-slate-500 uppercase">Total Active USA</div>
          <div className="text-2xl font-extrabold text-slate-900 tabular-nums">{totalActiveUsa.toLocaleString()}</div>
        </div>
      </div>

      {newArrivals > 0 && (
        <div className="rounded-xl border border-emerald-200 bg-emerald-50 px-4 py-2.5 text-xs font-semibold text-emerald-800 flex items-center gap-2">
          <Sparkles className="w-4 h-4" />
          {newArrivals} newly fetched job{newArrivals === 1 ? "" : "s"} appeared automatically.
        </div>
      )}

      {/* Filter Bar */}
      <div className="rounded-2xl border border-slate-200 bg-white p-4 grid grid-cols-1 md:grid-cols-6 gap-3">
        <div className="md:col-span-2 relative">
          <Search className="w-4 h-4 text-slate-400 absolute left-3 top-1/2 -translate-y-1/2" />
          <input
            value={query}
            onChange={(e) => {
              setQuery(e.target.value);
              setPage(1);
            }}
            placeholder="Title, skill, or company..."
            className="w-full rounded-lg border border-slate-200 pl-9 pr-3 py-2 text-sm focus:outline-none focus:ring-2 focus:ring-brand-indigo/30"
          />
        </div>
        <input
          value={location}
          onChange={(e) => {
            setLocation(e.target.value);
            setPage(1);
          }}
          placeholder="City or state..."
          className="rounded-lg border border-slate-200 px-3 py-2 text-sm focus:outline-none focus:ring-2 focus:ring-brand-indigo/30"
        />
        <select
          value={source}
          onChange={(e) => {
            setSource(e.target.value);
            setPage(1);
          }}
          className="rounded-lg border border-slate-200 px-3 py-2 text-sm bg-white"
        >
          {SOURCE_OPTIONS.map((o) => (
            <option key={o.value || "all"} value={o.value}>
              {o.label}
            </option>
          ))}
        </select>
        <select
          value={workMode}
          onChange={(e) => {
            setWorkMode(e.target.value);
            setPage(1);
          }}
          className="rounded-lg border border-slate-200 px-3 py-2 text-sm bg-white"
        >
          <option value="all">All Work Modes</option>
          <option value="Remote">Remote</option>
          <option value="Hybrid">Hybrid</option>
          <option value="On-site">On-site</option>
        </select>
        <div className="flex gap-2">
          <select
            value={freshness}
            onChange={(e) => {
              setFreshness(e.target.value);
              setPage(1);
            }}
            className="flex-1 rounded-lg border border-slate-200 px-2 py-2 text-sm bg-white"
          >
            <option value="all">All Status</option>
            <option value="new">New (24h)</option>
            <option value="updated">Updated (48h)</option>
            <option value="stored">Stored</option>
          </select>
          <select
            value={maxAgeDays}
            onChange={(e) => {
              setMaxAgeDays(Number(e.target.value));
              setPage(1);
            }}
            className="w-20 rounded-lg border border-slate-200 px-2 py-2 text-sm bg-white"
          >
            <option value={7}>7d</option>
            <option value={14}>14d</option>
            <option value={30}>30d</option>
            <option value={45}>45d</option>
            <option value={90}>90d</option>
          </select>
        </div>
      </div>

      {error && (
        <div className="rounded-xl border border-rose-200 bg-rose-50 px-4 py-3 text-sm text-rose-800">
          {error}
        </div>
      )}

      {loading ? (
        <div className="grid grid-cols-1 md:grid-cols-2 xl:grid-cols-3 gap-4">
          {[1, 2, 3, 4, 5, 6].map((n) => (
            <Skeleton key={n} className="h-52 w-full rounded-2xl" />
          ))}
        </div>
      ) : jobs.length === 0 ? (
        <EmptyState
          icon={<Briefcase className="w-6 h-6" />}
          title="No fresh USA jobs match these filters"
          description="Try widening the freshness window or clearing a filter."
        />
      ) : (
        <div className="grid grid-cols-1 md:grid-cols-2 xl:grid-cols-3 gap-4">
          {jobs.map((job) => {
            const salary = formatSalary(job.salary_min, job.salary_max);
            const applyUrl = safeExternalUrl(job.source_url);
            return (
              <div
                key={job.job_id}
                className="rounded-2xl border border-slate-200 bg-white p-5 flex flex-col justify-between gap-3 hover:border-indigo-300 hover:shadow-lg transition"
              >
                <div className="space-y-2.5">
                  <div className="flex items-center justify-between gap-2 flex-wrap">
                    <div className="flex items-center gap-1.5 flex-wrap">
                      {job.availability_status === "ACTIVE" && <Badge variant="emerald">Active</Badge>}
                      {job.availability_status === "UNKNOWN" && <Badge variant="default">Unknown</Badge>}
                      {job.availability_status === "EXPIRED" && <Badge variant="default">Expired</Badge>}
                      {job.availability_status === "CLOSED" && <Badge variant="default">Closed</Badge>}
                      {job.freshness_status === "new" && <Badge variant="emerald">New</Badge>}
                      {job.freshness_status === "updated" && <Badge variant="indigo">Updated</Badge>}
                      <Badge variant="default">{job.work_mode}</Badge>
                    </div>
                    <span className="inline-flex items-center gap-1 text-[11px] font-medium text-slate-500">
                      <Clock className="w-3 h-3" />
                      {formatPostedDate(job.posted_at)}
                    </span>
                  </div>

                  <div>
                    <h3 className="text-sm font-bold text-slate-900 line-clamp-2">{job.title}</h3>
                    <p className="text-xs font-semibold text-brand-indigo mt-0.5">{job.company_name}</p>
                  </div>

                  <div className="text-xs text-slate-600 flex items-center gap-1.5">
                    <MapPin className="w-3.5 h-3.5 text-slate-400 shrink-0" />
                    <span className="truncate">{job.location}</span>
                  </div>

                  <div className="flex flex-wrap items-center gap-1.5 text-[11px]">
                    <span className="px-2 py-0.5 rounded-full bg-slate-100 text-slate-700 font-medium">
                      {job.employment_type}
                    </span>
                    <span className="px-2 py-0.5 rounded-full bg-indigo-50 text-brand-indigo font-medium truncate max-w-[160px]">
                      {job.source_name}
                    </span>
                    {salary && (
                      <span className="px-2 py-0.5 rounded-full bg-emerald-50 text-emerald-700 font-semibold">
                        {salary}
                      </span>
                    )}
                    {job.application_deadline && (
                      <span className="px-2 py-0.5 rounded-full bg-amber-50 text-amber-800 border border-amber-200 font-medium">
                        Deadline: {formatPostedDate(job.application_deadline)}
                      </span>
                    )}
                  </div>
                </div>

                <div className="pt-2 border-t border-slate-100 flex items-center justify-between gap-2">
                  <span className="text-[11px] text-slate-400 truncate">
                    Via {job.provider_name}
                  </span>
                  {applyUrl && job.availability_status !== "CLOSED" && job.availability_status !== "EXPIRED" ? (
                    <a
                      href={applyUrl}
                      target="_blank"
                      rel="noopener noreferrer"
                      className="inline-flex items-center gap-1 px-3 py-1.5 rounded-full bg-brand-indigo hover:bg-indigo-700 text-white text-xs font-semibold transition"
                    >
                      Apply
                      <ExternalLink className="w-3 h-3" />
                    </a>
                  ) : (
                    <span className="text-[11px] font-semibold text-rose-600">
                      {job.availability_status === "EXPIRED" ? "Deadline passed" : job.availability_status === "CLOSED" ? "Applications closed" : "No link"}
                    </span>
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
            Page {page} of {totalPages}
          </span>
          <Button variant="outline" size="sm" disabled={page >= totalPages} onClick={() => setPage((p) => p + 1)}>
            Next
          </Button>
        </div>
      )}
    </div>
  );
}
