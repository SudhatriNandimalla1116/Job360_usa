"use client";

import React, { useCallback, useEffect, useState } from "react";
import { RefreshCw, Play, ShieldCheck, AlertTriangle, Clock } from "lucide-react";
import { AdminShell } from "@/components/admin/AdminShell";
import { apiClient } from "@/lib/api-client";

interface ProviderRow {
  provider: string;
  display_name: string;
  enabled: boolean;
  configured: boolean;
  interval_minutes: number;
  status: string;
  last_started_at?: string | null;
  last_success_at?: string | null;
  next_scheduled_at?: string | null;
  cooldown_until?: string | null;
  requests_made: number;
  raw_returned: number;
  valid_usa: number;
  inserted_count: number;
  updated_count: number;
  duplicates_skipped: number;
  closed_count: number;
  api_errors: number;
  rate_limit_errors: number;
  remaining_quota?: string | null;
  last_error?: string | null;
  total_stored_usa: number;
}

interface MonitorData {
  scheduler: {
    enabled: boolean;
    running: boolean;
    started_at?: string | null;
    check_interval_seconds: number;
    freshness_max_age_days: number;
    stale_age_days: number;
  };
  totals: {
    total_active: number;
    total_usa: number;
    total_india: number;
    closed_usa: number;
  };
  providers: ProviderRow[];
}

function fmtTime(iso?: string | null): string {
  if (!iso) return "—";
  const d = new Date(iso.endsWith("Z") || iso.includes("+") ? iso : `${iso}Z`);
  return Number.isNaN(d.getTime()) ? "—" : d.toLocaleString();
}

function statusPillClass(status: string): string {
  switch (status) {
    case "SUCCESS":
      return "bg-emerald-100 text-emerald-800 border-emerald-200";
    case "RUNNING":
      return "bg-blue-100 text-blue-800 border-blue-200";
    case "COOLDOWN":
    case "QUOTA_NEAR_LIMIT":
      return "bg-amber-100 text-amber-800 border-amber-200";
    case "ERROR":
      return "bg-rose-100 text-rose-800 border-rose-200";
    case "DISABLED":
      return "bg-slate-100 text-slate-600 border-slate-200";
    default:
      return "bg-indigo-50 text-indigo-700 border-indigo-200";
  }
}

export default function AdminUsaMonitorPage() {
  const [data, setData] = useState<MonitorData | null>(null);
  const [loading, setLoading] = useState(true);
  const [busyProvider, setBusyProvider] = useState<string | null>(null);
  const [message, setMessage] = useState<string | null>(null);

  const load = useCallback(async () => {
    try {
      const res = await apiClient.get("/admin/usa-monitor");
      setData(res.data?.data || null);
    } catch {
      setMessage("Failed to load USA Job Fetch Monitor telemetry.");
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    void load();
    const id = window.setInterval(() => void load(), 30_000);
    return () => window.clearInterval(id);
  }, [load]);

  const handleSyncOne = async (provider: string) => {
    setBusyProvider(provider);
    setMessage(null);
    try {
      const res = await apiClient.post(`/admin/usa-monitor/sync/${provider}`);
      const r = res.data?.data || {};
      setMessage(
        `${provider}: ${r.status} | inserted=${r.inserted ?? 0}, updated=${r.updated ?? 0}, dups=${r.duplicates_skipped ?? 0}`
      );
      await load();
    } catch {
      setMessage(`Sync trigger failed for ${provider}.`);
    } finally {
      setBusyProvider(null);
    }
  };

  const handleSyncAll = async () => {
    setBusyProvider("all");
    setMessage(null);
    try {
      const res = await apiClient.post("/admin/usa-monitor/sync-all");
      setMessage(`Combined sync: ${res.data?.data?.status || "COMPLETED"}`);
      await load();
    } catch {
      setMessage("Combined USA sync failed.");
    } finally {
      setBusyProvider(null);
    }
  };

  return (
    <AdminShell
      title="USA Job Fetch Monitor"
      subtitle="Live scheduled aggregation health, freshness policy, provider quotas, and manual triggers"
      actions={
        <div className="flex items-center gap-2">
          <button
            type="button"
            onClick={() => void load()}
            className="inline-flex items-center gap-1.5 rounded-lg border border-slate-200 bg-white px-3 py-1.5 text-xs font-semibold text-slate-700 hover:bg-slate-50 cursor-pointer"
          >
            <RefreshCw className="w-3.5 h-3.5" />
            Refresh
          </button>
          <button
            type="button"
            disabled={busyProvider !== null}
            onClick={() => void handleSyncAll()}
            className="inline-flex items-center gap-1.5 rounded-lg bg-blue-600 hover:bg-blue-700 disabled:opacity-60 px-3 py-1.5 text-xs font-semibold text-white cursor-pointer"
          >
            <Play className="w-3.5 h-3.5" />
            {busyProvider === "all" ? "Running..." : "Sync All Eligible"}
          </button>
        </div>
      }
    >
      <div className="space-y-4">
        {message && (
          <div className="rounded-xl border border-blue-200 bg-blue-50 px-4 py-2.5 text-xs font-semibold text-blue-900">
            {message}
          </div>
        )}

        {data && (
          <div className="grid grid-cols-2 lg:grid-cols-4 gap-3">
            <div className="rounded-xl border border-slate-200 bg-white p-4">
              <div className="text-[11px] font-semibold text-slate-500 uppercase flex items-center gap-1">
                <ShieldCheck className="w-3.5 h-3.5 text-emerald-500" /> Scheduler
              </div>
              <div className="text-lg font-extrabold text-slate-900 mt-1">
                {data.scheduler.running ? "Running" : data.scheduler.enabled ? "Idle" : "Disabled"}
              </div>
              <div className="text-[11px] text-slate-500 mt-0.5">
                Fresh {data.scheduler.freshness_max_age_days}d / Stale {data.scheduler.stale_age_days}d
              </div>
            </div>
            <div className="rounded-xl border border-slate-200 bg-white p-4">
              <div className="text-[11px] font-semibold text-slate-500 uppercase">Active USA Jobs</div>
              <div className="text-2xl font-extrabold text-slate-900 mt-1 tabular-nums">
                {data.totals.total_usa.toLocaleString()}
              </div>
            </div>
            <div className="rounded-xl border border-slate-200 bg-white p-4">
              <div className="text-[11px] font-semibold text-slate-500 uppercase">India Preserved</div>
              <div className="text-2xl font-extrabold text-emerald-700 mt-1 tabular-nums">
                {data.totals.total_india.toLocaleString()}
              </div>
            </div>
            <div className="rounded-xl border border-slate-200 bg-white p-4">
              <div className="text-[11px] font-semibold text-slate-500 uppercase">Closed USA Jobs</div>
              <div className="text-2xl font-extrabold text-slate-700 mt-1 tabular-nums">
                {data.totals.closed_usa.toLocaleString()}
              </div>
            </div>
          </div>
        )}

        <div className="rounded-2xl border border-slate-200 bg-white overflow-x-auto">
          <table className="w-full text-xs text-left">
            <thead className="bg-slate-50 border-b border-slate-200 text-slate-600 uppercase text-[10px] tracking-wider">
              <tr>
                <th className="px-4 py-3">Provider</th>
                <th className="px-3 py-3">Status</th>
                <th className="px-3 py-3">Last Success</th>
                <th className="px-3 py-3">Next Scheduled</th>
                <th className="px-3 py-3 text-right">Raw</th>
                <th className="px-3 py-3 text-right">Valid</th>
                <th className="px-3 py-3 text-right">New</th>
                <th className="px-3 py-3 text-right">Updated</th>
                <th className="px-3 py-3 text-right">Dups</th>
                <th className="px-3 py-3 text-right">Closed</th>
                <th className="px-3 py-3 text-right">Errors</th>
                <th className="px-3 py-3">Quota</th>
                <th className="px-3 py-3 text-right">Stored USA</th>
                <th className="px-4 py-3 text-right">Action</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-100">
              {loading ? (
                <tr>
                  <td colSpan={14} className="px-4 py-8 text-center text-slate-500">
                    Loading provider telemetry...
                  </td>
                </tr>
              ) : (
                (data?.providers || []).map((p) => (
                  <tr key={p.provider} className="hover:bg-slate-50/80">
                    <td className="px-4 py-3">
                      <div className="font-bold text-slate-900">{p.display_name}</div>
                      <div className="text-[10px] text-slate-500 flex items-center gap-1">
                        <Clock className="w-3 h-3" /> every {p.interval_minutes}m
                      </div>
                      {p.last_error && (
                        <div className="text-[10px] text-rose-600 flex items-center gap-1 mt-0.5 max-w-[200px] truncate" title={p.last_error}>
                          <AlertTriangle className="w-3 h-3 shrink-0" />
                          {p.last_error}
                        </div>
                      )}
                    </td>
                    <td className="px-3 py-3">
                      <span className={`inline-flex px-2 py-0.5 rounded-full border text-[10px] font-bold ${statusPillClass(p.status)}`}>
                        {p.status}
                      </span>
                    </td>
                    <td className="px-3 py-3 whitespace-nowrap text-slate-600">{fmtTime(p.last_success_at)}</td>
                    <td className="px-3 py-3 whitespace-nowrap text-slate-600">
                      {p.status === "COOLDOWN" && p.cooldown_until ? `CD: ${fmtTime(p.cooldown_until)}` : fmtTime(p.next_scheduled_at)}
                    </td>
                    <td className="px-3 py-3 text-right tabular-nums">{p.raw_returned}</td>
                    <td className="px-3 py-3 text-right tabular-nums">{p.valid_usa}</td>
                    <td className="px-3 py-3 text-right font-bold text-emerald-700 tabular-nums">{p.inserted_count}</td>
                    <td className="px-3 py-3 text-right font-semibold text-indigo-700 tabular-nums">{p.updated_count}</td>
                    <td className="px-3 py-3 text-right tabular-nums">{p.duplicates_skipped}</td>
                    <td className="px-3 py-3 text-right tabular-nums">{p.closed_count}</td>
                    <td className={`px-3 py-3 text-right tabular-nums ${p.api_errors + p.rate_limit_errors > 0 ? "text-rose-600 font-bold" : ""}`}>
                      {p.api_errors}/{p.rate_limit_errors}
                    </td>
                    <td className="px-3 py-3 text-slate-600 whitespace-nowrap">{p.remaining_quota || "—"}</td>
                    <td className="px-3 py-3 text-right font-bold text-slate-900 tabular-nums">{p.total_stored_usa.toLocaleString()}</td>
                    <td className="px-4 py-3 text-right">
                      <button
                        type="button"
                        disabled={busyProvider !== null || !p.configured || p.status === "QUOTA_NEAR_LIMIT"}
                        onClick={() => void handleSyncOne(p.provider)}
                        className="rounded-lg border border-slate-200 bg-white hover:bg-slate-100 disabled:opacity-50 px-2.5 py-1 text-[11px] font-semibold text-slate-700 cursor-pointer"
                      >
                        {busyProvider === p.provider ? "..." : "Sync"}
                      </button>
                    </td>
                  </tr>
                ))
              )}
            </tbody>
          </table>
        </div>
      </div>
    </AdminShell>
  );
}
