"""Idempotent, additive-only SQLite/SQLAlchemy migration for Job360 v4 Quality & Zero-Duplicate schema.

NEVER deletes rows, NEVER resets tables, NEVER fabricates posted_at.
"""
from __future__ import annotations

import sqlite3
from pathlib import Path
from typing import Dict, List

NEW_JOB_COLUMNS: List[tuple[str, str]] = [
    ("first_seen_at", "DATETIME"),
    ("last_seen_at", "DATETIME"),
    ("workplace_type", "VARCHAR(40)"),
    ("remote_eligibility", "VARCHAR(120)"),
    ("remote_state_restrictions", "VARCHAR(200)"),
    ("remote_timezone_constraint", "VARCHAR(120)"),
    ("work_auth_requirement", "VARCHAR(200)"),
    ("canonical_url", "VARCHAR(1000)"),
    ("external_requisition_id", "VARCHAR(120)"),
    ("duplicate_group_id", "VARCHAR(64)"),
    ("duplicate_confidence", "NUMERIC(4, 3)"),
    ("duplicate_match_reason", "VARCHAR(120)"),
    ("recency_bucket", "VARCHAR(20)"),
]

NEW_JOB_INDEXES: List[str] = [
    "CREATE INDEX IF NOT EXISTS ix_jobs_first_seen_at ON jobs (first_seen_at)",
    "CREATE INDEX IF NOT EXISTS ix_jobs_last_seen_at ON jobs (last_seen_at)",
    "CREATE INDEX IF NOT EXISTS ix_jobs_workplace_type ON jobs (workplace_type)",
    "CREATE INDEX IF NOT EXISTS ix_jobs_canonical_url ON jobs (canonical_url)",
    "CREATE INDEX IF NOT EXISTS ix_jobs_external_requisition_id ON jobs (external_requisition_id)",
    "CREATE INDEX IF NOT EXISTS ix_jobs_duplicate_group_id ON jobs (duplicate_group_id)",
    "CREATE INDEX IF NOT EXISTS ix_jobs_recency_bucket ON jobs (recency_bucket)",
]

CREATE_JOB_SOURCE_REFS_SQL = """
CREATE TABLE IF NOT EXISTS job_source_refs (
    ref_id VARCHAR(36) PRIMARY KEY,
    job_id VARCHAR(36) NOT NULL,
    provider_name VARCHAR(60) NOT NULL,
    provider_job_id VARCHAR(180),
    external_requisition_id VARCHAR(120),
    source_url VARCHAR(1000) NOT NULL,
    match_reason VARCHAR(120),
    match_confidence NUMERIC(4, 3),
    first_seen_at DATETIME,
    last_seen_at DATETIME,
    FOREIGN KEY(job_id) REFERENCES jobs(job_id)
)
"""

CREATE_JOB_BOARD_HEALTH_SQL = """
CREATE TABLE IF NOT EXISTS job_board_health (
    board_key VARCHAR(180) PRIMARY KEY,
    ats VARCHAR(40) NOT NULL,
    slug VARCHAR(120) NOT NULL,
    career_url VARCHAR(500),
    api_url VARCHAR(500),
    status VARCHAR(30) DEFAULT 'UNKNOWN',
    last_success_at DATETIME,
    active_jobs INTEGER DEFAULT 0,
    recent_30d_jobs INTEGER DEFAULT 0,
    remote_usa_jobs INTEGER DEFAULT 0,
    rejected_count INTEGER DEFAULT 0,
    consecutive_failures INTEGER DEFAULT 0,
    last_error VARCHAR(500),
    updated_at DATETIME
)
"""


def migrate_sqlite_additive(db_path: Path | str) -> Dict[str, List[str]]:
    """Safely add v4 columns, indexes, and auxiliary tables to an existing SQLite DB without data loss."""
    conn = sqlite3.connect(str(db_path), timeout=60)
    added_cols: List[str] = []
    try:
        existing_cols = {r[1] for r in conn.execute("PRAGMA table_info(jobs)").fetchall()}
        for col_name, col_type in NEW_JOB_COLUMNS:
            if col_name not in existing_cols:
                conn.execute(f"ALTER TABLE jobs ADD COLUMN {col_name} {col_type}")
                added_cols.append(col_name)
        conn.execute(CREATE_JOB_SOURCE_REFS_SQL)
        conn.execute(
            "CREATE INDEX IF NOT EXISTS ix_job_source_refs_job_id ON job_source_refs (job_id)"
        )
        conn.execute(CREATE_JOB_BOARD_HEALTH_SQL)
        for idx_sql in NEW_JOB_INDEXES:
            conn.execute(idx_sql)
        # Backfill first_seen_at ONLY from synced_at (never touches posted_at!)
        conn.execute(
            "UPDATE jobs SET first_seen_at = synced_at WHERE first_seen_at IS NULL AND synced_at IS NOT NULL"
        )
        conn.execute(
            "UPDATE jobs SET last_seen_at = COALESCE(last_checked_at, synced_at) WHERE last_seen_at IS NULL AND COALESCE(last_checked_at, synced_at) IS NOT NULL"
        )
        conn.commit()
    finally:
        conn.close()
    return {"added_columns": added_cols}
