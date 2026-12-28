-- ============================================================
-- Drev CI Migration: 010_check_run_deliveries.sql
-- Durable outbox/lease table for asynchronous GitHub Check Run
-- reconciliation across daemon restarts and multiple workers.
-- ============================================================

CREATE TABLE IF NOT EXISTS check_run_deliveries (
    run_id TEXT PRIMARY KEY REFERENCES runs(id) ON DELETE CASCADE,
    desired_status TEXT NOT NULL,
    reported_status TEXT NOT NULL DEFAULT '',
    attempts INTEGER NOT NULL DEFAULT 0,
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    lease_owner TEXT NOT NULL DEFAULT '',
    lease_expires_at TIMESTAMPTZ,
    last_error TEXT NOT NULL DEFAULT '',
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_check_run_deliveries_due
    ON check_run_deliveries (next_attempt_at)
    WHERE reported_status <> desired_status;
