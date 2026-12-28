-- ============================================================
-- Drev CI Migration: 009_github_check_runs.sql
-- Idempotent schema upgrade for persisting GitHub Check Run IDs
-- on pipeline runs.
-- ============================================================

DO $$
BEGIN
  IF NOT EXISTS (
    SELECT 1 FROM information_schema.columns
    WHERE table_schema = CURRENT_SCHEMA AND table_name = 'runs' AND column_name = 'github_check_run_id'
  ) THEN
    ALTER TABLE runs ADD COLUMN github_check_run_id BIGINT;
  END IF;
END $$;
