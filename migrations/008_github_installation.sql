-- ============================================================
-- Drev CI Migration: 008_github_installation.sql
-- Idempotent schema upgrade for GitHub App installation and
-- repository metadata on pipeline runs.
-- ============================================================

DO $$
BEGIN
  IF NOT EXISTS (
    SELECT 1 FROM information_schema.columns
    WHERE table_schema = CURRENT_SCHEMA AND table_name = 'runs' AND column_name = 'github_installation_id'
  ) THEN
    ALTER TABLE runs ADD COLUMN github_installation_id BIGINT;
  END IF;

  IF NOT EXISTS (
    SELECT 1 FROM information_schema.columns
    WHERE table_schema = CURRENT_SCHEMA AND table_name = 'runs' AND column_name = 'github_repo_id'
  ) THEN
    ALTER TABLE runs ADD COLUMN github_repo_id BIGINT;
  END IF;

  IF NOT EXISTS (
    SELECT 1 FROM information_schema.columns
    WHERE table_schema = CURRENT_SCHEMA AND table_name = 'runs' AND column_name = 'github_repo'
  ) THEN
    ALTER TABLE runs ADD COLUMN github_repo TEXT;
  END IF;
END $$;
