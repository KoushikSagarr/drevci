-- ============================================================
-- Drev CI Migration: 011_secrets.sql
-- Encrypted secrets storage table supporting organization/global
-- and repository-scoped secrets with AES-256-GCM ciphertext.
--
-- Scope representation:
--   org_id = ''   -> single-tenant self-hosted scope
--   org_id = UUID -> multi-tenant organization scope
--   repo   = ''   -> organization/global scope
--   repo   = 'owner/repo' -> repository-specific scope
--
-- Using NOT NULL DEFAULT '' avoids NULL != NULL uniqueness gaps
-- in UNIQUE(org_id, repo, name) across PostgreSQL and SQLite.
-- ============================================================

CREATE TABLE IF NOT EXISTS secrets (
    id TEXT PRIMARY KEY,
    org_id TEXT NOT NULL DEFAULT '',
    repo TEXT NOT NULL DEFAULT '',
    name TEXT NOT NULL,
    ciphertext BYTEA NOT NULL,
    nonce BYTEA NOT NULL,
    key_version INTEGER NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (org_id, repo, name)
);

CREATE INDEX IF NOT EXISTS idx_secrets_scope
    ON secrets (org_id, repo);
