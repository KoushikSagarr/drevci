package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/drevci/drev/pkg/drevtypes"
	"github.com/google/uuid"
	"github.com/lib/pq"
)

// PostgresStore implements Store backed by a PostgreSQL database (Supabase).
type PostgresStore struct {
	db *sql.DB
}

// OpenPostgres connects to a PostgreSQL database, verifies connectivity,
// and returns a PostgresStore ready to use.
func OpenPostgres(connString string) (*PostgresStore, error) {
	db, err := sql.Open("postgres", connString)
	if err != nil {
		return nil, fmt.Errorf("opening postgres: %w", err)
	}

	db.SetMaxOpenConns(25)
	db.SetMaxIdleConns(5)
	db.SetConnMaxLifetime(5 * time.Minute)

	if err := db.Ping(); err != nil {
		db.Close()
		return nil, fmt.Errorf("pinging postgres: %w", err)
	}

	initQueries := []string{
		`CREATE TABLE IF NOT EXISTS webhook_deliveries (
			delivery_id TEXT PRIMARY KEY,
			event_type  TEXT NOT NULL,
			repo        TEXT NOT NULL DEFAULT '',
			pr_number   INTEGER NOT NULL DEFAULT 0,
			run_id      UUID NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
			created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)`,
		`CREATE INDEX IF NOT EXISTS idx_webhook_deliveries_run_id ON webhook_deliveries(run_id)`,
		`CREATE TABLE IF NOT EXISTS pipeline_outbox (
			run_id        UUID PRIMARY KEY REFERENCES runs(id) ON DELETE CASCADE,
			pipeline_spec TEXT NOT NULL,
			created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)`,
		`CREATE INDEX IF NOT EXISTS idx_pipeline_outbox_created_at ON pipeline_outbox(created_at ASC)`,
		`DO $$
		BEGIN
			-- 1. webhook_deliveries
			IF EXISTS (
				SELECT 1 FROM information_schema.tables
				WHERE table_schema = CURRENT_SCHEMA AND table_name = 'webhook_deliveries'
			) THEN
				IF EXISTS (
					SELECT 1 FROM information_schema.columns
					WHERE table_schema = CURRENT_SCHEMA
					  AND table_name = 'webhook_deliveries'
					  AND column_name = 'run_id'
					  AND data_type = 'text'
				) THEN
					ALTER TABLE webhook_deliveries ALTER COLUMN run_id TYPE UUID USING run_id::uuid;
				END IF;

				IF EXISTS (
					SELECT 1 FROM information_schema.tables
					WHERE table_schema = CURRENT_SCHEMA AND table_name = 'runs'
				) AND NOT EXISTS (
					SELECT 1 FROM information_schema.table_constraints
					WHERE table_schema = CURRENT_SCHEMA
					  AND table_name = 'webhook_deliveries'
					  AND constraint_type = 'FOREIGN KEY'
				) THEN
					ALTER TABLE webhook_deliveries ADD CONSTRAINT fk_webhook_deliveries_run_id FOREIGN KEY (run_id) REFERENCES runs(id) ON DELETE CASCADE;
				END IF;
			END IF;

			-- 2. pipeline_outbox
			IF EXISTS (
				SELECT 1 FROM information_schema.tables
				WHERE table_schema = CURRENT_SCHEMA AND table_name = 'pipeline_outbox'
			) THEN
				IF EXISTS (
					SELECT 1 FROM information_schema.columns
					WHERE table_schema = CURRENT_SCHEMA
					  AND table_name = 'pipeline_outbox'
					  AND column_name = 'run_id'
					  AND data_type = 'text'
				) THEN
					ALTER TABLE pipeline_outbox ALTER COLUMN run_id TYPE UUID USING run_id::uuid;
				END IF;

				IF EXISTS (
					SELECT 1 FROM information_schema.tables
					WHERE table_schema = CURRENT_SCHEMA AND table_name = 'runs'
				) AND NOT EXISTS (
					SELECT 1 FROM information_schema.table_constraints
					WHERE table_schema = CURRENT_SCHEMA
					  AND table_name = 'pipeline_outbox'
					  AND constraint_type = 'FOREIGN KEY'
				) THEN
					ALTER TABLE pipeline_outbox ADD CONSTRAINT fk_pipeline_outbox_run_id FOREIGN KEY (run_id) REFERENCES runs(id) ON DELETE CASCADE;
				END IF;
			END IF;
		END $$;`,
		`DO $$
		BEGIN
			-- 3. nullable run org_id
			IF EXISTS (
				SELECT 1 FROM information_schema.columns
				WHERE table_schema = CURRENT_SCHEMA
				  AND table_name = 'runs'
				  AND column_name = 'org_id'
				  AND is_nullable = 'NO'
			) THEN
				ALTER TABLE runs ALTER COLUMN org_id DROP NOT NULL;
			END IF;
		END $$;`,
		`DO $$
		BEGIN
			-- 4. ghost-run diagnostics columns
			IF NOT EXISTS (
				SELECT 1 FROM information_schema.columns
				WHERE table_schema = CURRENT_SCHEMA AND table_name = 'runs' AND column_name = 'failure_reason'
			) THEN
				ALTER TABLE runs ADD COLUMN failure_reason TEXT;
			END IF;

			IF NOT EXISTS (
				SELECT 1 FROM information_schema.columns
				WHERE table_schema = CURRENT_SCHEMA AND table_name = 'runs' AND column_name = 'interrupted_stage'
			) THEN
				ALTER TABLE runs ADD COLUMN interrupted_stage TEXT;
			END IF;

			IF NOT EXISTS (
				SELECT 1 FROM information_schema.columns
				WHERE table_schema = CURRENT_SCHEMA AND table_name = 'run_jobs' AND column_name = 'failure_reason'
			) THEN
				ALTER TABLE run_jobs ADD COLUMN failure_reason TEXT;
			END IF;
		END $$;`,
		`DO $$
		BEGIN
			-- 5. cancellation intent column
			IF NOT EXISTS (
				SELECT 1 FROM information_schema.columns
				WHERE table_schema = CURRENT_SCHEMA AND table_name = 'runs' AND column_name = 'cancellation_requested_at'
			) THEN
				ALTER TABLE runs ADD COLUMN cancellation_requested_at TIMESTAMPTZ;
			END IF;
		END $$;`,
	}
	for _, q := range initQueries {
		if _, err := db.Exec(q); err != nil {
			db.Close()
			return nil, fmt.Errorf("initializing postgres webhook_deliveries: %w", err)
		}
	}

	return &PostgresStore{db: db}, nil
}

// DB returns the underlying *sql.DB connection pool.
func (s *PostgresStore) DB() *sql.DB {
	return s.db
}

// Close closes the underlying database connection pool.
func (s *PostgresStore) Close() error {
	return s.db.Close()
}

// ─── helpers ─────────────────────────────────────────────────────────────────

func pgNullTime(t time.Time) interface{} {
	if t.IsZero() {
		return nil
	}
	return t.UTC()
}

func pgNullTimePtr(t *time.Time) interface{} {
	if t == nil || t.IsZero() {
		return nil
	}
	return t.UTC()
}

func pgNullStr(str string) interface{} {
	if str == "" {
		return nil
	}
	return str
}

func scanNullTime(nt *sql.NullTime) time.Time {
	if !nt.Valid {
		return time.Time{}
	}
	return nt.Time
}

func scanNullTimePtr(nt *sql.NullTime) *time.Time {
	if !nt.Valid {
		return nil
	}
	t := nt.Time.UTC()
	return &t
}

func scanNullString(ns *sql.NullString) string {
	if !ns.Valid {
		return ""
	}
	return ns.String
}

func pgNullInt64Ptr(v *int64) any {
	if v == nil {
		return nil
	}
	return *v
}

func scanPgRun(row interface {
	Scan(...interface{}) error
}) (*drevtypes.Run, error) {
	var r drevtypes.Run
	var status, triggeredBy string
	var commitSHA, commitMsg, branch sql.NullString
	var startedAt, finishedAt sql.NullTime
	var failureReason, interruptedStage sql.NullString
	var cancellationRequestedAt sql.NullTime
	var ghInstallationID, ghRepoID, ghCheckRunID sql.NullInt64
	var ghRepo sql.NullString

	err := row.Scan(
		&r.ID, &r.OrgID, &r.PipelineID, &status,
		&triggeredBy, &commitSHA, &commitMsg, &branch,
		&startedAt, &finishedAt,
		&failureReason, &interruptedStage,
		&cancellationRequestedAt,
		&ghInstallationID, &ghRepoID, &ghRepo, &ghCheckRunID,
	)
	if err != nil {
		return nil, err
	}
	r.Status = drevtypes.RunStatus(status)
	r.TriggeredBy = triggeredBy
	r.CommitSHA = scanNullString(&commitSHA)
	r.CommitMsg = scanNullString(&commitMsg)
	r.Branch = scanNullString(&branch)
	r.StartedAt = scanNullTime(&startedAt)
	r.FinishedAt = scanNullTime(&finishedAt)
	r.FailureReason = scanNullString(&failureReason)
	r.InterruptedStage = scanNullString(&interruptedStage)
	r.CancellationRequestedAt = scanNullTimePtr(&cancellationRequestedAt)
	r.GitHubInstallationID = scanNullInt64Ptr(ghInstallationID)
	r.GitHubRepoID = scanNullInt64Ptr(ghRepoID)
	r.GitHubRepo = scanNullString(&ghRepo)
	r.GitHubCheckRunID = scanNullInt64Ptr(ghCheckRunID)
	return &r, nil
}

// ─── Core pipeline methods ────────────────────────────────────────────────────

func (s *PostgresStore) CreateRun(ctx context.Context, run *drevtypes.Run) error {
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO runs
		  (id, org_id, pipeline_name, status, triggered_by, commit_sha, commit_msg, branch, started_at, finished_at, failure_reason, interrupted_stage, cancellation_requested_at, github_installation_id, github_repo_id, github_repo, github_check_run_id)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17)`,
		run.ID, pgNullStr(run.OrgID), run.PipelineID, string(run.Status),
		run.TriggeredBy, pgNullStr(run.CommitSHA), pgNullStr(run.CommitMsg), pgNullStr(run.Branch),
		pgNullTime(run.StartedAt), pgNullTime(run.FinishedAt),
		pgNullStr(run.FailureReason), pgNullStr(run.InterruptedStage),
		pgNullTimePtr(run.CancellationRequestedAt),
		pgNullInt64Ptr(run.GitHubInstallationID), pgNullInt64Ptr(run.GitHubRepoID), pgNullStr(run.GitHubRepo), pgNullInt64Ptr(run.GitHubCheckRunID),
	)
	return err
}

// CreateRunWithLimit atomically checks organization capacity with row-level locking
// and creates a run with its jobs and outbox record in a single transaction.
func (s *PostgresStore) CreateRunWithLimit(ctx context.Context, run *drevtypes.Run, jobs []*drevtypes.RunJob, workerLimit int, pipelineSpec string) error {
	if run == nil || strings.TrimSpace(run.ID) == "" {
		return errors.New("run or run.ID cannot be empty")
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("beginning postgres transaction: %w", err)
	}
	defer tx.Rollback()

	if workerLimit > 0 {
		if strings.TrimSpace(run.OrgID) == "" {
			return errors.New("cannot enforce worker limit without valid org_id")
		}

		// 1. Lock the organization row for update to serialize concurrent reservations for this tenant.
		// Unrelated organizations are not locked and proceed in parallel.
		var lockedOrgID string
		err := tx.QueryRowContext(ctx, `
			SELECT id FROM organizations WHERE id = $1 FOR UPDATE`, run.OrgID).Scan(&lockedOrgID)
		if err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return ErrOrgNotFound
			}
			return fmt.Errorf("locking organization for capacity check: %w", err)
		}

		// 2. Count active runs (pending or running) for this organization.
		var activeRuns int
		err = tx.QueryRowContext(ctx, `
			SELECT COUNT(*) FROM runs
			WHERE org_id = $1 AND status IN ('running', 'pending')`, run.OrgID).Scan(&activeRuns)
		if err != nil {
			return fmt.Errorf("counting active runs for organization: %w", err)
		}

		// 3. Enforce limit: fail closed if limit reached.
		if activeRuns >= workerLimit {
			return ErrWorkerLimitExceeded
		}
	}

	now := time.Now().UTC()

	// 4. Insert parent run
	_, err = tx.ExecContext(ctx, `
		INSERT INTO runs
		  (id, org_id, pipeline_name, status, triggered_by, commit_sha, commit_msg, branch, started_at, finished_at, failure_reason, interrupted_stage, cancellation_requested_at, github_installation_id, github_repo_id, github_repo)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16)`,
		run.ID, pgNullStr(run.OrgID), run.PipelineID, string(run.Status),
		run.TriggeredBy, pgNullStr(run.CommitSHA), pgNullStr(run.CommitMsg), pgNullStr(run.Branch),
		pgNullTime(run.StartedAt), pgNullTime(run.FinishedAt),
		pgNullStr(run.FailureReason), pgNullStr(run.InterruptedStage),
		pgNullTimePtr(run.CancellationRequestedAt),
		pgNullInt64Ptr(run.GitHubInstallationID), pgNullInt64Ptr(run.GitHubRepoID), pgNullStr(run.GitHubRepo), pgNullInt64Ptr(run.GitHubCheckRunID),
	)
	if err != nil {
		return fmt.Errorf("inserting postgres run: %w", err)
	}

	// 5. Insert run jobs
	for _, job := range jobs {
		if job == nil || strings.TrimSpace(job.ID) == "" {
			return errors.New("job or job.ID cannot be empty")
		}
		status := job.Status
		if status == "" {
			status = drevtypes.StatusPending
		}
		_, err = tx.ExecContext(ctx, `
			INSERT INTO run_jobs (id, run_id, job_name, status, started_at, finished_at, failure_reason)
			VALUES ($1, $2, $3, $4, $5, $6, $7)`,
			job.ID, run.ID, job.JobName, string(status),
			pgNullTime(job.StartedAt), pgNullTime(job.FinishedAt),
			pgNullStr(job.FailureReason),
		)
		if err != nil {
			return fmt.Errorf("inserting postgres run job: %w", err)
		}
	}

	// 6. Insert into pipeline_outbox if pipelineSpec is provided
	if strings.TrimSpace(pipelineSpec) != "" {
		_, err = tx.ExecContext(ctx, `
			INSERT INTO pipeline_outbox (run_id, pipeline_spec, created_at)
			VALUES ($1, $2, $3)`,
			run.ID, pipelineSpec, now,
		)
		if err != nil {
			return fmt.Errorf("inserting postgres pipeline outbox: %w", err)
		}
	}

	return tx.Commit()
}

func (s *PostgresStore) GetRun(ctx context.Context, id string) (*drevtypes.Run, error) {
	row := s.db.QueryRowContext(ctx, `
		SELECT id, COALESCE(org_id,''), pipeline_name, status, triggered_by,
		       commit_sha, commit_msg, branch, started_at, finished_at,
		       failure_reason, interrupted_stage, cancellation_requested_at,
		       github_installation_id, github_repo_id, github_repo, github_check_run_id
		FROM runs WHERE id = $1`, id)

	r, err := scanPgRun(row)
	if err != nil {
		return nil, err
	}

	jobs, err := s.GetRunJobs(ctx, id)
	if err != nil {
		return nil, err
	}
	r.Jobs = make([]drevtypes.RunJob, len(jobs))
	for i, j := range jobs {
		r.Jobs[i] = *j
	}
	return r, nil
}

func (s *PostgresStore) UpdateRunStatus(ctx context.Context, id string, status drevtypes.RunStatus) error {
	return s.UpdateRunStatusWithDiagnostics(ctx, id, status, "", "")
}

func (s *PostgresStore) UpdateRunStatusWithDiagnostics(ctx context.Context, id string, status drevtypes.RunStatus, failureReason string, interruptedStage string) error {
	now := time.Now().UTC()
	res, err := s.db.ExecContext(ctx, `
		UPDATE runs SET
		  status      = $1,
		  started_at  = CASE WHEN $2 = 'running'  AND started_at  IS NULL THEN $3 ELSE started_at  END,
		  finished_at = CASE WHEN finished_at IS NULL AND $4 IN ('success','failed','cancelled') THEN $3 ELSE finished_at END,
		  failure_reason = CASE WHEN $5 != '' THEN $5 ELSE failure_reason END,
		  interrupted_stage = CASE WHEN $6 != '' THEN $6 ELSE interrupted_stage END
		WHERE id = $7
		  AND (
		    ($1 != 'success' AND (status NOT IN ('success', 'failed', 'cancelled') OR status = $8))
		    OR
		    ($1 = 'success' AND (
		      (status = 'running' AND cancellation_requested_at IS NULL)
		      OR status = 'success'
		    ))
		  )`,
		string(status), string(status), now, string(status),
		failureReason, interruptedStage,
		id, string(status),
	)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		var currentStatus string
		var cancelReq sql.NullTime
		err := s.db.QueryRowContext(ctx, `SELECT status, cancellation_requested_at FROM runs WHERE id = $1`, id).Scan(&currentStatus, &cancelReq)
		if errors.Is(err, sql.ErrNoRows) {
			return sql.ErrNoRows
		}
		if err != nil {
			return fmt.Errorf("checking run status for %s: %w", id, err)
		}
		if status == drevtypes.StatusSuccess && currentStatus == string(drevtypes.StatusRunning) && cancelReq.Valid {
			return fmt.Errorf("%w: cannot transition run %s to %s with active cancellation intent", ErrCancellationRequested, id, status)
		}
		return fmt.Errorf("%w: cannot transition run %s from %s to %s", ErrRunAlreadyTerminal, id, currentStatus, status)
	}
	return nil
}

func (s *PostgresStore) ListRuns(ctx context.Context, limit int) ([]*drevtypes.Run, error) {
	return s.listRuns(ctx, "", limit)
}

func (s *PostgresStore) ListRunsByOrg(ctx context.Context, orgID string, limit int) ([]*drevtypes.Run, error) {
	return s.listRuns(ctx, orgID, limit)
}

func (s *PostgresStore) listRuns(ctx context.Context, orgID string, limit int) ([]*drevtypes.Run, error) {
	var (
		rows *sql.Rows
		err  error
	)
	if orgID != "" {
		rows, err = s.db.QueryContext(ctx, `
			SELECT id, COALESCE(org_id,''), pipeline_name, status, triggered_by,
			       commit_sha, commit_msg, branch, started_at, finished_at,
			       failure_reason, interrupted_stage, cancellation_requested_at,
			       github_installation_id, github_repo_id, github_repo, github_check_run_id
			FROM runs WHERE org_id = $1
			ORDER BY created_at DESC LIMIT $2`, orgID, limit)
	} else {
		rows, err = s.db.QueryContext(ctx, `
			SELECT id, COALESCE(org_id,''), pipeline_name, status, triggered_by,
			       commit_sha, commit_msg, branch, started_at, finished_at,
			       failure_reason, interrupted_stage, cancellation_requested_at,
			       github_installation_id, github_repo_id, github_repo, github_check_run_id
			FROM runs ORDER BY created_at DESC LIMIT $1`, limit)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var runs []*drevtypes.Run
	for rows.Next() {
		r, err := scanPgRun(rows)
		if err != nil {
			return nil, err
		}
		jobs, err := s.GetRunJobs(ctx, r.ID)
		if err != nil {
			return nil, err
		}
		r.Jobs = make([]drevtypes.RunJob, len(jobs))
		for i, j := range jobs {
			r.Jobs[i] = *j
		}
		runs = append(runs, r)
	}
	return runs, rows.Err()
}

func (s *PostgresStore) CreateRunJob(ctx context.Context, job *drevtypes.RunJob) error {
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO run_jobs (id, run_id, job_name, status, started_at, finished_at, failure_reason)
		VALUES ($1,$2,$3,$4,$5,$6,$7)`,
		job.ID, job.RunID, job.JobName, string(job.Status),
		pgNullTime(job.StartedAt), pgNullTime(job.FinishedAt),
		pgNullStr(job.FailureReason),
	)
	return err
}

// CreateRunJobs atomically inserts a batch of jobs for a run in a single transaction in PostgreSQL.
// If any job insertion or validation fails, zero newly inserted jobs are committed.
func (s *PostgresStore) CreateRunJobs(ctx context.Context, runID string, jobs []*drevtypes.RunJob) error {
	if err := validateRunJobsBatch(runID, jobs); err != nil {
		return err
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("beginning postgres transaction: %w", err)
	}
	defer tx.Rollback()

	// Verify target run exists
	var exists int
	err = tx.QueryRowContext(ctx, `SELECT 1 FROM runs WHERE id = $1`, runID).Scan(&exists)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("run %s not found: %w", runID, sql.ErrNoRows)
		}
		return fmt.Errorf("verifying postgres run %s: %w", runID, err)
	}

	for _, job := range jobs {
		status := job.Status
		if status == "" {
			status = drevtypes.StatusPending
		}

		_, err = tx.ExecContext(ctx, `
			INSERT INTO run_jobs (id, run_id, job_name, status, started_at, finished_at, failure_reason)
			VALUES ($1, $2, $3, $4, $5, $6, $7)`,
			job.ID, runID, job.JobName, string(status),
			pgNullTime(job.StartedAt), pgNullTime(job.FinishedAt),
			pgNullStr(job.FailureReason),
		)
		if err != nil {
			return fmt.Errorf("inserting postgres run job %s: %w", job.JobName, err)
		}
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("committing postgres transaction: %w", err)
	}
	return nil
}

func (s *PostgresStore) UpdateRunJobStatus(ctx context.Context, id string, status drevtypes.RunStatus) error {
	return s.UpdateRunJobStatusWithDiagnostics(ctx, id, status, "")
}

func (s *PostgresStore) UpdateRunJobStatusWithDiagnostics(ctx context.Context, id string, status drevtypes.RunStatus, failureReason string) error {
	now := time.Now().UTC()
	res, err := s.db.ExecContext(ctx, `
		UPDATE run_jobs SET
		  status      = $1,
		  started_at  = CASE WHEN $2 = 'running'  AND started_at  IS NULL THEN $3 ELSE started_at  END,
		  finished_at = CASE WHEN finished_at IS NULL AND $4 IN ('success','failed','cancelled','skipped') THEN $3 ELSE finished_at END,
		  failure_reason = CASE WHEN $5 != '' THEN $5 ELSE failure_reason END
		WHERE id = $6 AND (status NOT IN ('success', 'failed', 'cancelled', 'skipped') OR status = $7)`,
		string(status), string(status), now, string(status),
		failureReason,
		id, string(status),
	)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		var currentStatus string
		err := s.db.QueryRowContext(ctx, `SELECT status FROM run_jobs WHERE id = $1`, id).Scan(&currentStatus)
		if errors.Is(err, sql.ErrNoRows) {
			return sql.ErrNoRows
		}
		if err != nil {
			return fmt.Errorf("checking run job status for %s: %w", id, err)
		}
		return fmt.Errorf("%w: cannot transition job %s from %s to %s", ErrJobAlreadyTerminal, id, currentStatus, status)
	}
	return nil
}

func (s *PostgresStore) GetRunJobs(ctx context.Context, runID string) ([]*drevtypes.RunJob, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT id, run_id, job_name, status, started_at, finished_at, failure_reason
		FROM run_jobs WHERE run_id = $1`, runID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var jobs []*drevtypes.RunJob
	for rows.Next() {
		var j drevtypes.RunJob
		var status string
		var startedAt, finishedAt sql.NullTime
		var failureReason sql.NullString

		if err := rows.Scan(&j.ID, &j.RunID, &j.JobName, &status, &startedAt, &finishedAt, &failureReason); err != nil {
			return nil, err
		}
		j.Status = drevtypes.RunStatus(status)
		j.StartedAt = scanNullTime(&startedAt)
		j.FinishedAt = scanNullTime(&finishedAt)
		j.FailureReason = scanNullString(&failureReason)
		jobs = append(jobs, &j)
	}
	return jobs, rows.Err()
}

func (s *PostgresStore) ResetGhostRuns(ctx context.Context) ([]string, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("beginning postgres reset ghost runs transaction: %w", err)
	}
	defer tx.Rollback()

	rows, err := tx.QueryContext(ctx, `
		SELECT id, status, started_at, cancellation_requested_at FROM runs
		WHERE status = 'running'
		   OR (status = 'pending' AND id NOT IN (SELECT run_id FROM pipeline_outbox))
		FOR UPDATE SKIP LOCKED`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	type candidate struct {
		id                      string
		status                  string
		startedAt               sql.NullTime
		cancellationRequestedAt sql.NullTime
	}
	var candidates []candidate
	for rows.Next() {
		var c candidate
		if err := rows.Scan(&c.id, &c.status, &c.startedAt, &c.cancellationRequestedAt); err != nil {
			return nil, err
		}
		candidates = append(candidates, c)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}

	if len(candidates) == 0 {
		return nil, nil
	}

	now := time.Now().UTC()
	var ids []string

	for _, c := range candidates {
		// 1. Fetch current jobs for this run within the transaction
		jrows, err := tx.QueryContext(ctx, `
			SELECT id, status FROM run_jobs WHERE run_id = $1`, c.id)
		if err != nil {
			return nil, fmt.Errorf("querying postgres jobs for ghost run %s: %w", c.id, err)
		}
		var jobs []*drevtypes.RunJob
		for jrows.Next() {
			var j drevtypes.RunJob
			var jstatus string
			if err := jrows.Scan(&j.ID, &jstatus); err != nil {
				jrows.Close()
				return nil, fmt.Errorf("scanning postgres job for ghost run %s: %w", c.id, err)
			}
			j.Status = drevtypes.RunStatus(jstatus)
			jobs = append(jobs, &j)
		}
		jrows.Close()
		if err := jrows.Err(); err != nil {
			return nil, fmt.Errorf("reading postgres jobs for ghost run %s: %w", c.id, err)
		}

		cancelReq := scanNullTimePtr(&c.cancellationRequestedAt)

		// 2. Formulate candidate Run for stage deduction
		runObj := &drevtypes.Run{
			ID:                      c.id,
			Status:                  drevtypes.RunStatus(c.status),
			StartedAt:               scanNullTime(&c.startedAt),
			CancellationRequestedAt: cancelReq,
		}
		stage := drevtypes.DeduceInterruptedStage(runObj, jobs)

		if cancelReq != nil {
			// Cancellation-intent recovery path:
			// Run was requested to be cancelled before crash. Recover as cancelled.
			res, err := tx.ExecContext(ctx, `
				UPDATE runs
				SET status = 'cancelled',
				    failure_reason = 'cancelled',
				    interrupted_stage = $1,
				    finished_at = CASE WHEN finished_at IS NULL THEN $2 ELSE finished_at END
				WHERE id = $3 AND (status = 'running' OR status = 'pending')`, stage, now, c.id)
			if err != nil {
				return nil, fmt.Errorf("updating postgres cancelled ghost run %s: %w", c.id, err)
			}
			n, err := res.RowsAffected()
			if err != nil {
				return nil, err
			}
			if n == 0 {
				continue
			}

			// Mark active running jobs as cancelled
			if _, err := tx.ExecContext(ctx, `
				UPDATE run_jobs
				SET status = 'cancelled',
				    failure_reason = 'cancelled',
				    finished_at = CASE WHEN finished_at IS NULL THEN $1 ELSE finished_at END
				WHERE run_id = $2 AND status = 'running'`, now, c.id); err != nil {
				return nil, fmt.Errorf("updating postgres running jobs to cancelled for ghost run %s: %w", c.id, err)
			}

			// Mark unstarted pending jobs as cancelled
			if _, err := tx.ExecContext(ctx, `
				UPDATE run_jobs
				SET status = 'cancelled',
				    failure_reason = 'cancelled',
				    finished_at = CASE WHEN finished_at IS NULL THEN $1 ELSE finished_at END
				WHERE run_id = $2 AND status = 'pending'`, now, c.id); err != nil {
				return nil, fmt.Errorf("updating postgres pending jobs to cancelled for ghost run %s: %w", c.id, err)
			}

			// Note: webhook_deliveries is strictly preserved for idempotency when cancelled.
		} else {
			// Ordinary daemon-restart recovery path:
			// Run crashed unexpectedly without cancellation intent. Recover as failed.
			res, err := tx.ExecContext(ctx, `
				UPDATE runs
				SET status = 'failed',
				    failure_reason = 'interrupted_by_daemon_restart',
				    interrupted_stage = $1,
				    finished_at = CASE WHEN finished_at IS NULL THEN $2 ELSE finished_at END
				WHERE id = $3 AND (status = 'running' OR status = 'pending')`, stage, now, c.id)
			if err != nil {
				return nil, fmt.Errorf("updating postgres ghost run %s: %w", c.id, err)
			}
			n, err := res.RowsAffected()
			if err != nil {
				return nil, err
			}
			if n == 0 {
				continue
			}

			// Mark active running jobs as failed
			if _, err := tx.ExecContext(ctx, `
				UPDATE run_jobs
				SET status = 'failed',
				    failure_reason = 'interrupted_by_daemon_restart',
				    finished_at = CASE WHEN finished_at IS NULL THEN $1 ELSE finished_at END
				WHERE run_id = $2 AND status = 'running'`, now, c.id); err != nil {
				return nil, fmt.Errorf("updating postgres running ghost jobs for %s: %w", c.id, err)
			}

			// Mark unstarted pending jobs as cancelled
			if _, err := tx.ExecContext(ctx, `
				UPDATE run_jobs
				SET status = 'cancelled',
				    failure_reason = 'cancelled_by_daemon_restart',
				    finished_at = CASE WHEN finished_at IS NULL THEN $1 ELSE finished_at END
				WHERE run_id = $2 AND status = 'pending'`, now, c.id); err != nil {
				return nil, fmt.Errorf("updating postgres pending ghost jobs for %s: %w", c.id, err)
			}

			// Release webhook delivery claim
			if _, err := tx.ExecContext(ctx, `DELETE FROM webhook_deliveries WHERE run_id = $1`, c.id); err != nil {
				return nil, fmt.Errorf("releasing postgres webhook delivery for ghost run %s: %w", c.id, err)
			}
		}

		ids = append(ids, c.id)
	}

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("committing postgres reset ghost runs: %w", err)
	}

	return ids, nil
}

// ─── Org management ───────────────────────────────────────────────────────────

func (s *PostgresStore) CreateOrg(ctx context.Context, org *drevtypes.Org) error {
	return s.db.QueryRowContext(ctx, `
		INSERT INTO organizations (name, slug, plan, worker_limit, queue_limit, log_retention_days)
		VALUES ($1,$2,$3,$4,$5,$6) RETURNING id, created_at`,
		org.Name, org.Slug, org.Plan, org.WorkerLimit, org.QueueLimit, org.LogRetentionDays,
	).Scan(&org.ID, &org.CreatedAt)
}

func (s *PostgresStore) GetOrgBySlug(ctx context.Context, slug string) (*drevtypes.Org, error) {
	return s.scanOrg(s.db.QueryRowContext(ctx, `
		SELECT id, name, slug, plan, worker_limit, queue_limit, log_retention_days, created_at
		FROM organizations WHERE slug = $1`, slug))
}

func (s *PostgresStore) GetOrgByID(ctx context.Context, id string) (*drevtypes.Org, error) {
	return s.scanOrg(s.db.QueryRowContext(ctx, `
		SELECT id, name, slug, plan, worker_limit, queue_limit, log_retention_days, created_at
		FROM organizations WHERE id = $1`, id))
}

func (s *PostgresStore) scanOrg(row *sql.Row) (*drevtypes.Org, error) {
	var org drevtypes.Org
	err := row.Scan(
		&org.ID, &org.Name, &org.Slug, &org.Plan,
		&org.WorkerLimit, &org.QueueLimit, &org.LogRetentionDays, &org.CreatedAt,
	)
	if err != nil {
		return nil, err
	}
	return &org, nil
}

// ─── Token management ─────────────────────────────────────────────────────────

func (s *PostgresStore) CreateToken(ctx context.Context, token *drevtypes.APIToken) error {
	return s.db.QueryRowContext(ctx, `
		INSERT INTO api_tokens (org_id, name, token_hash, created_by, expires_at)
		VALUES ($1,$2,$3,$4,$5) RETURNING id, created_at`,
		token.OrgID, token.Name, token.TokenHash, token.CreatedBy, token.ExpiresAt,
	).Scan(&token.ID, &token.CreatedAt)
}

func (s *PostgresStore) ValidateToken(ctx context.Context, tokenHash string) (*drevtypes.APIToken, error) {
	var t drevtypes.APIToken
	var lastUsed sql.NullTime
	var expiresAt sql.NullTime

	err := s.db.QueryRowContext(ctx, `
		SELECT id, org_id, name, token_hash, last_used_at, created_by, created_at, expires_at
		FROM api_tokens WHERE token_hash = $1`, tokenHash,
	).Scan(&t.ID, &t.OrgID, &t.Name, &t.TokenHash, &lastUsed, &t.CreatedBy, &t.CreatedAt, &expiresAt)
	if err != nil {
		return nil, err
	}

	if lastUsed.Valid {
		t.LastUsedAt = &lastUsed.Time
	}
	if expiresAt.Valid {
		t.ExpiresAt = &expiresAt.Time
		if time.Now().After(*t.ExpiresAt) {
			return nil, fmt.Errorf("token expired")
		}
	}

	// Update last_used_at asynchronously — don't block the request
	go func() {
		s.db.Exec(`UPDATE api_tokens SET last_used_at = NOW() WHERE id = $1`, t.ID) //nolint:errcheck
	}()

	return &t, nil
}

func (s *PostgresStore) GetOrgFromToken(ctx context.Context, tokenHash string) (*drevtypes.Org, error) {
	token, err := s.ValidateToken(ctx, tokenHash)
	if err != nil {
		return nil, err
	}
	return s.GetOrgByID(ctx, token.OrgID)
}

// ─── Usage tracking ───────────────────────────────────────────────────────────

func (s *PostgresStore) RecordUsage(ctx context.Context, orgID, eventType, runID string) error {
	var runIDParam interface{}
	if runID != "" {
		runIDParam = runID
	}
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO usage_events (org_id, event_type, run_id, quantity)
		VALUES ($1, $2, $3, 1)`,
		orgID, eventType, runIDParam,
	)
	return err
}

func (s *PostgresStore) GetMonthlyUsage(ctx context.Context, orgID string) (int, error) {
	var count int
	err := s.db.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM usage_events
		WHERE org_id = $1
		  AND event_type = 'pipeline_run'
		  AND recorded_at >= date_trunc('month', NOW())`,
		orgID,
	).Scan(&count)
	return count, err
}

func (s *PostgresStore) GetRunStats(ctx context.Context, orgID string, sampleLimit int) (*drevtypes.RunStats, error) {
	if sampleLimit <= 0 {
		sampleLimit = 25
	}
	if sampleLimit > 100 {
		sampleLimit = 100
	}

	var (
		termRows *sql.Rows
		err      error
	)
	if orgID != "" {
		termRows, err = s.db.QueryContext(ctx, `
			SELECT id, COALESCE(org_id,''), pipeline_name, status, triggered_by,
			       commit_sha, commit_msg, branch, started_at, finished_at,
			       failure_reason, interrupted_stage, cancellation_requested_at,
			       github_installation_id, github_repo_id, github_repo, github_check_run_id
			FROM runs
			WHERE org_id = $1 AND status IN ('success', 'failed', 'cancelled')
			ORDER BY created_at DESC
			LIMIT $2`, orgID, sampleLimit)
	} else {
		termRows, err = s.db.QueryContext(ctx, `
			SELECT id, COALESCE(org_id,''), pipeline_name, status, triggered_by,
			       commit_sha, commit_msg, branch, started_at, finished_at,
			       failure_reason, interrupted_stage, cancellation_requested_at,
			       github_installation_id, github_repo_id, github_repo, github_check_run_id
			FROM runs
			WHERE status IN ('success', 'failed', 'cancelled')
			ORDER BY created_at DESC
			LIMIT $1`, sampleLimit)
	}
	if err != nil {
		return nil, fmt.Errorf("querying terminal runs: %w", err)
	}
	defer termRows.Close()

	var (
		succeededCount      int
		failedCount         int
		cancelledCount      int
		durationSampleCount int
		totalDurationSec    float64
	)

	for termRows.Next() {
		r, err := scanPgRun(termRows)
		if err != nil {
			return nil, fmt.Errorf("scanning terminal run: %w", err)
		}
		switch r.Status {
		case drevtypes.StatusSuccess:
			succeededCount++
		case drevtypes.StatusFailed:
			failedCount++
		case drevtypes.StatusCancelled:
			cancelledCount++
		}
		isInterrupted := r.FailureReason == drevtypes.FailureReasonInterruptedByDaemonRestart
		if !isInterrupted && !r.StartedAt.IsZero() && !r.FinishedAt.IsZero() && (r.FinishedAt.Equal(r.StartedAt) || r.FinishedAt.After(r.StartedAt)) {
			durationSampleCount++
			totalDurationSec += r.FinishedAt.Sub(r.StartedAt).Seconds()
		}
	}
	if err := termRows.Err(); err != nil {
		return nil, fmt.Errorf("reading terminal runs: %w", err)
	}

	completedSampleCount := succeededCount + failedCount + cancelledCount

	var passRate *int
	if completedSampleCount > 0 {
		pr := int(math.Round(float64(succeededCount) / float64(completedSampleCount) * 100.0))
		passRate = &pr
	}

	var meanDurationSec *int
	if durationSampleCount > 0 {
		avg := int(math.Round(totalDurationSec / float64(durationSampleCount)))
		meanDurationSec = &avg
	}

	// Recent failures
	var failRows *sql.Rows
	if orgID != "" {
		failRows, err = s.db.QueryContext(ctx, `
			SELECT id, COALESCE(org_id,''), pipeline_name, status, triggered_by,
			       commit_sha, commit_msg, branch, started_at, finished_at,
			       failure_reason, interrupted_stage, cancellation_requested_at,
			       github_installation_id, github_repo_id, github_repo, github_check_run_id
			FROM runs
			WHERE org_id = $1 AND status = 'failed'
			ORDER BY created_at DESC
			LIMIT 5`, orgID)
	} else {
		failRows, err = s.db.QueryContext(ctx, `
			SELECT id, COALESCE(org_id,''), pipeline_name, status, triggered_by,
			       commit_sha, commit_msg, branch, started_at, finished_at,
			       failure_reason, interrupted_stage, cancellation_requested_at,
			       github_installation_id, github_repo_id, github_repo, github_check_run_id
			FROM runs
			WHERE status = 'failed'
			ORDER BY created_at DESC
			LIMIT 5`)
	}
	if err != nil {
		return nil, fmt.Errorf("querying recent failures: %w", err)
	}
	defer failRows.Close()

	recentFailures := make([]*drevtypes.Run, 0)
	for failRows.Next() {
		r, err := scanPgRun(failRows)
		if err != nil {
			return nil, fmt.Errorf("scanning recent failure: %w", err)
		}
		recentFailures = append(recentFailures, r)
	}
	if err := failRows.Err(); err != nil {
		return nil, fmt.Errorf("reading recent failures: %w", err)
	}

	// Active runs
	var activeQuery string
	var activeArgs []interface{}
	if orgID != "" {
		activeQuery = `SELECT COUNT(*) FROM runs WHERE org_id = $1 AND status IN ('running', 'pending')`
		activeArgs = []interface{}{orgID}
	} else {
		activeQuery = `SELECT COUNT(*) FROM runs WHERE status IN ('running', 'pending')`
	}
	var activeRunsCount int
	if err := s.db.QueryRowContext(ctx, activeQuery, activeArgs...).Scan(&activeRunsCount); err != nil {
		return nil, fmt.Errorf("counting active runs: %w", err)
	}

	// Total runs
	var totalQuery string
	var totalArgs []interface{}
	if orgID != "" {
		totalQuery = `SELECT COUNT(*) FROM runs WHERE org_id = $1`
		totalArgs = []interface{}{orgID}
	} else {
		totalQuery = `SELECT COUNT(*) FROM runs`
	}
	var totalRunsCount int
	if err := s.db.QueryRowContext(ctx, totalQuery, totalArgs...).Scan(&totalRunsCount); err != nil {
		return nil, fmt.Errorf("counting total runs: %w", err)
	}

	return &drevtypes.RunStats{
		SampleLimit:          sampleLimit,
		CompletedSampleCount: completedSampleCount,
		DurationSampleCount:  durationSampleCount,
		SucceededCount:       succeededCount,
		FailedCount:          failedCount,
		CancelledCount:       cancelledCount,
		PassRate:             passRate,
		MeanDurationSec:      meanDurationSec,
		RecentFailures:       recentFailures,
		ActiveRunsCount:      activeRunsCount,
		TotalRunsCount:       totalRunsCount,
	}, nil
}

// CreateRunWithDelivery atomically creates a webhook delivery record, a run, all associated run jobs,
// and a pipeline outbox specification record in PostgreSQL.
// Either all records commit or none commit. Returns ErrDuplicateDelivery on duplicate delivery ID.
func (s *PostgresStore) CreateRunWithDelivery(
	ctx context.Context,
	delivery *drevtypes.WebhookDelivery,
	run *drevtypes.Run,
	jobs []*drevtypes.RunJob,
	pipelineSpec string,
) error {
	if delivery == nil || delivery.DeliveryID == "" {
		return errors.New("delivery cannot be nil or empty")
	}
	if run == nil || run.ID == "" {
		return errors.New("run cannot be nil or empty")
	}
	if strings.TrimSpace(pipelineSpec) == "" {
		return errors.New("pipelineSpec cannot be empty")
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("beginning postgres transaction: %w", err)
	}
	defer tx.Rollback()

	// 1. Insert run record first so dependent child foreign keys are satisfied
	_, err = tx.ExecContext(ctx, `
		INSERT INTO runs
		  (id, org_id, pipeline_name, status, triggered_by, commit_sha, commit_msg, branch, started_at, finished_at, failure_reason, interrupted_stage, cancellation_requested_at, github_installation_id, github_repo_id, github_repo)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16)`,
		run.ID, pgNullStr(run.OrgID), run.PipelineID, string(run.Status),
		run.TriggeredBy, pgNullStr(run.CommitSHA), pgNullStr(run.CommitMsg), pgNullStr(run.Branch),
		pgNullTime(run.StartedAt), pgNullTime(run.FinishedAt),
		pgNullStr(run.FailureReason), pgNullStr(run.InterruptedStage),
		pgNullTimePtr(run.CancellationRequestedAt),
		pgNullInt64Ptr(run.GitHubInstallationID), pgNullInt64Ptr(run.GitHubRepoID), pgNullStr(run.GitHubRepo), pgNullInt64Ptr(run.GitHubCheckRunID),
	)
	if err != nil {
		return fmt.Errorf("inserting postgres run: %w", err)
	}

	// 2. Insert webhook delivery record (child referencing runs(id))
	createdAt := time.Now().UTC()
	if !delivery.CreatedAt.IsZero() {
		createdAt = delivery.CreatedAt.UTC()
	}
	_, err = tx.ExecContext(ctx, `
		INSERT INTO webhook_deliveries (delivery_id, event_type, repo, pr_number, run_id, created_at)
		VALUES ($1, $2, $3, $4, $5, $6)`,
		delivery.DeliveryID, delivery.EventType, delivery.Repo, delivery.PRNumber, delivery.RunID, createdAt,
	)
	if err != nil {
		if pqErr, ok := err.(*pq.Error); ok && pqErr.Code == "23505" {
			return ErrDuplicateDelivery
		}
		if strings.Contains(err.Error(), "unique constraint") || strings.Contains(err.Error(), "duplicate key") {
			return ErrDuplicateDelivery
		}
		return fmt.Errorf("inserting postgres webhook delivery: %w", err)
	}

	// 3. Insert run jobs
	for _, job := range jobs {
		_, err = tx.ExecContext(ctx, `
			INSERT INTO run_jobs (id, run_id, job_name, status, started_at, finished_at, failure_reason)
			VALUES ($1, $2, $3, $4, $5, $6, $7)`,
			job.ID, job.RunID, job.JobName, string(job.Status),
			pgNullTime(job.StartedAt), pgNullTime(job.FinishedAt),
			pgNullStr(job.FailureReason),
		)
		if err != nil {
			return fmt.Errorf("inserting postgres run job %s: %w", job.JobName, err)
		}
	}

	// 4. Insert into pipeline_outbox
	_, err = tx.ExecContext(ctx, `
		INSERT INTO pipeline_outbox (run_id, pipeline_spec, created_at)
		VALUES ($1, $2, $3)`,
		run.ID, pipelineSpec, createdAt,
	)
	if err != nil {
		return fmt.Errorf("inserting postgres pipeline outbox: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("committing postgres transaction: %w", err)
	}
	return nil
}

// ClaimRunForExecution atomically claims a pending run for execution in PostgreSQL.
// It verifies the run is currently pending with started_at IS NULL, transitions it to running,
// sets started_at, and deletes the pipeline_outbox entry in a single transaction.
// Returns ErrRunAlreadyClaimed if the run was already claimed, running, or finished.
func (s *PostgresStore) ClaimRunForExecution(ctx context.Context, runID string) error {
	if runID == "" {
		return errors.New("runID cannot be empty")
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("beginning postgres claim transaction: %w", err)
	}
	defer tx.Rollback()

	now := time.Now().UTC()
	res, err := tx.ExecContext(ctx, `
		UPDATE runs
		SET status = 'running', started_at = $1
		WHERE id = $2 AND status = 'pending' AND started_at IS NULL`,
		now, runID,
	)
	if err != nil {
		return fmt.Errorf("updating run for claim: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("checking rows affected on claim: %w", err)
	}
	if n == 0 {
		return ErrRunAlreadyClaimed
	}

	if _, err := tx.ExecContext(ctx, `DELETE FROM pipeline_outbox WHERE run_id = $1`, runID); err != nil {
		return fmt.Errorf("deleting outbox entry for claimed run %s: %w", runID, err)
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("committing claim transaction: %w", err)
	}
	return nil
}

// CancelRun coordinates store-level cancellation of a run across its lifecycle in PostgreSQL.
// If the run is pending, it transitions to cancelled, sets failure_reason to 'cancelled',
// interrupted_stage to 'scheduling', cancels any pending jobs, and purges the outbox entry.
// If the run is running, it records durable cancellation intent (cancellation_requested_at)
// while leaving the run and jobs in running state for scheduler teardown.
// Terminal runs in success or failed state return ErrRunAlreadyTerminal.
// Runs already cancelled return the idempotent CancelResult with AlreadyDone=true.
// Cross-tenant access or non-existent runs return ErrRunNotFound.
func (s *PostgresStore) CancelRun(ctx context.Context, runID string, orgID string) (*CancelResult, error) {
	if runID == "" {
		return nil, fmt.Errorf("%w: runID cannot be empty", ErrRunNotFound)
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("beginning postgres cancel transaction: %w", err)
	}
	defer tx.Rollback()

	// 1. Fetch current run with row-level lock
	row := tx.QueryRowContext(ctx, `
		SELECT id, COALESCE(org_id,''), pipeline_name, status, triggered_by,
		       commit_sha, commit_msg, branch, started_at, finished_at,
		       failure_reason, interrupted_stage, cancellation_requested_at,
		       github_installation_id, github_repo_id, github_repo, github_check_run_id
		FROM runs WHERE id = $1 FOR UPDATE`, runID)
	r, err := scanPgRun(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrRunNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("querying postgres run for cancel: %w", err)
	}

	// 2. Tenant isolation check: if orgID is provided, it must match
	if orgID != "" && r.OrgID != orgID {
		return nil, ErrRunNotFound
	}

	// 3. Inspect status
	switch r.Status {
	case drevtypes.StatusSuccess, drevtypes.StatusFailed:
		return nil, fmt.Errorf("%w: cannot cancel run in terminal status %s", ErrRunAlreadyTerminal, r.Status)

	case drevtypes.StatusCancelled:
		_ = tx.Rollback()
		fullRun, err := s.GetRun(ctx, runID)
		if err != nil {
			return nil, fmt.Errorf("fetching cancelled run: %w", err)
		}
		return &CancelResult{
			Run:            fullRun,
			PreviousStatus: drevtypes.StatusCancelled,
			AlreadyDone:    true,
		}, nil

	case drevtypes.StatusPending:
		now := time.Now().UTC()

		res, err := tx.ExecContext(ctx, `
			UPDATE runs
			SET status = 'cancelled',
			    failure_reason = 'cancelled',
			    interrupted_stage = 'scheduling',
			    finished_at = CASE WHEN finished_at IS NULL THEN $1 ELSE finished_at END,
			    cancellation_requested_at = CASE WHEN cancellation_requested_at IS NULL THEN $1 ELSE cancellation_requested_at END
			WHERE id = $2 AND status = 'pending'`,
			now, runID)
		if err != nil {
			return nil, fmt.Errorf("updating postgres pending run to cancelled: %w", err)
		}
		n, err := res.RowsAffected()
		if err != nil {
			return nil, fmt.Errorf("checking rows affected on postgres pending cancel: %w", err)
		}
		if n == 0 {
			var curStatus string
			if err := tx.QueryRowContext(ctx, `SELECT status FROM runs WHERE id = $1`, runID).Scan(&curStatus); err != nil {
				return nil, fmt.Errorf("re-checking postgres run status on pending cancel race: %w", err)
			}
			if curStatus == string(drevtypes.StatusCancelled) {
				_ = tx.Rollback()
				fullRun, err := s.GetRun(ctx, runID)
				if err != nil {
					return nil, err
				}
				return &CancelResult{Run: fullRun, PreviousStatus: drevtypes.StatusCancelled, AlreadyDone: true}, nil
			}
			return nil, fmt.Errorf("%w: run status changed concurrently to %s", ErrRunAlreadyTerminal, curStatus)
		}

		if _, err := tx.ExecContext(ctx, `
			UPDATE run_jobs
			SET status = 'cancelled',
			    failure_reason = 'cancelled',
			    finished_at = CASE WHEN finished_at IS NULL THEN $1 ELSE finished_at END
			WHERE run_id = $2 AND status = 'pending'`,
			now, runID); err != nil {
			return nil, fmt.Errorf("cancelling postgres pending jobs for run %s: %w", runID, err)
		}

		if _, err := tx.ExecContext(ctx, `DELETE FROM pipeline_outbox WHERE run_id = $1`, runID); err != nil {
			return nil, fmt.Errorf("deleting postgres outbox entry for run %s: %w", runID, err)
		}

		if err := tx.Commit(); err != nil {
			return nil, fmt.Errorf("committing postgres pending run cancellation: %w", err)
		}

		updatedRun, err := s.GetRun(ctx, runID)
		if err != nil {
			return nil, fmt.Errorf("fetching postgres updated run after cancellation: %w", err)
		}
		return &CancelResult{
			Run:            updatedRun,
			PreviousStatus: drevtypes.StatusPending,
			WasRunning:     false,
			AlreadyDone:    false,
			AlreadyPending: false,
		}, nil

	case drevtypes.StatusRunning:
		if r.CancellationRequestedAt != nil {
			_ = tx.Rollback()
			fullRun, err := s.GetRun(ctx, runID)
			if err != nil {
				return nil, fmt.Errorf("fetching postgres running run: %w", err)
			}
			return &CancelResult{
				Run:            fullRun,
				PreviousStatus: drevtypes.StatusRunning,
				WasRunning:     true,
				AlreadyPending: true,
				AlreadyDone:    false,
			}, nil
		}

		now := time.Now().UTC()
		res, err := tx.ExecContext(ctx, `
			UPDATE runs
			SET cancellation_requested_at = $1
			WHERE id = $2 AND status = 'running' AND cancellation_requested_at IS NULL`,
			now, runID)
		if err != nil {
			return nil, fmt.Errorf("setting cancellation intent on postgres running run: %w", err)
		}
		n, err := res.RowsAffected()
		if err != nil {
			return nil, fmt.Errorf("checking rows affected on setting postgres cancellation intent: %w", err)
		}
		if n == 0 {
			var curStatus string
			var cancelReq sql.NullTime
			if err := tx.QueryRowContext(ctx, `SELECT status, cancellation_requested_at FROM runs WHERE id = $1`, runID).Scan(&curStatus, &cancelReq); err != nil {
				return nil, fmt.Errorf("re-checking postgres run status on running cancel race: %w", err)
			}
			if curStatus == string(drevtypes.StatusSuccess) || curStatus == string(drevtypes.StatusFailed) {
				return nil, fmt.Errorf("%w: cannot cancel run in terminal status %s", ErrRunAlreadyTerminal, curStatus)
			}
			if curStatus == string(drevtypes.StatusCancelled) {
				_ = tx.Rollback()
				fullRun, err := s.GetRun(ctx, runID)
				if err != nil {
					return nil, err
				}
				return &CancelResult{Run: fullRun, PreviousStatus: drevtypes.StatusCancelled, AlreadyDone: true}, nil
			}
			if cancelReq.Valid {
				_ = tx.Rollback()
				fullRun, err := s.GetRun(ctx, runID)
				if err != nil {
					return nil, err
				}
				return &CancelResult{
					Run:            fullRun,
					PreviousStatus: drevtypes.StatusRunning,
					WasRunning:     true,
					AlreadyPending: true,
					AlreadyDone:    false,
				}, nil
			}
			return nil, fmt.Errorf("%w: run status changed concurrently to %s", ErrRunAlreadyTerminal, curStatus)
		}

		if err := tx.Commit(); err != nil {
			return nil, fmt.Errorf("committing postgres running cancellation intent: %w", err)
		}

		updatedRun, err := s.GetRun(ctx, runID)
		if err != nil {
			return nil, fmt.Errorf("fetching postgres updated run after recording cancellation intent: %w", err)
		}
		return &CancelResult{
			Run:            updatedRun,
			PreviousStatus: drevtypes.StatusRunning,
			WasRunning:     true,
			AlreadyPending: false,
			AlreadyDone:    false,
		}, nil

	default:
		return nil, fmt.Errorf("unsupported run status %s for cancellation", r.Status)
	}
}

// GetPendingOutbox retrieves up to limit pending, never-started runs from PostgreSQL outbox,
// ordered deterministically by creation time.
func (s *PostgresStore) GetPendingOutbox(ctx context.Context, limit int) ([]*drevtypes.OutboxItem, error) {
	if limit <= 0 {
		limit = 50
	}

	rows, err := s.db.QueryContext(ctx, `
		SELECT o.run_id, o.pipeline_spec, o.created_at
		FROM pipeline_outbox o
		JOIN runs r ON r.id = o.run_id
		WHERE r.status = 'pending' AND r.started_at IS NULL
		ORDER BY o.created_at ASC, o.run_id ASC
		LIMIT $1`, limit,
	)
	if err != nil {
		return nil, fmt.Errorf("querying postgres pending outbox: %w", err)
	}
	defer rows.Close()

	var items []*drevtypes.OutboxItem
	for rows.Next() {
		var item drevtypes.OutboxItem
		var createdAt time.Time
		if err := rows.Scan(&item.RunID, &item.PipelineSpec, &createdAt); err != nil {
			return nil, fmt.Errorf("scanning outbox item: %w", err)
		}
		item.CreatedAt = createdAt
		items = append(items, &item)
	}
	return items, rows.Err()
}

// FailRunWithDelivery atomically marks a run and its jobs as failed with terminal timestamps,
// deletes any matching pipeline_outbox record, and deletes the matching webhook delivery claim in PostgreSQL.
// Any failure rolls back all changes.
func (s *PostgresStore) FailRunWithDelivery(ctx context.Context, runID string, jobIDs []string, deliveryID string) error {
	if runID == "" {
		return errors.New("runID cannot be empty")
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("beginning fail run with delivery transaction: %w", err)
	}
	defer tx.Rollback()

	now := time.Now().UTC()

	// 1. Mark run failed
	res, err := tx.ExecContext(ctx, `
		UPDATE runs
		SET status = 'failed',
		    finished_at = CASE WHEN finished_at IS NULL THEN $1 ELSE finished_at END
		WHERE id = $2 AND (status NOT IN ('success', 'failed', 'cancelled', 'running') OR status = 'failed')`, now, runID,
	)
	if err != nil {
		return fmt.Errorf("updating run %s to failed: %w", runID, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("checking rows affected on run failure: %w", err)
	}
	if n == 0 {
		var currentStatus string
		err := tx.QueryRowContext(ctx, `SELECT status FROM runs WHERE id = $1`, runID).Scan(&currentStatus)
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("run %s not found", runID)
		}
		if err != nil {
			return fmt.Errorf("checking run status for %s: %w", runID, err)
		}
		if currentStatus == string(drevtypes.StatusRunning) {
			return fmt.Errorf("%w: cannot fail run %s in running state", ErrRunAlreadyClaimed, runID)
		}
		return fmt.Errorf("%w: cannot fail run %s in %s state", ErrRunAlreadyTerminal, runID, currentStatus)
	}

	// 2. Mark relevant jobs failed
	if len(jobIDs) > 0 {
		for _, jid := range jobIDs {
			res, err := tx.ExecContext(ctx, `
				UPDATE run_jobs
				SET status = 'failed',
				    finished_at = CASE WHEN finished_at IS NULL THEN $1 ELSE finished_at END
				WHERE id = $2 AND run_id = $3 AND (status NOT IN ('success', 'failed', 'cancelled', 'skipped') OR status = 'failed')`, now, jid, runID)
			if err != nil {
				return fmt.Errorf("updating run job %s to failed: %w", jid, err)
			}
			n, err := res.RowsAffected()
			if err != nil {
				return fmt.Errorf("checking rows affected for job %s: %w", jid, err)
			}
			if n == 0 {
				var jobRunID, jobStatus string
				err := tx.QueryRowContext(ctx, `SELECT run_id, status FROM run_jobs WHERE id = $1`, jid).Scan(&jobRunID, &jobStatus)
				if errors.Is(err, sql.ErrNoRows) || jobRunID != runID {
					return fmt.Errorf("run job %s not found for run %s", jid, runID)
				}
				if jobStatus == string(drevtypes.StatusSuccess) || jobStatus == string(drevtypes.StatusCancelled) || jobStatus == string(drevtypes.StatusSkipped) {
					continue
				}
				return fmt.Errorf("cannot update job %s from %s to failed", jid, jobStatus)
			}
		}
	} else {
		if _, err := tx.ExecContext(ctx, `
			UPDATE run_jobs
			SET status = 'failed',
			    finished_at = CASE WHEN finished_at IS NULL THEN $1 ELSE finished_at END
			WHERE run_id = $2 AND (status NOT IN ('success', 'failed', 'cancelled', 'skipped') OR status = 'failed')`, now, runID); err != nil {
			return fmt.Errorf("updating run jobs for run %s to failed: %w", runID, err)
		}
	}

	// 3. Delete matching outbox record
	if _, err := tx.ExecContext(ctx, `DELETE FROM pipeline_outbox WHERE run_id = $1`, runID); err != nil {
		return fmt.Errorf("deleting outbox record for run %s: %w", runID, err)
	}

	// 4. Delete matching webhook delivery claim if deliveryID is provided (scoped strictly to this run)
	if deliveryID != "" {
		res, err := tx.ExecContext(ctx, `DELETE FROM webhook_deliveries WHERE delivery_id = $1 AND run_id = $2`, deliveryID, runID)
		if err != nil {
			return fmt.Errorf("deleting delivery claim %s for run %s: %w", deliveryID, runID, err)
		}
		n, err := res.RowsAffected()
		if err != nil {
			return fmt.Errorf("checking rows affected on delivery deletion: %w", err)
		}
		if n == 0 {
			return fmt.Errorf("webhook delivery %s not found for run %s", deliveryID, runID)
		}
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("committing fail run with delivery transaction: %w", err)
	}
	return nil
}

// DeleteDelivery removes a webhook delivery record from PostgreSQL.
func (s *PostgresStore) DeleteDelivery(ctx context.Context, deliveryID string) error {
	_, err := s.db.ExecContext(ctx, `DELETE FROM webhook_deliveries WHERE delivery_id = $1`, deliveryID)
	return err
}

// RecordDelivery persists a webhook delivery record in PostgreSQL. Returns ErrDuplicateDelivery on duplicate delivery ID.
func (s *PostgresStore) RecordDelivery(ctx context.Context, delivery *drevtypes.WebhookDelivery) error {
	if delivery == nil || delivery.DeliveryID == "" {
		return errors.New("delivery cannot be nil or empty")
	}
	query := `
		INSERT INTO webhook_deliveries (delivery_id, event_type, repo, pr_number, run_id)
		VALUES ($1, $2, $3, $4, $5)`
	_, err := s.db.ExecContext(ctx, query,
		delivery.DeliveryID, delivery.EventType, delivery.Repo, delivery.PRNumber, delivery.RunID,
	)
	if err != nil {
		if pqErr, ok := err.(*pq.Error); ok && pqErr.Code == "23505" {
			return ErrDuplicateDelivery
		}
		if strings.Contains(err.Error(), "unique constraint") || strings.Contains(err.Error(), "duplicate key") {
			return ErrDuplicateDelivery
		}
		return fmt.Errorf("recording postgres webhook delivery: %w", err)
	}
	return nil
}

// GetDelivery retrieves the webhook delivery record from PostgreSQL.
func (s *PostgresStore) GetDelivery(ctx context.Context, deliveryID string) (*drevtypes.WebhookDelivery, error) {
	query := `
		SELECT delivery_id, event_type, repo, pr_number, run_id, created_at
		FROM webhook_deliveries
		WHERE delivery_id = $1`
	var d drevtypes.WebhookDelivery
	var createdAt sql.NullTime
	err := s.db.QueryRowContext(ctx, query, deliveryID).Scan(
		&d.DeliveryID, &d.EventType, &d.Repo, &d.PRNumber, &d.RunID, &createdAt,
	)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, fmt.Errorf("getting postgres webhook delivery: %w", err)
	}
	d.CreatedAt = scanNullTime(&createdAt)
	return &d, nil
}

// SetRunCheckRunID atomically persists checkRunID on the run only if github_check_run_id is currently NULL.
// Returns ErrRunNotFound if the run does not exist, or ErrCheckRunAlreadySet if a Check Run ID is already stored.
func (s *PostgresStore) SetRunCheckRunID(ctx context.Context, runID string, checkRunID int64) error {
	if strings.TrimSpace(runID) == "" {
		return fmt.Errorf("%w: runID cannot be empty", ErrRunNotFound)
	}
	if checkRunID <= 0 {
		return errors.New("checkRunID must be positive")
	}

	res, err := s.db.ExecContext(ctx,
		`UPDATE runs SET github_check_run_id = $1 WHERE id = $2 AND github_check_run_id IS NULL`,
		checkRunID, runID,
	)
	if err != nil {
		return fmt.Errorf("setting github_check_run_id: %w", err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("checking rows affected for github_check_run_id: %w", err)
	}
	if affected > 0 {
		return nil
	}

	var existing sql.NullInt64
	err = s.db.QueryRowContext(ctx, `SELECT github_check_run_id FROM runs WHERE id = $1`, runID).Scan(&existing)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrRunNotFound
	}
	if err != nil {
		return fmt.Errorf("checking existing github_check_run_id: %w", err)
	}
	return ErrCheckRunAlreadySet
}

// EnqueueCheckRunDelivery records or updates a durable Check Run reconciliation request for runID.
func (s *PostgresStore) EnqueueCheckRunDelivery(ctx context.Context, runID string, desiredStatus drevtypes.RunStatus) error {
	if strings.TrimSpace(runID) == "" {
		return fmt.Errorf("%w: runID cannot be empty", ErrRunNotFound)
	}
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO check_run_deliveries (run_id, desired_status, next_attempt_at, updated_at)
		VALUES ($1, $2, NOW(), NOW())
		ON CONFLICT (run_id) DO UPDATE SET
			desired_status = EXCLUDED.desired_status,
			next_attempt_at = NOW(),
			updated_at = NOW()`,
		runID, string(desiredStatus),
	)
	if err != nil {
		return fmt.Errorf("enqueuing check run delivery: %w", err)
	}
	return nil
}

// ClaimDueCheckRunDeliveries atomically claims up to limit due Check Run deliveries,
// assigning a unique per-claim fencing token to each claimed row.
func (s *PostgresStore) ClaimDueCheckRunDeliveries(ctx context.Context, leaseDuration time.Duration, limit int) ([]ClaimedCheckRunDelivery, error) {
	if limit <= 0 {
		return nil, nil
	}
	expiresAt := time.Now().UTC().Add(leaseDuration)
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("beginning check run claim tx: %w", err)
	}
	defer tx.Rollback()

	rows, err := tx.QueryContext(ctx, `
		SELECT run_id FROM check_run_deliveries
		WHERE reported_status <> desired_status
		  AND next_attempt_at <= NOW()
		  AND (lease_expires_at IS NULL OR lease_expires_at <= NOW())
		ORDER BY updated_at ASC
		LIMIT $1
		FOR UPDATE SKIP LOCKED`,
		limit,
	)
	if err != nil {
		return nil, fmt.Errorf("querying due check run deliveries: %w", err)
	}
	var runIDs []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return nil, fmt.Errorf("scanning claimed check run delivery: %w", err)
		}
		runIDs = append(runIDs, id)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(runIDs) == 0 {
		return nil, nil
	}

	claimed := make([]ClaimedCheckRunDelivery, 0, len(runIDs))
	for _, id := range runIDs {
		token := uuid.NewString()
		if _, err := tx.ExecContext(ctx, `
			UPDATE check_run_deliveries
			SET lease_owner = $1, lease_expires_at = $2, updated_at = NOW()
			WHERE run_id = $3`,
			token, expiresAt, id,
		); err != nil {
			return nil, fmt.Errorf("claiming check run delivery %s: %w", id, err)
		}
		claimed = append(claimed, ClaimedCheckRunDelivery{RunID: id, LeaseToken: token})
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("committing check run claim tx: %w", err)
	}
	return claimed, nil
}

// CompleteCheckRunDelivery marks a claimed Check Run delivery as reported at reportedStatus and releases the lease.
func (s *PostgresStore) CompleteCheckRunDelivery(ctx context.Context, runID string, leaseToken string, reportedStatus drevtypes.RunStatus) error {
	res, err := s.db.ExecContext(ctx, `
		UPDATE check_run_deliveries
		SET reported_status = $1, lease_owner = '', lease_expires_at = NULL, last_error = '', updated_at = NOW()
		WHERE run_id = $2 AND lease_owner = $3`,
		string(reportedStatus), runID, leaseToken,
	)
	if err != nil {
		return fmt.Errorf("completing check run delivery: %w", err)
	}
	if affected, err := res.RowsAffected(); err == nil && affected == 0 {
		return ErrStaleCheckRunLease
	}
	return nil
}

// RetryCheckRunDelivery records a transient failure, schedules nextAttemptAt, and releases the lease.
func (s *PostgresStore) RetryCheckRunDelivery(ctx context.Context, runID string, leaseToken string, nextAttemptAt time.Time, lastErr string) error {
	res, err := s.db.ExecContext(ctx, `
		UPDATE check_run_deliveries
		SET attempts = attempts + 1, next_attempt_at = $1, lease_owner = '', lease_expires_at = NULL, last_error = $2, updated_at = NOW()
		WHERE run_id = $3 AND lease_owner = $4`,
		nextAttemptAt.UTC(), lastErr, runID, leaseToken,
	)
	if err != nil {
		return fmt.Errorf("retrying check run delivery: %w", err)
	}
	if affected, err := res.RowsAffected(); err == nil && affected == 0 {
		return ErrStaleCheckRunLease
	}
	return nil
}
