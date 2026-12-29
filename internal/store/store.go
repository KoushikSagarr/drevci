package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log"
	"math"
	"strings"
	"time"

	"github.com/drevci/drev/internal/secrets"
	"github.com/drevci/drev/pkg/drevtypes"
	"github.com/google/uuid"
	_ "modernc.org/sqlite"
)

// ErrNotSupported is returned by SQLite stubs for SaaS-only methods.
var ErrNotSupported = errors.New("operation not supported in single-tenant mode")

const schema = `
CREATE TABLE IF NOT EXISTS runs (
	id            TEXT PRIMARY KEY,
	org_id        TEXT NOT NULL DEFAULT '',
	pipeline_name TEXT NOT NULL,
	status        TEXT NOT NULL,
	triggered_by  TEXT NOT NULL DEFAULT 'api',
	commit_sha    TEXT,
	commit_msg    TEXT,
	branch        TEXT,
	started_at    DATETIME,
	finished_at   DATETIME,
	created_at    DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
	failure_reason TEXT,
	interrupted_stage TEXT,
	cancellation_requested_at DATETIME,
	github_installation_id INTEGER,
	github_repo_id INTEGER,
	github_repo TEXT,
	github_check_run_id INTEGER
);

CREATE TABLE IF NOT EXISTS check_run_deliveries (
	run_id TEXT PRIMARY KEY,
	desired_status TEXT NOT NULL,
	reported_status TEXT NOT NULL DEFAULT '',
	attempts INTEGER NOT NULL DEFAULT 0,
	next_attempt_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
	lease_owner TEXT NOT NULL DEFAULT '',
	lease_expires_at DATETIME,
	last_error TEXT NOT NULL DEFAULT '',
	updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
	FOREIGN KEY(run_id) REFERENCES runs(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS secrets (
	id TEXT PRIMARY KEY,
	org_id TEXT NOT NULL DEFAULT '',
	repo TEXT NOT NULL DEFAULT '',
	name TEXT NOT NULL,
	ciphertext BLOB NOT NULL,
	nonce BLOB NOT NULL,
	key_version INTEGER NOT NULL,
	created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
	updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
	UNIQUE(org_id, repo, name)
);

CREATE INDEX IF NOT EXISTS idx_secrets_scope ON secrets(org_id, repo);

CREATE TABLE IF NOT EXISTS run_jobs (
	id          TEXT PRIMARY KEY,
	run_id      TEXT NOT NULL REFERENCES runs(id),
	job_name    TEXT NOT NULL,
	status      TEXT NOT NULL,
	started_at  DATETIME,
	finished_at DATETIME,
	failure_reason TEXT
);

CREATE INDEX IF NOT EXISTS idx_runs_created_at ON runs(created_at DESC);
CREATE INDEX IF NOT EXISTS idx_runs_status_created_at ON runs(status, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_run_jobs_run_id ON run_jobs(run_id);`

// ErrDuplicateDelivery indicates that a webhook delivery with the same ID has already been recorded.
var ErrDuplicateDelivery = errors.New("duplicate webhook delivery")

// ErrRunAlreadyClaimed indicates that a run is no longer pending or has already been claimed by another worker.
var ErrRunAlreadyClaimed = errors.New("run already claimed or not pending")

// ErrWorkerLimitExceeded indicates that an organization has reached its maximum allowed active runs.
var ErrWorkerLimitExceeded = errors.New("worker limit reached for plan")

// ErrOrgNotFound indicates that the specified organization does not exist.
var ErrOrgNotFound = errors.New("organization not found")

// ErrRunAlreadyTerminal indicates that a run is in a terminal state and cannot transition to a different status.
var ErrRunAlreadyTerminal = errors.New("run is in a terminal state")

// ErrJobAlreadyTerminal indicates that a job is in a terminal state and cannot transition to a different status.
var ErrJobAlreadyTerminal = errors.New("job is in a terminal state")

// ErrCheckRunAlreadySet indicates that a run already has a non-null GitHub Check Run ID.
var ErrCheckRunAlreadySet = errors.New("github check run id already set")

// ErrStaleCheckRunLease indicates that a Check Run delivery lease token is invalid, expired, or superseded.
var ErrStaleCheckRunLease = errors.New("stale or invalid check run delivery lease")

// ClaimedCheckRunDelivery represents a claimed Check Run delivery with its unique per-claim fencing token.
type ClaimedCheckRunDelivery struct {
	RunID      string
	LeaseToken string
}

// ErrRunNotFound indicates that a requested run does not exist or does not belong to the tenant.
var ErrRunNotFound = errors.New("run not found")

// ErrCancellationRequested indicates that a run cannot transition to success because cancellation was requested.
var ErrCancellationRequested = errors.New("cancellation requested for run")

// CancelResult describes the outcome of a CancelRun operation.
type CancelResult struct {
	Run            *drevtypes.Run       `json:"run"`
	PreviousStatus drevtypes.RunStatus `json:"previous_status"`
	WasRunning     bool                 `json:"was_running"`
	AlreadyDone    bool                 `json:"already_done"`
	AlreadyPending bool                 `json:"already_pending"`
}

// Store defines the persistence interface for pipeline runs and SaaS tenancy.
type Store interface {
	// ── Core pipeline methods ──────────────────────────────────────────────
	CreateRun(ctx context.Context, run *drevtypes.Run) error
	GetRun(ctx context.Context, id string) (*drevtypes.Run, error)
	UpdateRunStatus(ctx context.Context, id string, status drevtypes.RunStatus) error
	UpdateRunStatusWithDiagnostics(ctx context.Context, id string, status drevtypes.RunStatus, failureReason string, interruptedStage string) error
	CancelRun(ctx context.Context, runID string, orgID string) (*CancelResult, error)
	SetRunCheckRunID(ctx context.Context, runID string, checkRunID int64) error
	EnqueueCheckRunDelivery(ctx context.Context, runID string, desiredStatus drevtypes.RunStatus) error
	ClaimDueCheckRunDeliveries(ctx context.Context, leaseDuration time.Duration, limit int) ([]ClaimedCheckRunDelivery, error)
	CompleteCheckRunDelivery(ctx context.Context, runID string, leaseToken string, reportedStatus drevtypes.RunStatus) error
	RetryCheckRunDelivery(ctx context.Context, runID string, leaseToken string, nextAttemptAt time.Time, lastErr string) error

	// ── Secrets management methods ─────────────────────────────────────────
	SetSecret(ctx context.Context, cipher *secrets.Cipher, scope SecretScope, name, plaintext string) (*SecretMetadata, error)
	DeleteSecret(ctx context.Context, scope SecretScope, name string) error
	ListSecretNames(ctx context.Context, scope SecretScope) ([]SecretMetadata, error)
	ResolveSecrets(ctx context.Context, cipher *secrets.Cipher, scope SecretScope, names []string) (map[string]string, error)
	ListRuns(ctx context.Context, limit int) ([]*drevtypes.Run, error)
	ListRunsByOrg(ctx context.Context, orgID string, limit int) ([]*drevtypes.Run, error)
	CreateRunJob(ctx context.Context, job *drevtypes.RunJob) error
	CreateRunJobs(ctx context.Context, runID string, jobs []*drevtypes.RunJob) error
	UpdateRunJobStatus(ctx context.Context, id string, status drevtypes.RunStatus) error
	UpdateRunJobStatusWithDiagnostics(ctx context.Context, id string, status drevtypes.RunStatus, failureReason string) error
	ResetGhostRuns(ctx context.Context) ([]string, error)
	GetRunJobs(ctx context.Context, runID string) ([]*drevtypes.RunJob, error)
	GetRunStats(ctx context.Context, orgID string, sampleLimit int) (*drevtypes.RunStats, error)
	CreateRunWithLimit(ctx context.Context, run *drevtypes.Run, jobs []*drevtypes.RunJob, workerLimit int, pipelineSpec string) error

	// ── Webhook delivery idempotency & durable outbox ─────────────────────
	CreateRunWithDelivery(ctx context.Context, delivery *drevtypes.WebhookDelivery, run *drevtypes.Run, jobs []*drevtypes.RunJob, pipelineSpec string) error
	RecordDelivery(ctx context.Context, delivery *drevtypes.WebhookDelivery) error
	GetDelivery(ctx context.Context, deliveryID string) (*drevtypes.WebhookDelivery, error)
	DeleteDelivery(ctx context.Context, deliveryID string) error
	ClaimRunForExecution(ctx context.Context, runID string) error
	FailRunWithDelivery(ctx context.Context, runID string, jobIDs []string, deliveryID string) error
	GetPendingOutbox(ctx context.Context, limit int) ([]*drevtypes.OutboxItem, error)

	// ── Org management (PostgreSQL / SaaS only) ───────────────────────────
	CreateOrg(ctx context.Context, org *drevtypes.Org) error
	GetOrgBySlug(ctx context.Context, slug string) (*drevtypes.Org, error)
	GetOrgByID(ctx context.Context, id string) (*drevtypes.Org, error)

	// ── Token management ──────────────────────────────────────────────────
	CreateToken(ctx context.Context, token *drevtypes.APIToken) error
	ValidateToken(ctx context.Context, tokenHash string) (*drevtypes.APIToken, error)
	GetOrgFromToken(ctx context.Context, tokenHash string) (*drevtypes.Org, error)

	// ── Usage tracking ────────────────────────────────────────────────────
	RecordUsage(ctx context.Context, orgID string, eventType string, runID string) error
	GetMonthlyUsage(ctx context.Context, orgID string) (int, error)
}

// ─── SQLite implementation ────────────────────────────────────────────────────

// SQLiteStore implements Store backed by a SQLite database.
type SQLiteStore struct {
	db                     *sql.DB
	stmtCreateRun          *sql.Stmt
	stmtGetRun             *sql.Stmt
	stmtUpdateRunStatus    *sql.Stmt
	stmtListRuns           *sql.Stmt
	stmtCreateRunJob       *sql.Stmt
	stmtUpdateRunJobStatus *sql.Stmt
	stmtGetRunJobs         *sql.Stmt
	stmtGetTerminalRuns    *sql.Stmt
	stmtGetRecentFailures  *sql.Stmt
	stmtCountActiveRuns    *sql.Stmt
	stmtCountTotalRuns     *sql.Stmt
	stmtRecordDelivery     *sql.Stmt
	stmtGetDelivery        *sql.Stmt
}

type columnDef struct {
	name       string
	definition string
}

var requiredRunsColumns = []columnDef{
	{name: "org_id", definition: "TEXT NOT NULL DEFAULT ''"},
	{name: "triggered_by", definition: "TEXT NOT NULL DEFAULT 'api'"},
	{name: "commit_sha", definition: "TEXT"},
	{name: "commit_msg", definition: "TEXT"},
	{name: "branch", definition: "TEXT"},
	{name: "started_at", definition: "DATETIME"},
	{name: "finished_at", definition: "DATETIME"},
	{name: "created_at", definition: "DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP"},
	{name: "failure_reason", definition: "TEXT"},
	{name: "interrupted_stage", definition: "TEXT"},
	{name: "cancellation_requested_at", definition: "DATETIME"},
	{name: "github_installation_id", definition: "INTEGER"},
	{name: "github_repo_id", definition: "INTEGER"},
	{name: "github_repo", definition: "TEXT"},
	{name: "github_check_run_id", definition: "INTEGER"},
}

var requiredRunJobsColumns = []columnDef{
	{name: "started_at", definition: "DATETIME"},
	{name: "finished_at", definition: "DATETIME"},
	{name: "failure_reason", definition: "TEXT"},
}

func getExistingColumns(ctx context.Context, db *sql.DB, tableName string) (map[string]bool, error) {
	rows, err := db.QueryContext(ctx, fmt.Sprintf("PRAGMA table_info(%s)", tableName))
	if err != nil {
		return nil, fmt.Errorf("querying table_info for %s: %w", tableName, err)
	}
	defer rows.Close()

	cols := make(map[string]bool)
	for rows.Next() {
		var cid int
		var name, colType string
		var notNull, pk int
		var dfltValue sql.NullString
		if err := rows.Scan(&cid, &name, &colType, &notNull, &dfltValue, &pk); err != nil {
			return nil, fmt.Errorf("scanning table_info for %s: %w", tableName, err)
		}
		cols[name] = true
	}
	return cols, rows.Err()
}

func migrateTable(ctx context.Context, db *sql.DB, tableName string, requiredCols []columnDef) error {
	existingCols, err := getExistingColumns(ctx, db, tableName)
	if err != nil {
		return err
	}

	var missing []columnDef
	for _, col := range requiredCols {
		if !existingCols[col.name] {
			missing = append(missing, col)
		}
	}

	if len(missing) == 0 {
		return nil
	}

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("beginning migration transaction for %s: %w", tableName, err)
	}
	defer func() {
		_ = tx.Rollback()
	}()

	for _, col := range missing {
		stmt := fmt.Sprintf("ALTER TABLE %s ADD COLUMN %s %s", tableName, col.name, col.definition)
		if _, err := tx.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("executing %q: %w", stmt, err)
		}
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("committing migration transaction for %s: %w", tableName, err)
	}

	return nil
}

func migrateSQLite(ctx context.Context, db *sql.DB) error {
	if _, err := db.ExecContext(ctx, schema); err != nil {
		return fmt.Errorf("creating base schema: %w", err)
	}

	if err := migrateTable(ctx, db, "runs", requiredRunsColumns); err != nil {
		return fmt.Errorf("migrating runs table: %w", err)
	}

	if err := migrateTable(ctx, db, "run_jobs", requiredRunJobsColumns); err != nil {
		return fmt.Errorf("migrating run_jobs table: %w", err)
	}

	if _, err := db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS webhook_deliveries (
		delivery_id TEXT PRIMARY KEY,
		event_type  TEXT NOT NULL,
		repo        TEXT NOT NULL DEFAULT '',
		pr_number   INTEGER NOT NULL DEFAULT 0,
		run_id      TEXT NOT NULL,
		created_at  DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
	)`); err != nil {
		return fmt.Errorf("creating webhook_deliveries table: %w", err)
	}

	if _, err := db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS pipeline_outbox (
		run_id        TEXT PRIMARY KEY REFERENCES runs(id) ON DELETE CASCADE,
		pipeline_spec TEXT NOT NULL,
		created_at    DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
	)`); err != nil {
		return fmt.Errorf("creating pipeline_outbox table: %w", err)
	}

	indexes := []string{
		`CREATE INDEX IF NOT EXISTS idx_runs_created_at ON runs(created_at DESC)`,
		`CREATE INDEX IF NOT EXISTS idx_runs_status_created_at ON runs(status, created_at DESC)`,
		`CREATE INDEX IF NOT EXISTS idx_run_jobs_run_id ON run_jobs(run_id)`,
		`CREATE INDEX IF NOT EXISTS idx_webhook_deliveries_run_id ON webhook_deliveries(run_id)`,
		`CREATE INDEX IF NOT EXISTS idx_pipeline_outbox_created_at ON pipeline_outbox(created_at ASC)`,
	}
	for _, idx := range indexes {
		if _, err := db.ExecContext(ctx, idx); err != nil {
			return fmt.Errorf("creating index: %w", err)
		}
	}

	return nil
}

// Open creates or opens a SQLite database at dbPath, initialises
// the schema, enables WAL mode, runs safe migrations, and prepares all statements.
func Open(dbPath string) (*SQLiteStore, error) {
	dsn := dbPath
	if !strings.Contains(dsn, "?") {
		dsn += "?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_txlock=immediate"
	} else {
		if !strings.Contains(dsn, "busy_timeout") {
			dsn += "&_pragma=busy_timeout(5000)"
		}
		if !strings.Contains(dsn, "_txlock") {
			dsn += "&_txlock=immediate"
		}
	}

	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("opening database: %w", err)
	}

	if _, err := db.Exec("PRAGMA journal_mode=WAL"); err != nil {
		db.Close()
		return nil, fmt.Errorf("enabling WAL mode: %w", err)
	}

	if _, err := db.Exec("PRAGMA busy_timeout = 5000"); err != nil {
		db.Close()
		return nil, fmt.Errorf("setting busy timeout: %w", err)
	}

	if err := migrateSQLite(context.Background(), db); err != nil {
		db.Close()
		return nil, fmt.Errorf("migrating schema: %w", err)
	}

	s := &SQLiteStore{db: db}
	if err := s.prepare(); err != nil {
		db.Close()
		return nil, fmt.Errorf("preparing statements: %w", err)
	}

	return s, nil
}

// Close closes all prepared statements and the database connection.
func (s *SQLiteStore) Close() error {
	for _, stmt := range []*sql.Stmt{
		s.stmtCreateRun, s.stmtGetRun, s.stmtUpdateRunStatus,
		s.stmtListRuns, s.stmtCreateRunJob, s.stmtUpdateRunJobStatus,
		s.stmtGetRunJobs, s.stmtGetTerminalRuns, s.stmtGetRecentFailures,
		s.stmtCountActiveRuns, s.stmtCountTotalRuns,
		s.stmtRecordDelivery, s.stmtGetDelivery,
	} {
		if stmt != nil {
			stmt.Close()
		}
	}
	return s.db.Close()
}

func (s *SQLiteStore) prepare() error {
	var err error

	s.stmtCreateRun, err = s.db.Prepare(
		`INSERT INTO runs (id, org_id, pipeline_name, status, triggered_by, commit_sha, commit_msg, branch, started_at, finished_at, failure_reason, interrupted_stage, cancellation_requested_at, github_installation_id, github_repo_id, github_repo, github_check_run_id)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`)
	if err != nil {
		return err
	}

	s.stmtGetRun, err = s.db.Prepare(
		`SELECT id, org_id, pipeline_name, status, triggered_by, commit_sha, commit_msg, branch, started_at, finished_at, failure_reason, interrupted_stage, cancellation_requested_at, github_installation_id, github_repo_id, github_repo, github_check_run_id
		 FROM runs WHERE id = ?`)
	if err != nil {
		return err
	}

	s.stmtUpdateRunStatus, err = s.db.Prepare(
		`UPDATE runs SET status = ?,
		 started_at  = CASE WHEN ? = 'running' AND started_at IS NULL THEN ? ELSE started_at END,
		 finished_at = CASE WHEN finished_at IS NULL AND ? IN ('success', 'failed', 'cancelled') THEN ? ELSE finished_at END,
		 failure_reason = CASE WHEN ? != '' THEN ? ELSE failure_reason END,
		 interrupted_stage = CASE WHEN ? != '' THEN ? ELSE interrupted_stage END
		 WHERE id = ?
		   AND (
		     (? != 'success' AND (status NOT IN ('success', 'failed', 'cancelled') OR status = ?))
		     OR
		     (? = 'success' AND (
		       (status = 'running' AND cancellation_requested_at IS NULL)
		       OR status = 'success'
		     ))
		   )`)
	if err != nil {
		return err
	}

	s.stmtListRuns, err = s.db.Prepare(
		`SELECT id, org_id, pipeline_name, status, triggered_by, commit_sha, commit_msg, branch, started_at, finished_at, failure_reason, interrupted_stage, cancellation_requested_at, github_installation_id, github_repo_id, github_repo, github_check_run_id
		 FROM runs ORDER BY created_at DESC, rowid DESC LIMIT ?`)
	if err != nil {
		return err
	}

	s.stmtCreateRunJob, err = s.db.Prepare(
		`INSERT INTO run_jobs (id, run_id, job_name, status, started_at, finished_at, failure_reason) VALUES (?, ?, ?, ?, ?, ?, ?)`)
	if err != nil {
		return err
	}

	s.stmtUpdateRunJobStatus, err = s.db.Prepare(
		`UPDATE run_jobs SET status = ?,
		 started_at  = CASE WHEN ? = 'running' AND started_at IS NULL THEN ? ELSE started_at END,
		 finished_at = CASE WHEN finished_at IS NULL AND ? IN ('success', 'failed', 'cancelled', 'skipped') THEN ? ELSE finished_at END,
		 failure_reason = CASE WHEN ? != '' THEN ? ELSE failure_reason END
		 WHERE id = ? AND (status NOT IN ('success', 'failed', 'cancelled', 'skipped') OR status = ?)`)
	if err != nil {
		return err
	}

	s.stmtGetRunJobs, err = s.db.Prepare(
		`SELECT id, run_id, job_name, status, started_at, finished_at, failure_reason FROM run_jobs WHERE run_id = ?`)
	if err != nil {
		return err
	}

	s.stmtGetTerminalRuns, err = s.db.Prepare(
		`SELECT id, org_id, pipeline_name, status, triggered_by, commit_sha, commit_msg, branch, started_at, finished_at, failure_reason, interrupted_stage, cancellation_requested_at, github_installation_id, github_repo_id, github_repo, github_check_run_id
		 FROM runs
		 WHERE status IN ('success', 'failed', 'cancelled')
		 ORDER BY created_at DESC, rowid DESC
		 LIMIT ?`)
	if err != nil {
		return err
	}

	s.stmtGetRecentFailures, err = s.db.Prepare(
		`SELECT id, org_id, pipeline_name, status, triggered_by, commit_sha, commit_msg, branch, started_at, finished_at, failure_reason, interrupted_stage, cancellation_requested_at, github_installation_id, github_repo_id, github_repo, github_check_run_id
		 FROM runs
		 WHERE status = 'failed'
		 ORDER BY created_at DESC, rowid DESC
		 LIMIT 5`)
	if err != nil {
		return err
	}

	s.stmtCountActiveRuns, err = s.db.Prepare(
		`SELECT COUNT(*) FROM runs WHERE status IN ('running', 'pending')`)
	if err != nil {
		return err
	}

	s.stmtCountTotalRuns, err = s.db.Prepare(
		`SELECT COUNT(*) FROM runs`)
	if err != nil {
		return err
	}

	s.stmtRecordDelivery, err = s.db.Prepare(
		`INSERT INTO webhook_deliveries (delivery_id, event_type, repo, pr_number, run_id)
		 VALUES (?, ?, ?, ?, ?)`)
	if err != nil {
		return err
	}

	s.stmtGetDelivery, err = s.db.Prepare(
		`SELECT delivery_id, event_type, repo, pr_number, run_id, created_at
		 FROM webhook_deliveries WHERE delivery_id = ?`)
	if err != nil {
		return err
	}

	return nil
}

// ─── helpers ─────────────────────────────────────────────────────────────────

func nullTimeParam(t time.Time) interface{} {
	if t.IsZero() {
		return nil
	}
	return t.UTC().Format(time.RFC3339)
}

func nullTimePtrParam(t *time.Time) interface{} {
	if t == nil || t.IsZero() {
		return nil
	}
	return t.UTC().Format(time.RFC3339Nano)
}

func scanTime(val *sql.NullString) time.Time {
	if !val.Valid {
		return time.Time{}
	}
	t, _ := time.Parse(time.RFC3339, val.String)
	return t
}

func scanTimePtr(val *sql.NullString) *time.Time {
	if !val.Valid || val.String == "" {
		return nil
	}
	if t, err := time.Parse(time.RFC3339Nano, val.String); err == nil {
		utc := t.UTC()
		return &utc
	}
	if t, err := time.Parse(time.RFC3339, val.String); err == nil {
		utc := t.UTC()
		return &utc
	}
	if t, err := time.Parse("2006-01-02 15:04:05.999999999", val.String); err == nil {
		utc := t.UTC()
		return &utc
	}
	if t, err := time.Parse("2006-01-02 15:04:05", val.String); err == nil {
		utc := t.UTC()
		return &utc
	}
	return nil
}

func nullInt64PtrParam(v *int64) interface{} {
	if v == nil {
		return nil
	}
	return *v
}

func scanNullInt64Ptr(n sql.NullInt64) *int64 {
	if !n.Valid {
		return nil
	}
	val := n.Int64
	return &val
}

func scanRun(row interface {
	Scan(...interface{}) error
}) (*drevtypes.Run, error) {
	var r drevtypes.Run
	var status, triggeredBy string
	var commitSHA, commitMsg, branch sql.NullString
	var startedAt, finishedAt sql.NullString
	var failureReason, interruptedStage sql.NullString
	var cancellationRequestedAt sql.NullString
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
	r.CommitSHA = commitSHA.String
	r.CommitMsg = commitMsg.String
	r.Branch = branch.String
	r.StartedAt = scanTime(&startedAt)
	r.FinishedAt = scanTime(&finishedAt)
	r.FailureReason = failureReason.String
	r.InterruptedStage = interruptedStage.String
	r.CancellationRequestedAt = scanTimePtr(&cancellationRequestedAt)
	r.GitHubInstallationID = scanNullInt64Ptr(ghInstallationID)
	r.GitHubRepoID = scanNullInt64Ptr(ghRepoID)
	r.GitHubRepo = ghRepo.String
	r.GitHubCheckRunID = scanNullInt64Ptr(ghCheckRunID)
	return &r, nil
}

// ─── Core methods ─────────────────────────────────────────────────────────────

func (s *SQLiteStore) CreateRun(ctx context.Context, run *drevtypes.Run) error {
	_, err := s.stmtCreateRun.ExecContext(ctx,
		run.ID, run.OrgID, run.PipelineID, string(run.Status),
		run.TriggeredBy, nullStr(run.CommitSHA), nullStr(run.CommitMsg), nullStr(run.Branch),
		nullTimeParam(run.StartedAt), nullTimeParam(run.FinishedAt),
		nullStr(run.FailureReason), nullStr(run.InterruptedStage),
		nullTimePtrParam(run.CancellationRequestedAt),
		nullInt64PtrParam(run.GitHubInstallationID), nullInt64PtrParam(run.GitHubRepoID), nullStr(run.GitHubRepo), nullInt64PtrParam(run.GitHubCheckRunID),
	)
	return err
}

// CreateRunWithLimit atomically checks organization capacity and creates a run with its jobs and outbox record.
func (s *SQLiteStore) CreateRunWithLimit(ctx context.Context, run *drevtypes.Run, jobs []*drevtypes.RunJob, workerLimit int, pipelineSpec string) error {
	if run == nil || strings.TrimSpace(run.ID) == "" {
		return errors.New("run or run.ID cannot be empty")
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("beginning sqlite transaction: %w", err)
	}
	defer tx.Rollback()

	if workerLimit > 0 {
		if strings.TrimSpace(run.OrgID) == "" {
			return errors.New("cannot enforce worker limit without valid org_id")
		}

		var activeRuns int
		err := tx.QueryRowContext(ctx, `
			SELECT COUNT(*) FROM runs
			WHERE org_id = ? AND status IN ('running', 'pending')`, run.OrgID).Scan(&activeRuns)
		if err != nil {
			return fmt.Errorf("counting active runs for organization: %w", err)
		}

		if activeRuns >= workerLimit {
			return ErrWorkerLimitExceeded
		}
	}

	now := time.Now().UTC().Format(time.RFC3339)

	// 1. Insert parent run
	_, err = tx.ExecContext(ctx, `
		INSERT INTO runs (id, org_id, pipeline_name, status, triggered_by, commit_sha, commit_msg, branch, started_at, finished_at, failure_reason, interrupted_stage, cancellation_requested_at, github_installation_id, github_repo_id, github_repo, github_check_run_id)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		run.ID, run.OrgID, run.PipelineID, string(run.Status),
		run.TriggeredBy, nullStr(run.CommitSHA), nullStr(run.CommitMsg), nullStr(run.Branch),
		nullTimeParam(run.StartedAt), nullTimeParam(run.FinishedAt),
		nullStr(run.FailureReason), nullStr(run.InterruptedStage),
		nullTimePtrParam(run.CancellationRequestedAt),
		nullInt64PtrParam(run.GitHubInstallationID), nullInt64PtrParam(run.GitHubRepoID), nullStr(run.GitHubRepo), nullInt64PtrParam(run.GitHubCheckRunID),
	)
	if err != nil {
		return fmt.Errorf("inserting sqlite run: %w", err)
	}

	// 2. Insert run jobs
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
			VALUES (?, ?, ?, ?, ?, ?, ?)`,
			job.ID, run.ID, job.JobName, string(status),
			nullTimeParam(job.StartedAt), nullTimeParam(job.FinishedAt),
			nullStr(job.FailureReason),
		)
		if err != nil {
			return fmt.Errorf("inserting sqlite run job: %w", err)
		}
	}

	// 3. Insert into pipeline_outbox if pipelineSpec is provided
	if strings.TrimSpace(pipelineSpec) != "" {
		_, err = tx.ExecContext(ctx, `
			INSERT INTO pipeline_outbox (run_id, pipeline_spec, created_at)
			VALUES (?, ?, ?)`,
			run.ID, pipelineSpec, now,
		)
		if err != nil {
			return fmt.Errorf("inserting sqlite pipeline outbox: %w", err)
		}
	}

	return tx.Commit()
}

func nullStr(s string) interface{} {
	if s == "" {
		return nil
	}
	return s
}

func (s *SQLiteStore) GetRun(ctx context.Context, id string) (*drevtypes.Run, error) {
	r, err := scanRun(s.stmtGetRun.QueryRowContext(ctx, id))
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

func (s *SQLiteStore) UpdateRunStatus(ctx context.Context, id string, status drevtypes.RunStatus) error {
	return s.UpdateRunStatusWithDiagnostics(ctx, id, status, "", "")
}

func isTerminalRunStatus(status drevtypes.RunStatus) bool {
	return status == drevtypes.StatusSuccess ||
		status == drevtypes.StatusFailed ||
		status == drevtypes.StatusCancelled
}

func (s *SQLiteStore) UpdateRunStatusWithDiagnostics(ctx context.Context, id string, status drevtypes.RunStatus, failureReason string, interruptedStage string) error {
	now := time.Now().UTC().Format(time.RFC3339)
	res, err := s.stmtUpdateRunStatus.ExecContext(ctx,
		string(status), string(status), now, string(status), now,
		failureReason, failureReason, interruptedStage, interruptedStage,
		id, string(status), string(status), string(status))
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		var currentStatus string
		var cancelReq sql.NullString
		err := s.db.QueryRowContext(ctx, `SELECT status, cancellation_requested_at FROM runs WHERE id = ?`, id).Scan(&currentStatus, &cancelReq)
		if errors.Is(err, sql.ErrNoRows) {
			return sql.ErrNoRows
		}
		if err != nil {
			return fmt.Errorf("checking run status for %s: %w", id, err)
		}
		if status == drevtypes.StatusSuccess && currentStatus == string(drevtypes.StatusRunning) && cancelReq.Valid && cancelReq.String != "" {
			return fmt.Errorf("%w: cannot transition run %s to %s with active cancellation intent", ErrCancellationRequested, id, status)
		}
		return fmt.Errorf("%w: cannot transition run %s from %s to %s", ErrRunAlreadyTerminal, id, currentStatus, status)
	}
	return nil
}

func (s *SQLiteStore) ListRuns(ctx context.Context, limit int) ([]*drevtypes.Run, error) {
	rows, err := s.stmtListRuns.QueryContext(ctx, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var runs []*drevtypes.Run
	for rows.Next() {
		r, err := scanRun(rows)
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

func (s *SQLiteStore) ListRunsByOrg(ctx context.Context, orgID string, limit int) ([]*drevtypes.Run, error) {
	// SQLite single-tenant: just return all runs (org filtering not meaningful locally)
	return s.ListRuns(ctx, limit)
}

func (s *SQLiteStore) CreateRunJob(ctx context.Context, job *drevtypes.RunJob) error {
	_, err := s.stmtCreateRunJob.ExecContext(ctx,
		job.ID, job.RunID, job.JobName, string(job.Status),
		nullTimeParam(job.StartedAt), nullTimeParam(job.FinishedAt),
		nullStr(job.FailureReason),
	)
	return err
}

// validateRunJobsBatch validates the batch parameters for CreateRunJobs.
func validateRunJobsBatch(runID string, jobs []*drevtypes.RunJob) error {
	if strings.TrimSpace(runID) == "" {
		return errors.New("runID cannot be empty")
	}
	if jobs == nil {
		return errors.New("jobs slice cannot be nil")
	}
	if len(jobs) == 0 {
		return errors.New("jobs slice cannot be empty")
	}

	seenIDs := make(map[string]bool, len(jobs))
	seenNames := make(map[string]bool, len(jobs))

	for i, job := range jobs {
		if job == nil {
			return fmt.Errorf("job at index %d cannot be nil", i)
		}
		if strings.TrimSpace(job.ID) == "" {
			return fmt.Errorf("job at index %d has blank ID", i)
		}
		if strings.TrimSpace(job.JobName) == "" {
			return fmt.Errorf("job at index %d has blank JobName", i)
		}
		if job.RunID != runID {
			return fmt.Errorf("job %s has mismatched RunID: expected %s, got %s", job.ID, runID, job.RunID)
		}
		if seenIDs[job.ID] {
			return fmt.Errorf("duplicate job ID %s in batch", job.ID)
		}
		seenIDs[job.ID] = true

		if seenNames[job.JobName] {
			return fmt.Errorf("duplicate job name %s in batch", job.JobName)
		}
		seenNames[job.JobName] = true
	}

	return nil
}

// CreateRunJobs atomically inserts a batch of jobs for a run in a single transaction.
// If any job insertion or validation fails, zero newly inserted jobs are committed.
func (s *SQLiteStore) CreateRunJobs(ctx context.Context, runID string, jobs []*drevtypes.RunJob) error {
	if err := validateRunJobsBatch(runID, jobs); err != nil {
		return err
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("beginning sqlite transaction: %w", err)
	}
	defer tx.Rollback()

	// Verify target run exists
	var exists int
	err = tx.QueryRowContext(ctx, `SELECT 1 FROM runs WHERE id = ?`, runID).Scan(&exists)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("run %s not found: %w", runID, sql.ErrNoRows)
		}
		return fmt.Errorf("verifying run %s: %w", runID, err)
	}

	for _, job := range jobs {
		status := job.Status
		if status == "" {
			status = drevtypes.StatusPending
		}

		_, err = tx.ExecContext(ctx,
			`INSERT INTO run_jobs (id, run_id, job_name, status, started_at, finished_at, failure_reason)
			 VALUES (?, ?, ?, ?, ?, ?, ?)`,
			job.ID, runID, job.JobName, string(status),
			nullTimeParam(job.StartedAt), nullTimeParam(job.FinishedAt),
			nullStr(job.FailureReason),
		)
		if err != nil {
			return fmt.Errorf("inserting run job %s: %w", job.JobName, err)
		}
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("committing sqlite transaction: %w", err)
	}
	return nil
}

func (s *SQLiteStore) UpdateRunJobStatus(ctx context.Context, id string, status drevtypes.RunStatus) error {
	return s.UpdateRunJobStatusWithDiagnostics(ctx, id, status, "")
}

func (s *SQLiteStore) UpdateRunJobStatusWithDiagnostics(ctx context.Context, id string, status drevtypes.RunStatus, failureReason string) error {
	now := time.Now().UTC().Format(time.RFC3339)
	res, err := s.stmtUpdateRunJobStatus.ExecContext(ctx,
		string(status), string(status), now, string(status), now, failureReason, failureReason, id, string(status))
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		var currentStatus string
		err := s.db.QueryRowContext(ctx, `SELECT status FROM run_jobs WHERE id = ?`, id).Scan(&currentStatus)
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

func (s *SQLiteStore) GetRunJobs(ctx context.Context, runID string) ([]*drevtypes.RunJob, error) {
	rows, err := s.stmtGetRunJobs.QueryContext(ctx, runID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var jobs []*drevtypes.RunJob
	for rows.Next() {
		var j drevtypes.RunJob
		var status string
		var startedAt, finishedAt sql.NullString
		var failureReason sql.NullString

		if err := rows.Scan(&j.ID, &j.RunID, &j.JobName, &status, &startedAt, &finishedAt, &failureReason); err != nil {
			return nil, err
		}
		j.Status = drevtypes.RunStatus(status)
		j.StartedAt = scanTime(&startedAt)
		j.FinishedAt = scanTime(&finishedAt)
		j.FailureReason = failureReason.String
		jobs = append(jobs, &j)
	}
	return jobs, rows.Err()
}

func (s *SQLiteStore) ResetGhostRuns(ctx context.Context) ([]string, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("beginning reset ghost runs transaction: %w", err)
	}
	defer tx.Rollback()

	rows, err := tx.QueryContext(ctx, `
		SELECT id, status, started_at, cancellation_requested_at FROM runs
		WHERE status = 'running'
		   OR (status = 'pending' AND id NOT IN (SELECT run_id FROM pipeline_outbox))`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	type candidate struct {
		id                      string
		status                  string
		startedAt               sql.NullString
		cancellationRequestedAt sql.NullString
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

	now := time.Now().UTC().Format(time.RFC3339)
	var ids []string

	for _, c := range candidates {
		// 1. Fetch current jobs for this run within the transaction
		jrows, err := tx.QueryContext(ctx, `
			SELECT id, status FROM run_jobs WHERE run_id = ?`, c.id)
		if err != nil {
			return nil, fmt.Errorf("querying jobs for ghost run %s: %w", c.id, err)
		}
		var jobs []*drevtypes.RunJob
		for jrows.Next() {
			var j drevtypes.RunJob
			var jstatus string
			if err := jrows.Scan(&j.ID, &jstatus); err != nil {
				jrows.Close()
				return nil, fmt.Errorf("scanning job for ghost run %s: %w", c.id, err)
			}
			j.Status = drevtypes.RunStatus(jstatus)
			jobs = append(jobs, &j)
		}
		jrows.Close()
		if err := jrows.Err(); err != nil {
			return nil, fmt.Errorf("reading jobs for ghost run %s: %w", c.id, err)
		}

		cancelReq := scanTimePtr(&c.cancellationRequestedAt)

		// 2. Formulate candidate Run for stage deduction
		runObj := &drevtypes.Run{
			ID:                      c.id,
			Status:                  drevtypes.RunStatus(c.status),
			StartedAt:               scanTime(&c.startedAt),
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
				    interrupted_stage = ?,
				    finished_at = CASE WHEN finished_at IS NULL OR finished_at = '' THEN ? ELSE finished_at END
				WHERE id = ? AND (status = 'running' OR status = 'pending')`, stage, now, c.id)
			if err != nil {
				return nil, fmt.Errorf("updating cancelled ghost run %s: %w", c.id, err)
			}
			n, err := res.RowsAffected()
			if err != nil {
				return nil, err
			}
			if n == 0 {
				// Another concurrent transaction already transitioned this run
				continue
			}

			// Mark active running jobs as cancelled
			if _, err := tx.ExecContext(ctx, `
				UPDATE run_jobs
				SET status = 'cancelled',
				    failure_reason = 'cancelled',
				    finished_at = CASE WHEN finished_at IS NULL OR finished_at = '' THEN ? ELSE finished_at END
				WHERE run_id = ? AND status = 'running'`, now, c.id); err != nil {
				return nil, fmt.Errorf("updating running ghost jobs to cancelled for %s: %w", c.id, err)
			}

			// Mark unstarted pending jobs as cancelled
			if _, err := tx.ExecContext(ctx, `
				UPDATE run_jobs
				SET status = 'cancelled',
				    failure_reason = 'cancelled',
				    finished_at = CASE WHEN finished_at IS NULL OR finished_at = '' THEN ? ELSE finished_at END
				WHERE run_id = ? AND status = 'pending'`, now, c.id); err != nil {
				return nil, fmt.Errorf("updating pending ghost jobs to cancelled for %s: %w", c.id, err)
			}

			// Note: webhook_deliveries is strictly preserved for idempotency when cancelled.
		} else {
			// Ordinary daemon-restart recovery path:
			// Run crashed unexpectedly without cancellation intent. Recover as failed.
			res, err := tx.ExecContext(ctx, `
				UPDATE runs
				SET status = 'failed',
				    failure_reason = 'interrupted_by_daemon_restart',
				    interrupted_stage = ?,
				    finished_at = CASE WHEN finished_at IS NULL OR finished_at = '' THEN ? ELSE finished_at END
				WHERE id = ? AND (status = 'running' OR status = 'pending')`, stage, now, c.id)
			if err != nil {
				return nil, fmt.Errorf("updating ghost run %s: %w", c.id, err)
			}
			n, err := res.RowsAffected()
			if err != nil {
				return nil, err
			}
			if n == 0 {
				// Another concurrent transaction already transitioned this run
				continue
			}

			// Mark active running jobs as failed
			if _, err := tx.ExecContext(ctx, `
				UPDATE run_jobs
				SET status = 'failed',
				    failure_reason = 'interrupted_by_daemon_restart',
				    finished_at = CASE WHEN finished_at IS NULL OR finished_at = '' THEN ? ELSE finished_at END
				WHERE run_id = ? AND status = 'running'`, now, c.id); err != nil {
				return nil, fmt.Errorf("updating running ghost jobs for %s: %w", c.id, err)
			}

			// Mark unstarted pending jobs as cancelled
			if _, err := tx.ExecContext(ctx, `
				UPDATE run_jobs
				SET status = 'cancelled',
				    failure_reason = 'cancelled_by_daemon_restart',
				    finished_at = CASE WHEN finished_at IS NULL OR finished_at = '' THEN ? ELSE finished_at END
				WHERE run_id = ? AND status = 'pending'`, now, c.id); err != nil {
				return nil, fmt.Errorf("updating pending ghost jobs for %s: %w", c.id, err)
			}

			// Release webhook delivery claim
			if _, err := tx.ExecContext(ctx, `DELETE FROM webhook_deliveries WHERE run_id = ?`, c.id); err != nil {
				return nil, fmt.Errorf("releasing webhook delivery for ghost run %s: %w", c.id, err)
			}
		}

		ids = append(ids, c.id)
	}

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("committing reset ghost runs: %w", err)
	}

	return ids, nil
}

func (s *SQLiteStore) GetRunStats(ctx context.Context, _ string, sampleLimit int) (*drevtypes.RunStats, error) {
	if sampleLimit <= 0 {
		sampleLimit = 25
	}
	if sampleLimit > 100 {
		sampleLimit = 100
	}

	// 1. Terminal runs for the sample
	rows, err := s.stmtGetTerminalRuns.QueryContext(ctx, sampleLimit)
	if err != nil {
		return nil, fmt.Errorf("querying terminal runs: %w", err)
	}
	defer rows.Close()

	var (
		succeededCount      int
		failedCount         int
		cancelledCount      int
		durationSampleCount int
		totalDurationSec    float64
	)

	for rows.Next() {
		r, err := scanRun(rows)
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

		// Valid non-negative duration check (exclude runs interrupted by daemon restart
		// so host downtime does not skew mean duration metrics).
		isInterrupted := r.FailureReason == drevtypes.FailureReasonInterruptedByDaemonRestart
		if !isInterrupted && !r.StartedAt.IsZero() && !r.FinishedAt.IsZero() && (r.FinishedAt.Equal(r.StartedAt) || r.FinishedAt.After(r.StartedAt)) {
			durationSampleCount++
			totalDurationSec += r.FinishedAt.Sub(r.StartedAt).Seconds()
		}
	}
	if err := rows.Err(); err != nil {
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

	// 2. Recent failures across recent history (up to 5)
	failRows, err := s.stmtGetRecentFailures.QueryContext(ctx)
	if err != nil {
		return nil, fmt.Errorf("querying recent failures: %w", err)
	}
	defer failRows.Close()

	recentFailures := make([]*drevtypes.Run, 0)
	for failRows.Next() {
		r, err := scanRun(failRows)
		if err != nil {
			return nil, fmt.Errorf("scanning recent failure: %w", err)
		}
		recentFailures = append(recentFailures, r)
	}
	if err := failRows.Err(); err != nil {
		return nil, fmt.Errorf("reading recent failures: %w", err)
	}

	// 3. Active runs count (running or pending)
	var activeRunsCount int
	if err := s.stmtCountActiveRuns.QueryRowContext(ctx).Scan(&activeRunsCount); err != nil {
		return nil, fmt.Errorf("counting active runs: %w", err)
	}

	// 4. Total runs count
	var totalRunsCount int
	if err := s.stmtCountTotalRuns.QueryRowContext(ctx).Scan(&totalRunsCount); err != nil {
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

// ─── SaaS stubs (not supported in SQLite mode) ───────────────────────────────

func (s *SQLiteStore) CreateOrg(_ context.Context, _ *drevtypes.Org) error {
	return ErrNotSupported
}

func (s *SQLiteStore) GetOrgBySlug(_ context.Context, _ string) (*drevtypes.Org, error) {
	return nil, ErrNotSupported
}

func (s *SQLiteStore) GetOrgByID(_ context.Context, _ string) (*drevtypes.Org, error) {
	return nil, ErrNotSupported
}

func (s *SQLiteStore) CreateToken(_ context.Context, _ *drevtypes.APIToken) error {
	return ErrNotSupported
}

func (s *SQLiteStore) ValidateToken(_ context.Context, _ string) (*drevtypes.APIToken, error) {
	return nil, ErrNotSupported
}

func (s *SQLiteStore) GetOrgFromToken(_ context.Context, _ string) (*drevtypes.Org, error) {
	return nil, ErrNotSupported
}

func (s *SQLiteStore) RecordUsage(_ context.Context, _, _, _ string) error {
	return nil // silently no-op in local mode
}

func (s *SQLiteStore) GetMonthlyUsage(_ context.Context, _ string) (int, error) {
	return 0, nil
}

// CreateRunWithDelivery atomically creates a webhook delivery record, a run, all associated run jobs,
// and a pipeline outbox specification record in a single transaction.
// Either all records commit or none commit. Returns ErrDuplicateDelivery on duplicate delivery ID.
func (s *SQLiteStore) CreateRunWithDelivery(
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
		return fmt.Errorf("beginning sqlite transaction: %w", err)
	}
	defer tx.Rollback()

	now := time.Now().UTC().Format(time.RFC3339)
	if !delivery.CreatedAt.IsZero() {
		now = delivery.CreatedAt.UTC().Format(time.RFC3339)
	}

	// 1. Insert run record first so dependent foreign keys are satisfied
	_, err = tx.ExecContext(ctx,
		`INSERT INTO runs (id, org_id, pipeline_name, status, triggered_by, commit_sha, commit_msg, branch, started_at, finished_at, failure_reason, interrupted_stage, cancellation_requested_at, github_installation_id, github_repo_id, github_repo, github_check_run_id)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		run.ID, run.OrgID, run.PipelineID, string(run.Status),
		run.TriggeredBy, nullStr(run.CommitSHA), nullStr(run.CommitMsg), nullStr(run.Branch),
		nullTimeParam(run.StartedAt), nullTimeParam(run.FinishedAt),
		nullStr(run.FailureReason), nullStr(run.InterruptedStage),
		nullTimePtrParam(run.CancellationRequestedAt),
		nullInt64PtrParam(run.GitHubInstallationID), nullInt64PtrParam(run.GitHubRepoID), nullStr(run.GitHubRepo), nullInt64PtrParam(run.GitHubCheckRunID),
	)
	if err != nil {
		return fmt.Errorf("inserting run: %w", err)
	}

	// 2. Insert webhook delivery record (child referencing runs(id))
	_, err = tx.ExecContext(ctx,
		`INSERT INTO webhook_deliveries (delivery_id, event_type, repo, pr_number, run_id, created_at)
		 VALUES (?, ?, ?, ?, ?, ?)`,
		delivery.DeliveryID, delivery.EventType, delivery.Repo, delivery.PRNumber, delivery.RunID, now,
	)
	if err != nil {
		if strings.Contains(err.Error(), "UNIQUE constraint failed") || strings.Contains(err.Error(), "constraint failed") {
			return ErrDuplicateDelivery
		}
		return fmt.Errorf("inserting webhook delivery: %w", err)
	}

	// 3. Insert all associated run jobs
	for _, job := range jobs {
		_, err = tx.ExecContext(ctx,
			`INSERT INTO run_jobs (id, run_id, job_name, status, started_at, finished_at, failure_reason)
			 VALUES (?, ?, ?, ?, ?, ?, ?)`,
			job.ID, job.RunID, job.JobName, string(job.Status),
			nullTimeParam(job.StartedAt), nullTimeParam(job.FinishedAt),
			nullStr(job.FailureReason),
		)
		if err != nil {
			return fmt.Errorf("inserting run job %s: %w", job.JobName, err)
		}
	}

	// 4. Insert into pipeline_outbox
	_, err = tx.ExecContext(ctx,
		`INSERT INTO pipeline_outbox (run_id, pipeline_spec, created_at)
		 VALUES (?, ?, ?)`,
		run.ID, pipelineSpec, now,
	)
	if err != nil {
		return fmt.Errorf("inserting pipeline outbox: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("committing sqlite transaction: %w", err)
	}
	return nil
}

// ClaimRunForExecution atomically claims a pending run for execution.
// It verifies the run is currently pending with started_at IS NULL, transitions it to running,
// sets started_at, and deletes the pipeline_outbox entry in a single transaction.
// Returns ErrRunAlreadyClaimed if the run was already claimed, running, or finished.
func (s *SQLiteStore) ClaimRunForExecution(ctx context.Context, runID string) error {
	if runID == "" {
		return errors.New("runID cannot be empty")
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("beginning claim transaction: %w", err)
	}
	defer tx.Rollback()

	now := time.Now().UTC().Format(time.RFC3339)
	res, err := tx.ExecContext(ctx, `
		UPDATE runs
		SET status = 'running', started_at = ?
		WHERE id = ? AND status = 'pending' AND started_at IS NULL`,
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

	if _, err := tx.ExecContext(ctx, `DELETE FROM pipeline_outbox WHERE run_id = ?`, runID); err != nil {
		return fmt.Errorf("deleting outbox entry for claimed run %s: %w", runID, err)
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("committing claim transaction: %w", err)
	}
	return nil
}

// CancelRun coordinates store-level cancellation of a run across its lifecycle.
// If the run is pending, it transitions to cancelled, sets failure_reason to 'cancelled',
// interrupted_stage to 'scheduling', cancels any pending jobs, and purges the outbox entry.
// If the run is running, it records durable cancellation intent (cancellation_requested_at)
// while leaving the run and jobs in running state for scheduler teardown.
// Terminal runs in success or failed state return ErrRunAlreadyTerminal.
// Runs already cancelled return the idempotent CancelResult with AlreadyDone=true.
// Cross-tenant access or non-existent runs return ErrRunNotFound.
func (s *SQLiteStore) CancelRun(ctx context.Context, runID string, orgID string) (*CancelResult, error) {
	if runID == "" {
		return nil, fmt.Errorf("%w: runID cannot be empty", ErrRunNotFound)
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("beginning sqlite cancel transaction: %w", err)
	}
	defer tx.Rollback()

	// 1. Fetch current run inside the transaction
	r, err := scanRun(tx.QueryRowContext(ctx, `
		SELECT id, org_id, pipeline_name, status, triggered_by, commit_sha, commit_msg, branch,
		       started_at, finished_at, failure_reason, interrupted_stage, cancellation_requested_at,
		       github_installation_id, github_repo_id, github_repo, github_check_run_id
		FROM runs WHERE id = ?`, runID))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrRunNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("querying run for cancel: %w", err)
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
		nowStr := now.Format(time.RFC3339)
		cancelStr := now.Format(time.RFC3339Nano)

		res, err := tx.ExecContext(ctx, `
			UPDATE runs
			SET status = 'cancelled',
			    failure_reason = 'cancelled',
			    interrupted_stage = 'scheduling',
			    finished_at = CASE WHEN finished_at IS NULL THEN ? ELSE finished_at END,
			    cancellation_requested_at = CASE WHEN cancellation_requested_at IS NULL THEN ? ELSE cancellation_requested_at END
			WHERE id = ? AND status = 'pending'`,
			nowStr, cancelStr, runID)
		if err != nil {
			return nil, fmt.Errorf("updating pending run to cancelled: %w", err)
		}
		n, err := res.RowsAffected()
		if err != nil {
			return nil, fmt.Errorf("checking rows affected on pending run cancel: %w", err)
		}
		if n == 0 {
			var curStatus string
			if err := tx.QueryRowContext(ctx, `SELECT status FROM runs WHERE id = ?`, runID).Scan(&curStatus); err != nil {
				return nil, fmt.Errorf("re-checking run status on pending cancel race: %w", err)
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

		// Update pending jobs to cancelled
		if _, err := tx.ExecContext(ctx, `
			UPDATE run_jobs
			SET status = 'cancelled',
			    failure_reason = 'cancelled',
			    finished_at = CASE WHEN finished_at IS NULL THEN ? ELSE finished_at END
			WHERE run_id = ? AND status = 'pending'`,
			nowStr, runID); err != nil {
			return nil, fmt.Errorf("cancelling pending jobs for run %s: %w", runID, err)
		}

		// Delete pipeline outbox entry (if any)
		if _, err := tx.ExecContext(ctx, `DELETE FROM pipeline_outbox WHERE run_id = ?`, runID); err != nil {
			return nil, fmt.Errorf("deleting outbox entry for cancelled run %s: %w", runID, err)
		}

		// Note: webhook_deliveries is strictly preserved for idempotency

		if err := tx.Commit(); err != nil {
			return nil, fmt.Errorf("committing pending run cancellation: %w", err)
		}

		updatedRun, err := s.GetRun(ctx, runID)
		if err != nil {
			return nil, fmt.Errorf("fetching updated run after cancellation: %w", err)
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
				return nil, fmt.Errorf("fetching running run: %w", err)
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
		cancelStr := now.Format(time.RFC3339Nano)

		res, err := tx.ExecContext(ctx, `
			UPDATE runs
			SET cancellation_requested_at = ?
			WHERE id = ? AND status = 'running' AND cancellation_requested_at IS NULL`,
			cancelStr, runID)
		if err != nil {
			return nil, fmt.Errorf("setting cancellation intent on running run: %w", err)
		}
		n, err := res.RowsAffected()
		if err != nil {
			return nil, fmt.Errorf("checking rows affected on setting cancellation intent: %w", err)
		}
		if n == 0 {
			var curStatus string
			var cancelReq sql.NullString
			if err := tx.QueryRowContext(ctx, `SELECT status, cancellation_requested_at FROM runs WHERE id = ?`, runID).Scan(&curStatus, &cancelReq); err != nil {
				return nil, fmt.Errorf("re-checking run status on running cancel race: %w", err)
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
			if cancelReq.Valid && cancelReq.String != "" {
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
			return nil, fmt.Errorf("committing running cancellation intent: %w", err)
		}

		updatedRun, err := s.GetRun(ctx, runID)
		if err != nil {
			return nil, fmt.Errorf("fetching updated run after recording cancellation intent: %w", err)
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

// GetPendingOutbox retrieves up to limit pending, never-started runs from the outbox,
// ordered deterministically by creation time.
func (s *SQLiteStore) GetPendingOutbox(ctx context.Context, limit int) ([]*drevtypes.OutboxItem, error) {
	if limit <= 0 {
		limit = 50
	}

	rows, err := s.db.QueryContext(ctx, `
		SELECT o.run_id, o.pipeline_spec, o.created_at
		FROM pipeline_outbox o
		JOIN runs r ON r.id = o.run_id
		WHERE r.status = 'pending' AND r.started_at IS NULL
		ORDER BY o.created_at ASC, o.rowid ASC
		LIMIT ?`, limit,
	)
	if err != nil {
		return nil, fmt.Errorf("querying pending outbox: %w", err)
	}
	defer rows.Close()

	var items []*drevtypes.OutboxItem
	for rows.Next() {
		var item drevtypes.OutboxItem
		var createdAt sql.NullString
		if err := rows.Scan(&item.RunID, &item.PipelineSpec, &createdAt); err != nil {
			return nil, fmt.Errorf("scanning outbox item: %w", err)
		}
		item.CreatedAt = scanTime(&createdAt)
		items = append(items, &item)
	}
	return items, rows.Err()
}

// FailRunWithDelivery atomically marks a run and its jobs as failed with terminal timestamps,
// deletes any matching pipeline_outbox record, and deletes the matching webhook delivery claim.
// Any failure rolls back all changes.
func (s *SQLiteStore) FailRunWithDelivery(ctx context.Context, runID string, jobIDs []string, deliveryID string) error {
	if runID == "" {
		return errors.New("runID cannot be empty")
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("beginning fail run with delivery transaction: %w", err)
	}
	defer tx.Rollback()

	now := time.Now().UTC().Format(time.RFC3339)

	// 1. Mark run failed
	res, err := tx.ExecContext(ctx, `
		UPDATE runs
		SET status = 'failed',
		    finished_at = CASE WHEN finished_at IS NULL THEN ? ELSE finished_at END
		WHERE id = ? AND (status NOT IN ('success', 'failed', 'cancelled', 'running') OR status = 'failed')`, now, runID,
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
		err := tx.QueryRowContext(ctx, `SELECT status FROM runs WHERE id = ?`, runID).Scan(&currentStatus)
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
				    finished_at = CASE WHEN finished_at IS NULL THEN ? ELSE finished_at END
				WHERE id = ? AND run_id = ? AND (status NOT IN ('success', 'failed', 'cancelled', 'skipped') OR status = 'failed')`, now, jid, runID)
			if err != nil {
				return fmt.Errorf("updating run job %s to failed: %w", jid, err)
			}
			n, err := res.RowsAffected()
			if err != nil {
				return fmt.Errorf("checking rows affected for job %s: %w", jid, err)
			}
			if n == 0 {
				var jobRunID, jobStatus string
				err := tx.QueryRowContext(ctx, `SELECT run_id, status FROM run_jobs WHERE id = ?`, jid).Scan(&jobRunID, &jobStatus)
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
			    finished_at = CASE WHEN finished_at IS NULL THEN ? ELSE finished_at END
			WHERE run_id = ? AND (status NOT IN ('success', 'failed', 'cancelled', 'skipped') OR status = 'failed')`, now, runID); err != nil {
			return fmt.Errorf("updating run jobs for run %s to failed: %w", runID, err)
		}
	}

	// 3. Delete matching outbox record
	if _, err := tx.ExecContext(ctx, `DELETE FROM pipeline_outbox WHERE run_id = ?`, runID); err != nil {
		return fmt.Errorf("deleting outbox record for run %s: %w", runID, err)
	}

	// 4. Delete matching webhook delivery claim if deliveryID is provided (scoped strictly to this run)
	if deliveryID != "" {
		res, err := tx.ExecContext(ctx, `DELETE FROM webhook_deliveries WHERE delivery_id = ? AND run_id = ?`, deliveryID, runID)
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

// DeleteDelivery removes a webhook delivery record, used to release delivery claims when enqueue is rejected.
func (s *SQLiteStore) DeleteDelivery(ctx context.Context, deliveryID string) error {
	_, err := s.db.ExecContext(ctx, `DELETE FROM webhook_deliveries WHERE delivery_id = ?`, deliveryID)
	return err
}

// RecordDelivery persists a webhook delivery record. Returns ErrDuplicateDelivery if the delivery ID already exists.
func (s *SQLiteStore) RecordDelivery(ctx context.Context, delivery *drevtypes.WebhookDelivery) error {
	if delivery == nil || delivery.DeliveryID == "" {
		return errors.New("delivery cannot be nil or empty")
	}
	_, err := s.stmtRecordDelivery.ExecContext(ctx,
		delivery.DeliveryID, delivery.EventType, delivery.Repo, delivery.PRNumber, delivery.RunID,
	)
	if err != nil {
		if strings.Contains(err.Error(), "UNIQUE constraint failed") || strings.Contains(err.Error(), "constraint failed") {
			return ErrDuplicateDelivery
		}
		return fmt.Errorf("recording webhook delivery: %w", err)
	}
	return nil
}

// GetDelivery retrieves the webhook delivery record for a delivery ID.
func (s *SQLiteStore) GetDelivery(ctx context.Context, deliveryID string) (*drevtypes.WebhookDelivery, error) {
	var d drevtypes.WebhookDelivery
	var createdAt sql.NullString
	err := s.stmtGetDelivery.QueryRowContext(ctx, deliveryID).Scan(
		&d.DeliveryID, &d.EventType, &d.Repo, &d.PRNumber, &d.RunID, &createdAt,
	)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, fmt.Errorf("getting webhook delivery: %w", err)
	}
	d.CreatedAt = scanTime(&createdAt)
	return &d, nil
}

// FailRun marks a run and its jobs as failed with terminal timestamps.
// If jobIDs is empty, it queries the store for any existing jobs belonging to the run.
// If the run has already reached a conflicting terminal status (such as cancelled or success),
// FailRun preserves the run and all its jobs as-is, returning nil immediately.
// If the run is transitioned to or already in failed status, any unfinished jobs are finalized to failed.
// It logs any unexpected update failures and returns an aggregate error if any updates failed.
func FailRun(ctx context.Context, s Store, runID string, jobIDs []string) error {
	if s == nil {
		return nil
	}
	bgCtx := context.Background()
	var errs []error

	if err := s.UpdateRunStatus(bgCtx, runID, drevtypes.StatusFailed); err != nil {
		if errors.Is(err, ErrRunAlreadyTerminal) {
			// The run is already in a conflicting terminal state (such as success or cancelled).
			// Preserve all jobs as-is; do not mutate them to failed.
			return nil
		}
		log.Printf("[store] failed to update run %s status to failed: %v", runID, err)
		errs = append(errs, fmt.Errorf("updating run %s status: %w", runID, err))
	}

	if len(jobIDs) == 0 {
		if jobs, err := s.GetRunJobs(bgCtx, runID); err == nil {
			for _, j := range jobs {
				jobIDs = append(jobIDs, j.ID)
			}
		} else {
			log.Printf("[store] failed to query run jobs for run %s: %v", runID, err)
			errs = append(errs, fmt.Errorf("querying jobs for run %s: %w", runID, err))
		}
	}

	for _, jid := range jobIDs {
		if err := s.UpdateRunJobStatus(bgCtx, jid, drevtypes.StatusFailed); err != nil {
			if !errors.Is(err, ErrJobAlreadyTerminal) {
				log.Printf("[store] failed to update run job %s status to failed: %v", jid, err)
				errs = append(errs, fmt.Errorf("updating job %s status: %w", jid, err))
			}
		}
	}

	return errors.Join(errs...)
}

// SetRunCheckRunID atomically persists checkRunID on the run only if github_check_run_id is currently NULL.
// Returns ErrRunNotFound if the run does not exist, or ErrCheckRunAlreadySet if a Check Run ID is already stored.
func (s *SQLiteStore) SetRunCheckRunID(ctx context.Context, runID string, checkRunID int64) error {
	if strings.TrimSpace(runID) == "" {
		return fmt.Errorf("%w: runID cannot be empty", ErrRunNotFound)
	}
	if checkRunID <= 0 {
		return errors.New("checkRunID must be positive")
	}

	res, err := s.db.ExecContext(ctx,
		`UPDATE runs SET github_check_run_id = ? WHERE id = ? AND github_check_run_id IS NULL`,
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
	err = s.db.QueryRowContext(ctx, `SELECT github_check_run_id FROM runs WHERE id = ?`, runID).Scan(&existing)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrRunNotFound
	}
	if err != nil {
		return fmt.Errorf("checking existing github_check_run_id: %w", err)
	}
	return ErrCheckRunAlreadySet
}

// EnqueueCheckRunDelivery records or updates a durable Check Run reconciliation request for runID.
func (s *SQLiteStore) EnqueueCheckRunDelivery(ctx context.Context, runID string, desiredStatus drevtypes.RunStatus) error {
	if strings.TrimSpace(runID) == "" {
		return fmt.Errorf("%w: runID cannot be empty", ErrRunNotFound)
	}
	now := time.Now().UTC().Format(time.RFC3339Nano)
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO check_run_deliveries (run_id, desired_status, next_attempt_at, updated_at)
		VALUES (?, ?, ?, ?)
		ON CONFLICT(run_id) DO UPDATE SET
			desired_status = excluded.desired_status,
			next_attempt_at = excluded.next_attempt_at,
			updated_at = excluded.updated_at`,
		runID, string(desiredStatus), now, now,
	)
	if err != nil {
		return fmt.Errorf("enqueuing check run delivery: %w", err)
	}
	return nil
}

// ClaimDueCheckRunDeliveries atomically claims up to limit due Check Run deliveries,
// assigning a unique per-claim fencing token to each claimed row.
func (s *SQLiteStore) ClaimDueCheckRunDeliveries(ctx context.Context, leaseDuration time.Duration, limit int) ([]ClaimedCheckRunDelivery, error) {
	if limit <= 0 {
		return nil, nil
	}
	now := time.Now().UTC()
	nowStr := now.Format(time.RFC3339Nano)
	expiresStr := now.Add(leaseDuration).Format(time.RFC3339Nano)

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("beginning check run claim tx: %w", err)
	}
	defer tx.Rollback()

	rows, err := tx.QueryContext(ctx, `
		SELECT run_id FROM check_run_deliveries
		WHERE reported_status != desired_status
		  AND next_attempt_at <= ?
		  AND (lease_expires_at IS NULL OR lease_expires_at <= ?)
		ORDER BY updated_at ASC
		LIMIT ?`,
		nowStr, nowStr, limit,
	)
	if err != nil {
		return nil, fmt.Errorf("querying due check run deliveries: %w", err)
	}
	var runIDs []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return nil, fmt.Errorf("scanning due check run delivery: %w", err)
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
			SET lease_owner = ?, lease_expires_at = ?, updated_at = ?
			WHERE run_id = ?`,
			token, expiresStr, nowStr, id,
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
func (s *SQLiteStore) CompleteCheckRunDelivery(ctx context.Context, runID string, leaseToken string, reportedStatus drevtypes.RunStatus) error {
	nowStr := time.Now().UTC().Format(time.RFC3339Nano)
	res, err := s.db.ExecContext(ctx, `
		UPDATE check_run_deliveries
		SET reported_status = ?, lease_owner = '', lease_expires_at = NULL, last_error = '', updated_at = ?
		WHERE run_id = ? AND lease_owner = ?`,
		string(reportedStatus), nowStr, runID, leaseToken,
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
func (s *SQLiteStore) RetryCheckRunDelivery(ctx context.Context, runID string, leaseToken string, nextAttemptAt time.Time, lastErr string) error {
	nowStr := time.Now().UTC().Format(time.RFC3339Nano)
	nextStr := nextAttemptAt.UTC().Format(time.RFC3339Nano)
	res, err := s.db.ExecContext(ctx, `
		UPDATE check_run_deliveries
		SET attempts = attempts + 1, next_attempt_at = ?, lease_owner = '', lease_expires_at = NULL, last_error = ?, updated_at = ?
		WHERE run_id = ? AND lease_owner = ?`,
		nextStr, lastErr, nowStr, runID, leaseToken,
	)
	if err != nil {
		return fmt.Errorf("retrying check run delivery: %w", err)
	}
	if affected, err := res.RowsAffected(); err == nil && affected == 0 {
		return ErrStaleCheckRunLease
	}
	return nil
}
