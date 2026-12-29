package drevtypes

import "time"

// RunStatus represents the execution state of a pipeline run or job.
type RunStatus string

const (
	StatusPending   RunStatus = "pending"
	StatusRunning   RunStatus = "running"
	StatusSuccess   RunStatus = "success"
	StatusFailed    RunStatus = "failed"
	StatusCancelled RunStatus = "cancelled"
	StatusSkipped   RunStatus = "skipped"
)

// Source defines where the pipeline code comes from.
type Source struct {
	Type      string `yaml:"type"                 json:"type"`
	URL       string `yaml:"url"                  json:"url"`
	Ref       string `yaml:"ref"                  json:"ref"`
	CommitSHA string `yaml:"commit_sha,omitempty" json:"commit_sha,omitempty"`
	PRNumber  int    `yaml:"pr_number,omitempty"  json:"pr_number,omitempty"`
}

// IsCommitSHA returns true if the string is a 40-character (SHA-1) or 64-character (SHA-256) hexadecimal hash.
func IsCommitSHA(s string) bool {
	if len(s) != 40 && len(s) != 64 {
		return false
	}
	for _, c := range s {
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')) {
			return false
		}
	}
	return true
}

// Pipeline is the top-level definition parsed from a .drev.yml file.
type Pipeline struct {
	Name     string            `yaml:"name"     json:"name"`
	Source   Source            `yaml:"source"   json:"source"`
	Triggers []string          `yaml:"triggers" json:"triggers"`
	Env      map[string]string `yaml:"env"      json:"env"`
	Jobs     []Job             `yaml:"jobs"     json:"jobs"`
}

// Job defines a single unit of work within a pipeline.
type Job struct {
	Name      string            `yaml:"name"              json:"name"`
	Image     string            `yaml:"image"             json:"image"`
	Timeout   string            `yaml:"timeout,omitempty" json:"timeout,omitempty"`
	Steps     []Step            `yaml:"steps"             json:"steps"`
	Env       map[string]string `yaml:"env"               json:"env"`
	Secrets   []string          `yaml:"secrets,omitempty" json:"secrets,omitempty"`
	DependsOn []string          `yaml:"depends_on"        json:"depends_on"`
}

// Step is an individual command or action executed inside a job container.
type Step struct {
	Name string            `yaml:"name" json:"name"`
	Run  string            `yaml:"run"  json:"run"`
	Env  map[string]string `yaml:"env"  json:"env"`
}

// Run represents a single execution instance of a pipeline.
type Run struct {
	ID               string    `json:"id"`
	OrgID            string    `json:"org_id,omitempty"`
	PipelineID       string    `json:"pipeline_id"`
	PipelineName     string    `json:"pipeline_name,omitempty"`
	Status           RunStatus `json:"status"`
	FailureReason    string    `json:"failure_reason,omitempty"`
	InterruptedStage string    `json:"interrupted_stage,omitempty"`
	TriggeredBy      string    `json:"triggered_by,omitempty"`
	CommitSHA        string    `json:"commit_sha,omitempty"`
	CommitMsg        string    `json:"commit_msg,omitempty"`
	Branch           string    `json:"branch,omitempty"`
	StartedAt               time.Time  `json:"started_at"`
	FinishedAt              time.Time  `json:"finished_at"`
	CancellationRequestedAt *time.Time `json:"cancellation_requested_at,omitempty"`
	GitHubInstallationID    *int64     `json:"github_installation_id,omitempty"`
	GitHubRepoID            *int64     `json:"github_repo_id,omitempty"`
	GitHubRepo              string     `json:"github_repo,omitempty"`
	GitHubCheckRunID        *int64     `json:"github_check_run_id,omitempty"`
	Jobs                    []RunJob   `json:"jobs"`
}

// RunJob tracks the execution state of an individual job within a run.
type RunJob struct {
	ID            string    `json:"id"`
	RunID         string    `json:"run_id"`
	JobName       string    `json:"job_name"`
	Status        RunStatus `json:"status"`
	FailureReason string    `json:"failure_reason,omitempty"`
	StartedAt     time.Time `json:"started_at"`
	FinishedAt    time.Time `json:"finished_at"`
}

// Controlled failure reasons and interruption stages for ghost-run and failure diagnostics.
const (
	FailureReasonCancelled                 = "cancelled"
	FailureReasonInterruptedByDaemonRestart = "interrupted_by_daemon_restart"
	FailureReasonCancelledByDaemonRestart   = "cancelled_by_daemon_restart"
	FailureReasonPreparationFailed         = "preparation_failed"
	FailureReasonJobFailed                 = "job_failed"
	FailureReasonTimeout                   = "timeout"
	FailureReasonCommandFailed             = "command_failed"
)

const (
	StageScheduling   = "scheduling"
	StagePreparation  = "preparation"
	StageExecution    = "execution"
	StageFinalization = "finalization"
	StageUnknown      = "unknown"
)

// DeduceInterruptedStage deterministically classifies the interruption stage of a run
// based purely on verified database invariants at the time of recovery.
// If any state is ambiguous or inconsistent, it returns StageUnknown.
func DeduceInterruptedStage(run *Run, jobs []*RunJob) string {
	if run == nil {
		return StageUnknown
	}
	if run.Status == StatusPending {
		return StageScheduling
	}
	if run.Status != StatusRunning {
		return StageUnknown
	}
	if run.StartedAt.IsZero() {
		return StageUnknown
	}
	if len(jobs) == 0 {
		return StagePreparation
	}

	var runningCount, pendingCount, terminalCount int
	for _, j := range jobs {
		if j == nil {
			return StageUnknown
		}
		switch j.Status {
		case StatusRunning:
			runningCount++
		case StatusPending:
			pendingCount++
		case StatusSuccess, StatusFailed, StatusCancelled, StatusSkipped:
			terminalCount++
		default:
			return StageUnknown
		}
	}

	if runningCount > 0 {
		return StageExecution
	}
	if terminalCount > 0 && pendingCount > 0 {
		return StageExecution
	}
	if terminalCount > 0 && pendingCount == 0 {
		return StageFinalization
	}
	if pendingCount == len(jobs) {
		return StagePreparation
	}

	return StageUnknown
}

// RunStats contains aggregated operational metrics over a recent sample of runs.
type RunStats struct {
	SampleLimit          int       `json:"sample_limit"`
	CompletedSampleCount int       `json:"completed_sample_count"`
	DurationSampleCount  int       `json:"duration_sample_count"`
	SucceededCount       int       `json:"succeeded_count"`
	FailedCount          int       `json:"failed_count"`
	CancelledCount       int       `json:"cancelled_count"`
	PassRate             *int      `json:"pass_rate"`         // 0-100 percentage, or nil if completed_sample_count == 0
	MeanDurationSec      *int      `json:"mean_duration_sec"` // mean duration in seconds, or nil if duration_sample_count == 0
	RecentFailures       []*Run    `json:"recent_failures"`
	ActiveRunsCount      int       `json:"active_runs_count"`
	TotalRunsCount       int       `json:"total_runs_count"`
}

// ─── Multi-tenant SaaS types ─────────────────────────────────────────────────

// Org represents a tenant (customer organization).
type Org struct {
	ID               string    `json:"id"`
	Name             string    `json:"name"`
	Slug             string    `json:"slug"`
	Plan             string    `json:"plan"`
	WorkerLimit      int       `json:"worker_limit"`
	QueueLimit       int       `json:"queue_limit"`
	LogRetentionDays int       `json:"log_retention_days"`
	CreatedAt        time.Time `json:"created_at"`
}

// OrgMember links a Supabase auth user to an org with a role.
type OrgMember struct {
	ID        string    `json:"id"`
	OrgID     string    `json:"org_id"`
	UserID    string    `json:"user_id"`
	Role      string    `json:"role"` // owner | admin | member | viewer
	CreatedAt time.Time `json:"created_at"`
}

// APIToken is an org-scoped API token (hash stored, never plaintext).
type APIToken struct {
	ID         string     `json:"id"`
	OrgID      string     `json:"org_id"`
	Name       string     `json:"name"`
	TokenHash  string     `json:"-"` // never serialise the hash
	LastUsedAt *time.Time `json:"last_used_at,omitempty"`
	CreatedBy  string     `json:"created_by"`
	CreatedAt  time.Time  `json:"created_at"`
	ExpiresAt  *time.Time `json:"expires_at,omitempty"`
}

// UsageEvent records a billable or metered action for an org.
type UsageEvent struct {
	ID         string    `json:"id"`
	OrgID      string    `json:"org_id"`
	EventType  string    `json:"event_type"` // pipeline_run | worker_minute
	RunID      string    `json:"run_id,omitempty"`
	Quantity   float64   `json:"quantity"`
	RecordedAt time.Time `json:"recorded_at"`
}

// WebhookDelivery records processed GitHub webhook deliveries for persistent idempotency.
type WebhookDelivery struct {
	DeliveryID string    `json:"delivery_id"`
	EventType  string    `json:"event_type"`
	Repo       string    `json:"repo"`
	PRNumber   int       `json:"pr_number,omitempty"`
	RunID      string    `json:"run_id"`
	CreatedAt  time.Time `json:"created_at"`
}

// OutboxItem represents a pending pipeline run awaiting execution in the outbox.
type OutboxItem struct {
	RunID        string    `json:"run_id"`
	PipelineSpec string    `json:"pipeline_spec"`
	CreatedAt    time.Time `json:"created_at"`
}
